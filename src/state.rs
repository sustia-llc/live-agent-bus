//! An agent's lifecycle state, how its task ended, its exit policy, the handle that reads them,
//! and the report of a shutdown.

use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::error::SharedError;

/// Where an agent is in its lifecycle. The state only moves forward, in the order of the variants.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum AgentState {
    /// The agent's name is claimed and `setup` has not returned `Ok`.
    Starting,
    /// `setup` returned `Ok` and `run` has not started.
    Ready,
    /// `run` has started.
    Running,
    /// The coalition cancelled the agent's token and the agent's task has not been joined.
    Stopping,
    /// The agent's task ended and was joined.
    Exited(Exit),
}

/// How an agent's task ended.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Exit {
    /// The task returned `Ok` while its token was not cancelled.
    Completed,
    /// `setup` or `run` returned this error; it downcasts to the agent's error type.
    Failed(SharedError),
    /// The task panicked.
    Panicked {
        /// The panic payload when it is a `&str` or a `String`, else `None`.
        message: Option<String>,
    },
    /// The task returned `Ok` while its token was cancelled.
    Cancelled,
    /// The task was aborted.
    Aborted,
}

/// What the coalition does when an agent exits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExitPolicy {
    /// The exit affects no other agent.
    #[default]
    Isolate,
    /// An exit as `Completed`, `Failed` or `Panicked` after `run` started cancels every agent,
    /// unless a stop of that agent was requested.
    FailFast,
}

/// Reads one agent's name and state. It stays readable after the agent has exited.
#[derive(Clone, Debug)]
pub struct AgentHandle {
    name: Arc<str>,
    state: watch::Receiver<AgentState>,
}

impl AgentHandle {
    pub(crate) fn new(name: Arc<str>, state: watch::Receiver<AgentState>) -> Self {
        Self { name, state }
    }

    /// The agent's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The agent's state at the time of the call.
    pub fn state(&self) -> AgentState {
        self.state.borrow().clone()
    }

    /// A receiver of the agent's state. It holds the newest state only, so it can skip states
    /// between two reads; it never skips `Exited`.
    pub fn subscribe(&self) -> watch::Receiver<AgentState> {
        self.state.clone()
    }

    /// Waits until the agent has exited and returns how. Returns `None` when the coalition's
    /// tasks were dropped before the agent's exit was recorded.
    pub async fn exited(&self) -> Option<Exit> {
        let mut state = self.state.clone();
        match state.wait_for(|s| matches!(s, AgentState::Exited(_))).await {
            Ok(s) => match &*s {
                AgentState::Exited(exit) => Some(exit.clone()),
                _ => None,
            },
            Err(_) => None,
        }
    }
}

/// One live agent: the handle that reads its state and its stop token.
#[derive(Clone, Debug)]
pub(crate) struct Member {
    pub(crate) handle: AgentHandle,
    /// The parent of the agent's own token; the agent holds no handle to it.
    pub(crate) stop: CancellationToken,
}

/// The live agents by name.
pub(crate) type Membership = BTreeMap<Arc<str>, Member>;

/// How each agent that was live when the coalition began to shut down ended.
#[derive(Clone, Debug)]
pub struct ShutdownReport {
    exits: BTreeMap<Arc<str>, Exit>,
}

impl ShutdownReport {
    pub(crate) fn new(exits: BTreeMap<Arc<str>, Exit>) -> Self {
        Self { exits }
    }

    /// Each agent's name and exit, in name order.
    pub fn exits(&self) -> impl Iterator<Item = (&str, &Exit)> {
        self.exits.iter().map(|(name, exit)| (&**name, exit))
    }

    /// The exit of the agent named `name`, or `None` when the report holds no agent of that name.
    pub fn get(&self, name: &str) -> Option<&Exit> {
        self.exits.get(name)
    }
}

fn rank(state: &AgentState) -> u8 {
    match state {
        AgentState::Starting => 0,
        AgentState::Ready => 1,
        AgentState::Running => 2,
        AgentState::Stopping => 3,
        AgentState::Exited(_) => 4,
    }
}

/// Writes `next` and notifies the receivers when `next` is later in the lifecycle than the
/// current state; otherwise leaves the state as it is and notifies no receiver.
pub(crate) fn advance(state: &watch::Sender<AgentState>, next: AgentState) {
    state.send_if_modified(|current| {
        if rank(&next) > rank(current) {
            *current = next;
            true
        } else {
            false
        }
    });
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn advance_never_moves_backwards() {
        let (tx, mut rx) = watch::channel(AgentState::Starting);
        advance(&tx, AgentState::Stopping);
        let changed = rx.has_changed().unwrap();
        assert!(changed, "the write of Stopping marked no receiver changed");
        let seen = rx.borrow_and_update().clone();
        assert!(
            matches!(seen, AgentState::Stopping),
            "state = {seen:?} after the write of Stopping, want Stopping"
        );

        advance(&tx, AgentState::Running);
        let now = tx.borrow().clone();
        assert!(
            matches!(now, AgentState::Stopping),
            "state = {now:?} after a write of Running over Stopping, want Stopping"
        );
        let changed = rx.has_changed().unwrap();
        assert!(
            !changed,
            "a write of Running over Stopping marked the receiver changed"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn exited_returns_none_when_the_channel_closes_without_an_exit() {
        let (tx, rx) = watch::channel(AgentState::Starting);
        let handle = AgentHandle::new(Arc::from("a"), rx);
        advance(&tx, AgentState::Running);
        drop(tx);
        let guard = Duration::from_secs(5);
        let exit = tokio::time::timeout(guard, handle.exited())
            .await
            .unwrap_or_else(|_| panic!("exited() did not return within {guard:?}"));
        assert!(
            exit.is_none(),
            "exited() = {exit:?} on a channel closed at Running, want None"
        );
    }
}
