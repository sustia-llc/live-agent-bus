//! The state that a coalition shares with its tasks, the start of one agent, and the watcher
//! that joins one agent's task and records its exit.

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::{oneshot, watch};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};
use tracing::Instrument;

use crate::agent::{Context, ErasedAgent, Links, Outcome, ReadyResult};
use crate::error::{Error, Result};
use crate::state::{AgentHandle, AgentState, Exit, ExitPolicy, Member, Membership, advance};

/// What `build`, the `Coalition` and every watcher of one coalition hold.
#[derive(Clone)]
pub(crate) struct Shared {
    /// The coalition's token; each agent's stop token is a child of it.
    pub(crate) root: CancellationToken,
    /// Counts each agent's task and each watcher.
    pub(crate) tracker: TaskTracker,
    /// The live agents by name.
    pub(crate) members: watch::Sender<Membership>,
    /// The exit of each agent whose watcher read `root` as cancelled when it joined the task.
    pub(crate) exits: watch::Sender<BTreeMap<Arc<str>, Exit>>,
    /// How long an agent has to finish `setup`, measured from its spawn.
    pub(crate) ready: Duration,
    /// How long an agent's task has to end after its stop token was cancelled.
    pub(crate) stop_grace: Duration,
}

/// What `start` returns for the agent it started.
pub(crate) struct Started {
    /// Reads the agent's name and state.
    pub(crate) handle: AgentHandle,
    /// A clone of the agent's stop token.
    pub(crate) stop: CancellationToken,
    /// Receives the agent's setup result.
    pub(crate) ready: oneshot::Receiver<ReadyResult>,
}

/// The join handle of an agent's task; dropping it aborts the task.
type AgentTask = AbortOnDropHandle<Outcome>;

/// What a watcher keeps for its agent.
struct Watched {
    name: Arc<str>,
    /// The agent's stop token.
    stop: CancellationToken,
    state: watch::Sender<AgentState>,
    policy: ExitPolicy,
    run_entered: Arc<AtomicBool>,
}

impl Shared {
    /// A state with no agent and no recorded exit.
    pub(crate) fn new(
        root: CancellationToken,
        tracker: TaskTracker,
        ready: Duration,
        stop_grace: Duration,
    ) -> Self {
        Self {
            root,
            tracker,
            members: watch::Sender::new(Membership::new()),
            exits: watch::Sender::new(BTreeMap::new()),
            ready,
            stop_grace,
        }
    }

    /// Starts the agent `name`: claims the name in `members` with the agent's state at
    /// `Starting`, then spawns the agent's task and its watcher on the tracker. Returns the
    /// agent's handle, a clone of its stop token and the receiver of its setup result.
    ///
    /// Returns `ShuttingDown` when `root` is cancelled and `DuplicateAgentName` when `members`
    /// holds the name; neither spawns a task. It must be called inside a tokio runtime.
    pub(crate) fn start(
        &self,
        name: Arc<str>,
        task: ErasedAgent,
        policy: ExitPolicy,
        gate: CancellationToken,
    ) -> Result<Started> {
        let _slot = self.tracker.token();
        if self.root.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let stop = self.root.child_token();
        let token = stop.child_token();
        let state = watch::Sender::new(AgentState::Starting);
        let handle = AgentHandle::new(Arc::clone(&name), state.subscribe());
        let member = Member {
            handle: handle.clone(),
            stop: stop.clone(),
        };
        let claimed =
            self.members
                .send_if_modified(|members| match members.entry(Arc::clone(&name)) {
                    Entry::Vacant(slot) => {
                        slot.insert(member);
                        true
                    }
                    Entry::Occupied(_) => false,
                });
        if !claimed {
            return Err(Error::DuplicateAgentName {
                agent: name.to_string(),
            });
        }
        let (ready, ready_rx) = oneshot::channel();
        let run_entered = Arc::new(AtomicBool::new(false));
        let ctx = Context::new(Arc::clone(&name), token);
        let links = Links {
            gate,
            ready,
            state: state.clone(),
            run_entered: Arc::clone(&run_entered),
        };
        let span = tracing::info_span!("agent", name = %name);
        let agent = self.spawn_task(task(ctx, links).instrument(span));
        let watched = Watched {
            name,
            stop: stop.clone(),
            state,
            policy,
            run_entered,
        };
        self.tracker
            .spawn(watch_agent(self.clone(), watched, agent));
        Ok(Started {
            handle,
            stop,
            ready: ready_rx,
        })
    }

    /// Spawns `task` on the tracker and returns the handle that aborts it when dropped.
    fn spawn_task(&self, task: impl Future<Output = Outcome> + Send + 'static) -> AgentTask {
        AbortOnDropHandle::new(self.tracker.spawn(task))
    }
}

/// Joins the agent's task and records its exit.
///
/// When the agent's stop token is cancelled before the task has ended, it writes `Stopping` and
/// aborts the task `stop_grace` later, or at once when `stop_grace` is zero. A cancel of the
/// agent's own token alone does neither. After the join, in this order: it records the exit for
/// the shutdown report when `root` is cancelled, removes the agent from `members`, writes
/// `Exited`, and cancels `root` when a `FailFast` agent whose `run` started exits as `Completed`,
/// `Failed` or `Panicked` while its stop token is not cancelled. The agent's state channel closes
/// after that last step. Dropping the future before it completes aborts the agent's task.
async fn watch_agent(shared: Shared, watched: Watched, mut agent: AgentTask) {
    let Watched {
        name,
        stop,
        state,
        policy,
        run_entered,
    } = watched;
    let joined = tokio::select! {
        biased;
        joined = &mut agent => joined,
        () = stop.cancelled() => {
            advance(&state, AgentState::Stopping);
            let in_grace = if shared.stop_grace.is_zero() {
                None
            } else {
                tokio::time::timeout(shared.stop_grace, &mut agent).await.ok()
            };
            match in_grace {
                Some(joined) => joined,
                None => {
                    agent.abort();
                    let joined = (&mut agent).await;
                    if matches!(&joined, Err(e) if e.is_cancelled()) {
                        tracing::warn!(agent = %name, "agent aborted at its grace deadline");
                    }
                    joined
                }
            }
        }
    };
    log_exit(&name, &joined);
    let exit = classify(joined);
    if shared.root.is_cancelled() {
        shared.exits.send_modify(|exits| {
            exits.insert(Arc::clone(&name), exit.clone());
        });
    }
    shared.members.send_modify(|members| {
        members.remove(&name);
    });
    advance(&state, AgentState::Exited(exit.clone()));
    let triggers = policy == ExitPolicy::FailFast
        && run_entered.load(Ordering::Acquire)
        && !stop.is_cancelled()
        && matches!(
            exit,
            Exit::Completed | Exit::Failed(_) | Exit::Panicked { .. }
        );
    if triggers {
        tracing::debug!(agent = %name, "fail-fast exit cancels the coalition");
        shared.root.cancel();
    }
    drop(state);
}

/// The `Exit` of a joined task.
fn classify(joined: std::result::Result<Outcome, JoinError>) -> Exit {
    match joined {
        Ok(Outcome {
            result: Ok(()),
            cancelled: false,
        }) => Exit::Completed,
        Ok(Outcome {
            result: Ok(()),
            cancelled: true,
        }) => Exit::Cancelled,
        Ok(Outcome { result: Err(e), .. }) => Exit::Failed(e),
        Err(e) => match e.try_into_panic() {
            Ok(payload) => Exit::Panicked {
                message: panic_message(payload.as_ref()),
            },
            Err(_) => Exit::Aborted,
        },
    }
}

/// The text of a panic payload that is a `&str` or a `String`.
fn panic_message(payload: &(dyn Any + Send)) -> Option<String> {
    payload
        .downcast_ref::<&'static str>()
        .map(|s| (*s).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
}

fn log_exit(name: &str, joined: &std::result::Result<Outcome, JoinError>) {
    match joined {
        Ok(Outcome { result: Ok(()), .. }) => tracing::debug!(agent = name, "agent returned"),
        Ok(Outcome { result: Err(e), .. }) => {
            tracing::warn!(agent = name, error = %e, "agent returned an error");
        }
        Err(e) if e.is_panic() => tracing::error!(agent = name, error = %e, "agent task panicked"),
        Err(e) => tracing::debug!(agent = name, error = %e, "agent task failed"),
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::poll_fn;
    use std::task::Poll;

    use super::*;
    use crate::agent::{Agent, erase};

    /// The hang guard of a wait.
    const GUARD: Duration = Duration::from_secs(5);

    /// An agent whose run waits until its token is cancelled.
    struct Idle;

    impl Agent for Idle {
        type Error = Infallible;

        async fn setup(&mut self, _ctx: &Context) -> std::result::Result<(), Infallible> {
            Ok(())
        }

        async fn run(self, ctx: Context) -> std::result::Result<(), Infallible> {
            ctx.cancelled().await;
            Ok(())
        }
    }

    /// A state with a live root, an empty tracker and no agent.
    fn shared() -> Shared {
        Shared::new(
            CancellationToken::new(),
            TaskTracker::new(),
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
    }

    /// Starts an `Idle` agent under `name` with a start gate that never opens, and returns the
    /// receiver of its setup result.
    fn start_idle(shared: &Shared, name: &str) -> Result<oneshot::Receiver<ReadyResult>> {
        shared
            .start(
                Arc::from(name),
                erase(Idle),
                ExitPolicy::Isolate,
                CancellationToken::new(),
            )
            .map(|started| started.ready)
    }

    /// What `start` returned, with a ready receiver shown as text.
    fn shown(
        started: &Result<oneshot::Receiver<ReadyResult>>,
    ) -> std::result::Result<&'static str, &Error> {
        started.as_ref().map(|_| "a ready receiver")
    }

    /// The names in `members`, in name order.
    fn member_names(shared: &Shared) -> Vec<String> {
        shared
            .members
            .borrow()
            .keys()
            .map(|name| name.to_string())
            .collect()
    }

    /// Cancels the root and waits until every task of `shared` has ended.
    async fn drain(shared: &Shared) {
        shared.root.cancel();
        shared.tracker.close();
        let drained = tokio::time::timeout(GUARD, shared.tracker.wait()).await;
        assert!(
            drained.is_ok(),
            "{} tasks still tracked {GUARD:?} after the root cancel",
            shared.tracker.len()
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn dropped_watcher_aborts_its_agent() {
        let shared = shared();
        let (held, dropped) = oneshot::channel::<()>();
        let (started_tx, started) = oneshot::channel::<()>();
        // The agent never reads a token; it pends on a future that nothing completes.
        let agent = shared.spawn_task(async move {
            let _held = held;
            // The test fails on its own guard when it has stopped listening.
            let _ = started_tx.send(());
            std::future::pending::<Outcome>().await
        });
        let started = tokio::time::timeout(GUARD, started).await;
        assert!(
            matches!(started, Ok(Ok(()))),
            "the agent's task did not start within {GUARD:?}: {started:?}"
        );

        let watched = Watched {
            name: Arc::from("a"),
            stop: shared.root.child_token(),
            state: watch::Sender::new(AgentState::Starting),
            policy: ExitPolicy::Isolate,
            run_entered: Arc::new(AtomicBool::new(false)),
        };
        let mut watcher = Box::pin(watch_agent(shared.clone(), watched, agent));
        let done = poll_fn(|cx| Poll::Ready(watcher.as_mut().poll(cx).is_ready())).await;
        assert!(
            !done,
            "the watcher completed in its first poll over a pending agent"
        );
        drop(watcher);

        let seen = tokio::time::timeout(GUARD, dropped).await;
        assert!(
            matches!(seen, Ok(Err(_))),
            "the agent's future was not dropped within {GUARD:?} of its watcher's drop: {seen:?}"
        );
    }

    /// How the task of one case of `stopped_fail_fast_case` ends.
    #[derive(Clone, Copy, Debug)]
    enum Ends {
        Completed,
        Failed,
        Panicked,
    }

    /// Runs `watch_agent` to its end over a `FailFast` agent whose `run` was entered, whose stop
    /// token is cancelled and whose task ends as `ends` names. `Err` holds the last state and
    /// the root's flag when they are not the exit that `ends` names and a live root.
    async fn stopped_fail_fast_case(ends: Ends) -> std::result::Result<(), String> {
        let shared = shared();
        let agent = shared.spawn_task(async move {
            match ends {
                Ends::Completed => Outcome {
                    result: Ok(()),
                    cancelled: false,
                },
                Ends::Failed => Outcome {
                    result: Err(Arc::new(std::fmt::Error)),
                    cancelled: false,
                },
                Ends::Panicked => panic!("the task of the Panicked case panics"),
            }
        });
        let stop = shared.root.child_token();
        stop.cancel();
        let state = watch::Sender::new(AgentState::Running);
        let seen = state.subscribe();
        let watched = Watched {
            name: Arc::from("a"),
            stop,
            state,
            policy: ExitPolicy::FailFast,
            run_entered: Arc::new(AtomicBool::new(true)),
        };
        let watcher = watch_agent(shared.clone(), watched, agent);
        if tokio::time::timeout(GUARD, watcher).await.is_err() {
            return Err(format!("the watcher did not return within {GUARD:?}"));
        }

        let last = seen.borrow().clone();
        let as_named = matches!(
            (ends, &last),
            (Ends::Completed, AgentState::Exited(Exit::Completed))
                | (Ends::Failed, AgentState::Exited(Exit::Failed(_)))
                | (Ends::Panicked, AgentState::Exited(Exit::Panicked { .. }))
        );
        let root_cancelled = shared.root.is_cancelled();
        if as_named && !root_cancelled {
            Ok(())
        } else {
            Err(format!(
                "state = {last:?} and the root cancelled = {root_cancelled}; want \
                 Exited({ends:?}) and false"
            ))
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fail_fast_ignores_every_exit_after_a_requested_stop() {
        let mut failures = Vec::new();
        for ends in [Ends::Completed, Ends::Failed, Ends::Panicked] {
            if let Err(e) = stopped_fail_fast_case(ends).await {
                failures.push(format!("{ends:?}: {e}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn start_after_the_root_cancel_spawns_nothing() {
        let shared = shared();
        shared.root.cancel();
        let started = start_idle(&shared, "a");
        let tasks = shared.tracker.len();
        let members = member_names(&shared);
        assert!(
            matches!(started, Err(Error::ShuttingDown)) && tasks == 0 && members.is_empty(),
            "start with the root cancelled = {:?}, with {tasks} tracked tasks and the members \
             {members:?}; want Err(ShuttingDown), 0 and []",
            shown(&started)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn start_of_a_claimed_name_spawns_nothing() {
        let shared = shared();
        let first = start_idle(&shared, "a");
        assert!(
            first.is_ok(),
            "the first start of a = {:?}, want Ok",
            shown(&first)
        );
        let claimed = shared.members.borrow().get("a").cloned();
        let before = shared.tracker.len();

        let second = start_idle(&shared, "a");
        let after = shared.tracker.len();
        let kept = shared.members.borrow().get("a").cloned();
        let names = member_names(&shared);
        drain(&shared).await;

        let duplicate = matches!(&second, Err(Error::DuplicateAgentName { agent }) if agent == "a");
        let same_member = matches!(
            (&claimed, &kept),
            (Some(claimed), Some(kept)) if claimed.stop == kept.stop
        );
        assert!(
            duplicate && after == before && same_member && names == ["a"],
            "the second start of a = {:?}, with {after} tracked tasks after {before} before, the \
             members {names:?} and the first member kept = {same_member}; want \
             Err(DuplicateAgentName {{ agent: \"a\" }}), {before}, [\"a\"] and true",
            shown(&second)
        );
    }
}
