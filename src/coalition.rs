//! The coalition: building a set of named agents, the start gate, dynamic membership (starting
//! and stopping one agent of a running coalition), and shutdown.

use std::collections::HashSet;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::{Instant, Sleep, sleep_until};
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::TaskTracker;

use crate::agent::{Agent, ErasedAgent, ReadyResult, erase};
use crate::error::{Error, Result};
use crate::lifecycle::{Shared, Started};
use crate::state::{AgentHandle, Exit, ExitPolicy, ShutdownReport};

/// The time limits of a coalition.
#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    /// How long each agent of a build and each agent started by `spawn_agent` has to finish
    /// `setup`, measured from its spawn.
    pub ready: Duration,
    /// How long an agent's task has to end after its token was cancelled by `stop_agent`, by
    /// `shutdown`, by a cancel of the coalition's token, or by a `spawn_agent` that failed or
    /// was dropped; a task that has not ended by then is aborted. With zero the abort follows
    /// the cancel at once, so an agent that would have returned can exit as `Aborted`.
    pub stop_grace: Duration,
}

impl Timeouts {
    /// The largest value `build` accepts for `ready` and for `stop_grace`: 365 days.
    pub const MAX: Duration = Duration::from_secs(365 * 24 * 60 * 60);
}

impl Default for Timeouts {
    /// `ready` is 30 s and `stop_grace` is 10 s.
    fn default() -> Self {
        Self {
            ready: Duration::from_secs(30),
            stop_grace: Duration::from_secs(10),
        }
    }
}

/// Collects the agents, timeouts and parent token of a coalition before `build`.
pub struct CoalitionBuilder {
    agents: Vec<(String, ErasedAgent, ExitPolicy)>,
    timeouts: Timeouts,
    parent: Option<CancellationToken>,
}

impl CoalitionBuilder {
    /// Adds an agent under `name` with the policy `ExitPolicy::Isolate`. Agents start in the
    /// order they are added.
    pub fn agent<A: Agent>(self, name: impl Into<String>, agent: A) -> Self {
        self.agent_with_policy(name, agent, ExitPolicy::Isolate)
    }

    /// Adds an agent under `name` with the exit policy `policy`. Agents start in the order they
    /// are added.
    pub fn agent_with_policy<A: Agent>(
        mut self,
        name: impl Into<String>,
        agent: A,
        policy: ExitPolicy,
    ) -> Self {
        self.agents.push((name.into(), erase(agent), policy));
        self
    }

    /// Sets the time limits; the default is `Timeouts::default()`.
    pub fn timeouts(mut self, timeouts: Timeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Makes the coalition's token a child of `token`, so that cancelling `token` cancels the coalition.
    pub fn parent(mut self, token: &CancellationToken) -> Self {
        self.parent = Some(token.child_token());
        self
    }

    /// Starts every agent, waits until each has finished `setup`, then opens the start gate and
    /// returns.
    ///
    /// No agent's `run` starts unless `build` returns `Ok`. On `Err`, every agent's task has
    /// ended before `build` returns. Dropping the future before it completes cancels every agent.
    /// The calling runtime must have the time driver enabled; without it `build` panics once it
    /// starts the first agent's ready timer.
    pub async fn build(self) -> Result<Coalition> {
        let Self {
            agents,
            timeouts,
            parent,
        } = self;

        let mut seen = HashSet::with_capacity(agents.len());
        for (name, _, _) in &agents {
            if !seen.insert(name.as_str()) {
                return Err(Error::DuplicateAgentName {
                    agent: name.clone(),
                });
            }
        }
        if timeouts.ready > Timeouts::MAX {
            return Err(Error::InvalidTimeout {
                field: "ready",
                value: timeouts.ready,
            });
        }
        if timeouts.stop_grace > Timeouts::MAX {
            return Err(Error::InvalidTimeout {
                field: "stop_grace",
                value: timeouts.stop_grace,
            });
        }

        let root = parent.unwrap_or_default();
        let guard = root.clone().drop_guard();
        let tracker = TaskTracker::new();
        let shared = Shared::new(
            root.clone(),
            tracker.clone(),
            timeouts.ready,
            timeouts.stop_grace,
        );
        if root.is_cancelled() {
            return Err(Error::Cancelled { agent: None });
        }

        let gate = CancellationToken::new();
        let mut waiting = Vec::with_capacity(agents.len());
        for (name, task, policy) in agents {
            match shared.start(Arc::from(name.as_str()), task, policy, gate.clone()) {
                Ok(started) => waiting.push(Waiting {
                    name,
                    ready: started.ready,
                    deadline: Box::pin(sleep_until(Instant::now() + timeouts.ready)),
                    done: false,
                }),
                Err(Error::ShuttingDown) => {
                    teardown(&root, &tracker).await;
                    return Err(Error::Cancelled { agent: Some(name) });
                }
                Err(e) => {
                    teardown(&root, &tracker).await;
                    return Err(e);
                }
            }
        }

        let ready = tokio::select! {
            biased;
            () = root.cancelled() => None,
            r = all_ready(&mut waiting, timeouts.ready) => Some(r),
        };
        match ready {
            None => {
                let agent = waiting.iter_mut().find_map(|w| {
                    let ready = w.done
                        || match w.ready.try_recv() {
                            Ok(Ok(())) => true,
                            Ok(Err(e)) => {
                                tracing::debug!(
                                    agent = %w.name,
                                    error = %e,
                                    "setup error seen at a startup cancel"
                                );
                                false
                            }
                            Err(_) => false,
                        };
                    (!ready).then(|| w.name.clone())
                });
                teardown(&root, &tracker).await;
                return Err(Error::Cancelled { agent });
            }
            Some(Err(e)) => {
                teardown(&root, &tracker).await;
                return Err(e);
            }
            Some(Ok(())) => {}
        }

        if root.is_cancelled() {
            teardown(&root, &tracker).await;
            return Err(Error::Cancelled { agent: None });
        }

        drop(guard.disarm());
        gate.cancel();
        Ok(Coalition { shared })
    }
}

/// One agent whose setup result `build` or `spawn_agent` waits on.
struct Waiting {
    name: String,
    ready: oneshot::Receiver<ReadyResult>,
    deadline: Pin<Box<Sleep>>,
    done: bool,
}

/// What one `spawn_agent` call holds while it waits on its agent. The fields drop in the order
/// written: the agent's stop token is cancelled before the ready receiver drops.
struct Spawning {
    /// Cancels the agent's stop token when it drops armed.
    guard: DropGuard,
    /// The agent's setup result and its ready deadline.
    waiting: Waiting,
}

/// Completes with `Ok` once every agent reported ready, or with the first failure found by
/// polling the agents in spawn order. For each agent a received result takes precedence over
/// its passed deadline.
fn all_ready(waiting: &mut [Waiting], timeout: Duration) -> impl Future<Output = Result<()>> + '_ {
    poll_fn(move |cx| {
        let mut pending = false;
        for w in waiting.iter_mut().filter(|w| !w.done) {
            match Pin::new(&mut w.ready).poll(cx) {
                Poll::Ready(Ok(Ok(()))) => w.done = true,
                Poll::Ready(Ok(Err(source))) => {
                    return Poll::Ready(Err(Error::Setup {
                        agent: w.name.clone(),
                        source,
                    }));
                }
                Poll::Ready(Err(_)) => {
                    return Poll::Ready(Err(Error::AgentDropped {
                        agent: w.name.clone(),
                    }));
                }
                Poll::Pending => match w.deadline.as_mut().poll(cx) {
                    Poll::Ready(()) => {
                        return Poll::Ready(Err(Error::ReadyTimeout {
                            agent: w.name.clone(),
                            timeout,
                        }));
                    }
                    Poll::Pending => pending = true,
                },
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    })
}

/// Cancels every agent and waits until every task of the coalition has ended.
async fn teardown(root: &CancellationToken, tracker: &TaskTracker) {
    root.cancel();
    tracker.close();
    tracker.wait().await;
}

/// A running set of named agents.
#[must_use = "dropping a Coalition cancels every agent"]
pub struct Coalition {
    shared: Shared,
}

impl Coalition {
    /// A builder with no agents, `Timeouts::default()` and no parent token.
    pub fn builder() -> CoalitionBuilder {
        CoalitionBuilder {
            agents: Vec::new(),
            timeouts: Timeouts::default(),
            parent: None,
        }
    }

    /// The coalition's root token; cancelling it cancels every agent.
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.shared.root
    }

    /// A handle to the agent named `name`, or `None` when no agent of that name is live. An
    /// agent is live from its spawn until its task has been joined.
    pub fn agent(&self, name: &str) -> Option<AgentHandle> {
        self.shared
            .members
            .borrow()
            .get(name)
            .map(|member| member.handle.clone())
    }

    /// The names of the live agents, in name order.
    pub fn agent_names(&self) -> Vec<String> {
        self.shared
            .members
            .borrow()
            .keys()
            .map(|name| name.to_string())
            .collect()
    }

    /// Starts one agent under `name` with the exit policy `policy` in a running coalition, waits
    /// until the agent has finished `setup`, then opens that agent's start gate and returns its
    /// handle. The other agents keep running during the call.
    ///
    /// The agent's `run` starts only when `spawn_agent` returns `Ok`. Returns `ShuttingDown`
    /// when the coalition's token is cancelled at the call and `DuplicateAgentName` when a live
    /// agent has the name; neither starts an agent. Returns `Setup` when the agent's `setup`
    /// returns an error, `AgentDropped` when its task ends with no setup result, `ReadyTimeout`
    /// when `setup` has not finished `Timeouts::ready` after the agent's spawn, and `Cancelled`
    /// when the coalition's token is cancelled or `stop_agent` stops the agent before the start
    /// gate opens. When one of these four errors is returned, the agent's task has ended and its
    /// name is free. A `setup` that never yields is the exception: its task cannot be ended, and
    /// `spawn_agent` does not return while it runs. Dropping the future after its first poll
    /// stops the agent; a future that was never polled starts nothing. The calling runtime must
    /// have the time driver enabled; without it `spawn_agent` panics once it starts the agent's
    /// ready timer.
    pub async fn spawn_agent<A: Agent>(
        &self,
        name: impl Into<String>,
        agent: A,
        policy: ExitPolicy,
    ) -> Result<AgentHandle> {
        let name = name.into();
        let shared = &self.shared;
        let gate = CancellationToken::new();
        let Started {
            handle,
            stop,
            ready,
        } = shared.start(Arc::from(name.as_str()), erase(agent), policy, gate.clone())?;
        let guard = stop.clone().drop_guard();
        let deadline = Box::pin(sleep_until(Instant::now() + shared.ready));
        let mut spawning = Spawning {
            guard,
            waiting: Waiting {
                name: name.clone(),
                ready,
                deadline,
                done: false,
            },
        };

        let waited = tokio::select! {
            biased;
            () = shared.root.cancelled() => None,
            () = stop.cancelled() => None,
            r = all_ready(std::slice::from_mut(&mut spawning.waiting), shared.ready) => Some(r),
        };
        let started = match waited {
            None => Err(Error::Cancelled { agent: Some(name) }),
            Some(Err(e)) => Err(e),
            Some(Ok(())) if shared.root.is_cancelled() || stop.is_cancelled() => {
                Err(Error::Cancelled { agent: Some(name) })
            }
            Some(Ok(())) => Ok(()),
        };
        match started {
            Ok(()) => {
                drop(spawning.guard.disarm());
                gate.cancel();
                Ok(handle)
            }
            Err(e) => {
                stop.cancel();
                if handle.exited().await.is_none() {
                    tracing::debug!(
                        agent = handle.name(),
                        "no exit was recorded for the agent of a failed spawn"
                    );
                }
                Err(e)
            }
        }
    }

    /// Stops the agent named `name` and returns how its task ended.
    ///
    /// It cancels the agent's token; a task that has not ended `Timeouts::stop_grace` after
    /// the first stop of that agent is aborted. A second or concurrent call for the same agent
    /// waits for the same exit. Once the returned future has been polled, the stop goes on when
    /// the future is dropped. Returns `ShuttingDown` when the coalition's token is cancelled
    /// and no agent is live, `UnknownAgent` in every other case where no agent of that name is
    /// live, and `AgentLost` when the agent's task ended and no exit was recorded for it.
    pub async fn stop_agent(&self, name: &str) -> Result<Exit> {
        let (member, none_live) = {
            let members = self.shared.members.borrow();
            (members.get(name).cloned(), members.is_empty())
        };
        let Some(member) = member else {
            return Err(if none_live && self.shared.root.is_cancelled() {
                Error::ShuttingDown
            } else {
                Error::UnknownAgent {
                    agent: name.to_owned(),
                }
            });
        };
        member.stop.cancel();
        member
            .handle
            .exited()
            .await
            .ok_or_else(|| Error::AgentLost {
                agent: name.to_owned(),
            })
    }

    /// Cancels every agent, waits until every task of the coalition has ended, and returns the
    /// exit of each agent that was live when the coalition's token was seen cancelled.
    ///
    /// Every task has ended at most `Timeouts::stop_grace` after the cancel, except a task that
    /// never yields. Every call returns the same report, a call after a cancel of the
    /// coalition's token included. Returns `AgentLost` when an agent's task ended and no exit
    /// was recorded for it; the error names the first such agent in name order.
    pub async fn shutdown(&self) -> Result<ShutdownReport> {
        self.shared.root.cancel();
        self.shared.tracker.close();
        self.shared.tracker.wait().await;
        let lost = self.shared.members.borrow().keys().next().cloned();
        if let Some(agent) = lost {
            return Err(Error::AgentLost {
                agent: agent.to_string(),
            });
        }
        Ok(ShutdownReport::new(self.shared.exits.borrow().clone()))
    }
}

impl Drop for Coalition {
    /// Cancels the root token. It does not wait for the agents.
    fn drop(&mut self) {
        self.shared.root.cancel();
    }
}
