//! The agent trait, the context an agent runs with, and the crate-private erased form.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{oneshot, watch};
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

use crate::error::SharedError;
use crate::state::{AgentState, advance};

/// A unit of work that a coalition starts in two phases.
///
/// `setup` runs before the agent counts as ready; the coalition races it against the agent's token.
/// `run` starts after the start gate of the agent's own start is open: for an agent of a build,
/// after every agent of the build is ready; for an agent started by `spawn_agent`, after its own
/// `setup`.
pub trait Agent: Send + Sized + 'static {
    /// The error `setup` and `run` return.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Prepares the agent. Returning `Ok` reports the agent ready.
    fn setup(
        &mut self,
        ctx: &Context,
    ) -> impl Future<Output = std::result::Result<(), Self::Error>> + Send;

    /// Runs the agent until it finishes or observes its token cancelled.
    fn run(self, ctx: Context)
    -> impl Future<Output = std::result::Result<(), Self::Error>> + Send;
}

/// An agent's name and its cancellation token.
#[derive(Clone, Debug)]
pub struct Context {
    name: Arc<str>,
    token: CancellationToken,
}

impl Context {
    pub(crate) fn new(name: Arc<str>, token: CancellationToken) -> Self {
        Self { name, token }
    }

    /// The agent's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The agent's token; the coalition cancels it to stop the agent.
    pub fn token(&self) -> &CancellationToken {
        &self.token
    }

    /// A future that completes once the agent's token is cancelled.
    pub fn cancelled(&self) -> WaitForCancellationFuture<'_> {
        self.token.cancelled()
    }

    /// Whether the agent's token is cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }
}

/// What an agent's task returns.
#[derive(Debug)]
pub(crate) struct Outcome {
    pub(crate) result: std::result::Result<(), SharedError>,
    /// Whether the agent's token was cancelled when the task returned.
    pub(crate) cancelled: bool,
}

/// The setup result an agent sends to the `build` or `spawn_agent` call that waits on it.
pub(crate) type ReadyResult = std::result::Result<(), SharedError>;

/// An agent's task after type erasure.
pub(crate) type AgentFuture = Pin<Box<dyn Future<Output = Outcome> + Send>>;

/// What an agent's task shares with the `build` or `spawn_agent` call that waits on it and with
/// its watcher.
pub(crate) struct Links {
    /// The start gate; `run` starts once it is cancelled.
    pub(crate) gate: CancellationToken,
    /// Carries the setup result to that call.
    pub(crate) ready: oneshot::Sender<ReadyResult>,
    /// The agent's state; the task writes `Ready` and `Running`.
    pub(crate) state: watch::Sender<AgentState>,
    /// Set by the task before it polls `run`.
    pub(crate) run_entered: Arc<AtomicBool>,
}

/// Builds an agent's task from its context and its links.
pub(crate) type ErasedAgent = Box<dyn FnOnce(Context, Links) -> AgentFuture + Send>;

/// Erases `agent` into the closure that builds its task.
pub(crate) fn erase<A: Agent>(agent: A) -> ErasedAgent {
    Box::new(move |ctx, links| Box::pin(wrapper(agent, ctx, links)))
}

fn share<E: std::error::Error + Send + Sync + 'static>(e: E) -> SharedError {
    Arc::new(e)
}

/// The agent's task: setup raced against the token, the ready report, the start gate, then `run`.
async fn wrapper<A: Agent>(mut agent: A, ctx: Context, links: Links) -> Outcome {
    let Links {
        gate,
        ready,
        state,
        run_entered,
    } = links;
    let token = ctx.token().clone();
    let setup = tokio::select! {
        biased;
        () = token.cancelled() => {
            tracing::debug!(agent = ctx.name(), "cancelled before run");
            return Outcome { result: Ok(()), cancelled: true };
        }
        r = agent.setup(&ctx) => r,
    };
    if let Err(e) = setup {
        let e = share(e);
        if ready.send(Err(Arc::clone(&e))).is_err() {
            tracing::debug!(agent = ctx.name(), "setup error had no waiter");
        }
        return Outcome {
            result: Err(e),
            cancelled: token.is_cancelled(),
        };
    }
    advance(&state, AgentState::Ready);
    if ready.send(Ok(())).is_err() {
        tracing::debug!(agent = ctx.name(), "ready had no waiter");
        return Outcome {
            result: Ok(()),
            cancelled: token.is_cancelled(),
        };
    }
    tokio::select! {
        biased;
        () = token.cancelled() => {
            tracing::debug!(agent = ctx.name(), "cancelled before run");
            return Outcome { result: Ok(()), cancelled: true };
        }
        () = gate.cancelled() => {}
    }
    run_entered.store(true, Ordering::Release);
    advance(&state, AgentState::Running);
    let result = agent.run(ctx).await.map_err(share);
    Outcome {
        result,
        cancelled: token.is_cancelled(),
    }
}
