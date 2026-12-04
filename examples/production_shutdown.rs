//! Runs a coalition under SIGTERM and SIGINT: both signals are registered before the build and
//! raced against it, the coalition sets `Timeouts` with a stop grace of one second, one agent has
//! the policy `FailFast`, and one agent ignores its token. After a signal, or a cancel of the
//! coalition's token, it shuts the coalition down, which aborts the agent that ignored its token,
//! and logs how each agent exited.
//!
//! Unix only: it uses `tokio::signal::unix` and does not build on another host.

use std::convert::Infallible;
use std::time::Duration;

use live_agent_bus::{Agent, Coalition, Context, ExitPolicy, Timeouts};
use tokio::signal::unix::{Signal, SignalKind, signal};

// An agent whose `run` waits until its token is cancelled.
struct Worker;

impl Agent for Worker {
    type Error = Infallible;

    async fn setup(&mut self, _ctx: &Context) -> Result<(), Infallible> {
        Ok(())
    }

    async fn run(self, ctx: Context) -> Result<(), Infallible> {
        ctx.cancelled().await;
        Ok(())
    }
}

// An agent whose `run` never reads its token and never returns.
struct Stuck;

impl Agent for Stuck {
    type Error = Infallible;

    async fn setup(&mut self, _ctx: &Context) -> Result<(), Infallible> {
        Ok(())
    }

    async fn run(self, _ctx: Context) -> Result<(), Infallible> {
        std::future::pending().await
    }
}

// Completes at the first SIGTERM or SIGINT and returns that signal's name.
async fn signalled(term: &mut Signal, int: &mut Signal) -> &'static str {
    tokio::select! {
        _ = term.recv() => "SIGTERM",
        _ = int.recv() => "SIGINT",
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Events go to standard output through the default `fmt` subscriber. The library's own
    // events, such as the warning for an aborted agent, go there too.
    tracing_subscriber::fmt().init();

    // `signal` installs each handler at the call, before any agent starts.
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;

    // `ready` is how long each agent has to finish `setup`; `stop_grace` is how long a task has
    // to end after a cancel before it is aborted. If `worker` returned or panicked with no stop
    // requested, its `FailFast` policy would cancel the coalition's token.
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            ready: Duration::from_secs(5),
            stop_grace: Duration::from_secs(1),
        })
        .agent_with_policy("worker", Worker, ExitPolicy::FailFast)
        .agent("stuck", Stuck);

    // A signal during the build drops the `build` future, which cancels every agent that it
    // started; the program then ends.
    let coalition = tokio::select! {
        built = builder.build() => built?,
        name = signalled(&mut term, &mut int) => {
            tracing::info!(signal = name, "signal during startup; no agent runs");
            return Ok(());
        }
    };
    tracing::info!("running; send SIGTERM or SIGINT to stop");

    // Wait for a signal, or for a cancel of the coalition's token.
    tokio::select! {
        name = signalled(&mut term, &mut int) => {
            tracing::info!(signal = name, "signal received; shutting down");
        }
        () = coalition.cancellation_token().cancelled() => {
            tracing::info!("the coalition's token was cancelled; shutting down");
        }
    }

    // `shutdown` cancels both agents. `worker` returns; `stuck` has not ended one second later
    // and is aborted, so the report holds `Aborted` for it.
    let report = coalition.shutdown().await?;
    for (name, exit) in report.exits() {
        tracing::info!(agent = name, ?exit, "agent exited");
    }
    Ok(())
}
