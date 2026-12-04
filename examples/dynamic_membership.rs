//! Changes the agents of a running coalition: starts a second agent, stops it, starts another
//! agent under the freed name, and logs each step, the two refused calls and the shutdown report.

use std::convert::Infallible;

use live_agent_bus::{Agent, Coalition, Context, ExitPolicy};

// An agent whose `run` waits until its token is cancelled.
struct Idle;

impl Agent for Idle {
    type Error = Infallible;

    async fn setup(&mut self, _ctx: &Context) -> Result<(), Infallible> {
        Ok(())
    }

    async fn run(self, ctx: Context) -> Result<(), Infallible> {
        ctx.cancelled().await;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> live_agent_bus::Result<()> {
    // Events go to standard output through the default `fmt` subscriber.
    tracing_subscriber::fmt().init();

    // The coalition starts with one agent.
    let coalition = Coalition::builder().agent("a", Idle).build().await?;
    tracing::info!(agents = ?coalition.agent_names(), "built");

    // `spawn_agent` returns once `b` has finished `setup`, while `a` keeps running. The handle
    // reads `Ready` until `b`'s `run` has started, and `Running` after that.
    let b = coalition
        .spawn_agent("b", Idle, ExitPolicy::Isolate)
        .await?;
    tracing::info!(agent = b.name(), state = ?b.state(), "spawned");

    // `b` is live, so a second agent under that name is refused with `DuplicateAgentName`.
    if let Err(error) = coalition.spawn_agent("b", Idle, ExitPolicy::Isolate).await {
        tracing::info!(?error, "spawn under a live name refused");
    }

    // `stop_agent` cancels `b` alone and returns how its task ended. The handle of the stopped
    // agent stays readable.
    let exit = coalition.stop_agent("b").await?;
    tracing::info!(agent = b.name(), ?exit, state = ?b.state(), "stopped");

    // The name is free once `stop_agent` has returned.
    let b = coalition
        .spawn_agent("b", Idle, ExitPolicy::Isolate)
        .await?;
    tracing::info!(agent = b.name(), state = ?b.state(), "spawned under the freed name");

    // The live agents, in name order.
    tracing::info!(agents = ?coalition.agent_names(), "live agents");

    // No agent is named `nobody`, so the stop is refused with `UnknownAgent`.
    if let Err(error) = coalition.stop_agent("nobody").await {
        tracing::info!(?error, "stop of an unknown name refused");
    }

    // `shutdown` cancels both agents, waits until both tasks have ended and returns each exit,
    // in name order.
    let report = coalition.shutdown().await?;
    tracing::info!(exits = ?report.exits().collect::<Vec<_>>(), "shut down");
    Ok(())
}
