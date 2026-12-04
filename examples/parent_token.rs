//! Builds a coalition of two agents under a cancellation token that the program owns, cancels
//! that token, and logs how each agent exited.

use std::convert::Infallible;

use live_agent_bus::{Agent, Coalition, Context};
use tokio_util::sync::CancellationToken;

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

    // The program owns this token.
    let parent = CancellationToken::new();

    // The coalition's token is a child of `parent`.
    let coalition = Coalition::builder()
        .parent(&parent)
        .agent("a", Idle)
        .agent("b", Idle)
        .build()
        .await?;

    // Cancelling `parent` cancels both agents.
    parent.cancel();

    // `shutdown` waits until both tasks have ended and returns each exit, in name order.
    let report = coalition.shutdown().await?;
    for (name, exit) in report.exits() {
        tracing::info!(agent = name, ?exit, "agent exited");
    }
    Ok(())
}
