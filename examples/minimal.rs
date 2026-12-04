//! Builds a coalition of two agents, waits for Ctrl-C, shuts the coalition down, and logs how
//! each agent exited.

use std::convert::Infallible;

use live_agent_bus::{Agent, Coalition, Context};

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
async fn main() -> anyhow::Result<()> {
    // Events go to standard output through the default `fmt` subscriber.
    tracing_subscriber::fmt().init();

    // `build` returns once both agents have finished `setup`.
    let coalition = Coalition::builder()
        .agent("a", Idle)
        .agent("b", Idle)
        .build()
        .await?;
    tracing::info!("running; press Ctrl-C to stop");

    // The first poll of `ctrl_c` installs the SIGINT handler; the future completes at the next
    // SIGINT.
    tokio::signal::ctrl_c().await?;

    // `shutdown` cancels both agents, waits until both tasks have ended and returns each exit,
    // in name order.
    let report = coalition.shutdown().await?;
    for (name, exit) in report.exits() {
        tracing::info!(agent = name, ?exit, "agent exited");
    }
    Ok(())
}
