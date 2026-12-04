use live_agent_bus::Exit;

fn describe(e: &Exit) -> &'static str {
    match e {
        Exit::Completed => "completed",
        Exit::Failed(_) => "failed",
        Exit::Panicked { .. } => "panicked",
        Exit::Cancelled => "cancelled",
        Exit::Aborted => "aborted",
    }
}

fn main() {
    tracing::info!("{}", describe(&Exit::Completed));
}
