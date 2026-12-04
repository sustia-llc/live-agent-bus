use live_agent_bus::Error;

fn describe(e: &Error) -> &'static str {
    match e {
        Error::DuplicateAgentName { .. } => "duplicate",
        Error::Setup { .. } => "setup",
        Error::ReadyTimeout { .. } => "ready timeout",
        Error::AgentDropped { .. } => "agent dropped",
        Error::Cancelled { .. } => "cancelled",
        Error::ShuttingDown => "shutting down",
        Error::InvalidTimeout { .. } => "invalid timeout",
        Error::UnknownAgent { .. } => "unknown agent",
        Error::AgentLost { .. } => "agent lost",
    }
}

fn main() {
    tracing::info!("{}", describe(&Error::ShuttingDown));
}
