use live_agent_bus::AgentState;

fn describe(s: &AgentState) -> &'static str {
    match s {
        AgentState::Starting => "starting",
        AgentState::Ready => "ready",
        AgentState::Running => "running",
        AgentState::Stopping => "stopping",
        AgentState::Exited(_) => "exited",
    }
}

fn main() {
    tracing::info!("{}", describe(&AgentState::Starting));
}
