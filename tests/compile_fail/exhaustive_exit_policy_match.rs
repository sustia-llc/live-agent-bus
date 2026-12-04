use live_agent_bus::ExitPolicy;

fn describe(p: &ExitPolicy) -> &'static str {
    match p {
        ExitPolicy::Isolate => "isolate",
        ExitPolicy::FailFast => "fail fast",
    }
}

fn main() {
    tracing::info!("{}", describe(&ExitPolicy::Isolate));
}
