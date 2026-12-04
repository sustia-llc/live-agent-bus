//! A dropped `build`, `shutdown`, a dropped coalition, the parent token and a dropped runtime.

#[macro_use]
mod common;

use std::time::Duration;

use common::{
    Flavor, GUARD, Probe, TestAgent, Then, built, check_flavor, expect_ok, guarded, shutdown_ok,
    wait_count,
};
use live_agent_bus::{Coalition, Error};
use tokio::runtime::{Builder, Runtime};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// The guard on `live` reaching 0 after a dropped `build`.
const DROP_GUARD: Duration = Duration::from_secs(1);

async fn dropped_build_leaves_no_agent() {
    let probe = Probe::new();
    let build = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Never))
        .agent("b", TestAgent::new(&probe, Then::Never))
        .build();
    tokio::select! {
        biased;
        r = build => {
            let ok = r.is_ok();
            panic!("build returned (ok = {ok}) with both setups stalled");
        }
        () = wait_count(&probe.entered_setup, "entered_setup", 2, GUARD) => {}
    }
    wait_count(&probe.live, "live", 0, DROP_GUARD).await;
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dropped_build_leaves_no_agent_paused() {
    dropped_build_leaves_no_agent().await;
}

on_all_flavors!(dropped_build_leaves_no_agent_all, |_flavor| {
    dropped_build_leaves_no_agent().await;
});

/// Builds two agents that run until cancelled and waits until both runs have started.
async fn running(probe: &Probe, parent: Option<&CancellationToken>) -> Coalition {
    let mut builder = Coalition::builder()
        .agent("a", TestAgent::new(probe, Then::Ok))
        .agent("b", TestAgent::new(probe, Then::Ok));
    if let Some(p) = parent {
        builder = builder.parent(p);
    }
    let c = expect_ok(builder.build().await, "two cooperative agents");
    wait_count(&probe.entered_run, "entered_run", 2, GUARD).await;
    c
}

/// Runs `shutdown` under `guard` and returns how long it took.
async fn guarded_shutdown(c: &Coalition, probe: &Probe, guard: Duration, which: &str) -> Duration {
    let start = Instant::now();
    match tokio::time::timeout(guard, c.shutdown()).await {
        Err(_) => panic!(
            "{which} shutdown did not return within {guard:?}; live = {}",
            probe.live()
        ),
        Ok(Err(e)) => panic!("{which} shutdown returned {e:?}"),
        Ok(Ok(_)) => {}
    }
    start.elapsed()
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn shutdown_waits_for_every_agent_and_repeats_at_once() {
    let probe = Probe::new();
    let c = running(&probe, None).await;
    guarded_shutdown(&c, &probe, GUARD, "first").await;
    let live = probe.live();
    assert_eq!(live, 0, "live = {live} after shutdown, want 0");
    let second = guarded_shutdown(&c, &probe, GUARD, "second").await;
    assert_eq!(
        second,
        Duration::ZERO,
        "second shutdown took {second:?}, want 0 ns"
    );
}

on_all_flavors!(shutdown_waits_for_every_agent, |flavor| {
    let probe = Probe::new();
    let c = running(&probe, None).await;
    guarded_shutdown(&c, &probe, GUARD, "first").await;
    let live = probe.live();
    assert_eq!(live, 0, "{flavor:?}: live = {live} after shutdown, want 0");
    guarded_shutdown(&c, &probe, GUARD, "second").await;
});

on_all_flavors!(dropped_coalition_cancels_its_token, |flavor| {
    let probe = Probe::new();
    let c = running(&probe, None).await;
    let token = c.cancellation_token().clone();
    drop(c);
    assert!(
        token.is_cancelled(),
        "{flavor:?}: token not cancelled after the coalition dropped"
    );
    wait_count(&probe.live, "live", 0, GUARD).await;
});

on_all_flavors!(
    parent_cancel_reaches_the_coalition_only_downwards,
    |flavor| {
        let probe = Probe::new();
        let p = CancellationToken::new();
        let c = running(&probe, Some(&p)).await;
        c.cancellation_token().cancel();
        assert!(
            !p.is_cancelled(),
            "{flavor:?}: cancelling the coalition's token cancelled the parent"
        );
        shutdown_ok(&c).await;

        let probe = Probe::new();
        let p = CancellationToken::new();
        let c = running(&probe, Some(&p)).await;
        p.cancel();
        assert!(
            c.cancellation_token().is_cancelled(),
            "{flavor:?}: parent cancel did not cancel the coalition's token"
        );
        wait_count(&probe.live, "live", 0, GUARD).await;
        shutdown_ok(&c).await;
    }
);

/// A current-thread runtime with the time driver.
fn new_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime build")
}

/// Every failed check of: `stop_agent("b")`, then `shutdown`, on a coalition of `a` and `b`
/// whose runtime was dropped.
async fn lost_agents_case(c: &Coalition) -> Vec<String> {
    let mut failures = Vec::new();
    match guarded("stop_agent(\"b\")", GUARD, c.stop_agent("b")).await {
        Ok(Err(Error::AgentLost { agent })) if agent == "b" => {}
        Ok(other) => failures.push(format!(
            "stop_agent(\"b\") = {other:?}, want Err(AgentLost {{ agent: \"b\" }})"
        )),
        Err(e) => failures.push(e),
    }
    match guarded("shutdown", GUARD, c.shutdown()).await {
        Ok(Err(Error::AgentLost { agent })) if agent == "a" => {}
        Ok(other) => failures.push(format!(
            "shutdown = {other:?}, want Err(AgentLost {{ agent: \"a\" }})"
        )),
        Err(e) => failures.push(e),
    }
    failures
}

#[test]
fn shutdown_and_stop_return_agent_lost_after_the_runtime_was_dropped() {
    let probe = Probe::new();
    let builder = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Ok))
        .agent("b", TestAgent::new(&probe, Then::Ok));
    let first = new_runtime();
    let c = first.block_on(built(builder, GUARD));
    drop(first);
    let c = c.unwrap_or_else(|e| panic!("on the first runtime: {e}"));

    let second = new_runtime();
    let failures = second.block_on(lost_agents_case(&c));
    assert!(failures.is_empty(), "{failures:#?}");
}
