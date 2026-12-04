//! The report `shutdown` returns: which agents it holds, their exits, and when `shutdown`
//! returns with an agent that ignores its token.

#[macro_use]
mod common;

use std::time::Duration;

use common::{
    Flavor, GUARD, LONG_IDLE, PAUSED_GUARD, Probe, RunThen, TestAgent, Then, built, check_flavor,
    exits_of, handle_of, idle_long, shut_down, wait_exit, wait_running,
};
use live_agent_bus::{Coalition, Exit, Timeouts};
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// The stop grace of the test on a paused clock.
const GRACE: Duration = Duration::from_secs(10);

/// Every failed check of: `a` completes and is joined, then `shutdown` runs twice with `b` and
/// `c` running.
async fn report_case() -> Result<Vec<String>, String> {
    let probe = Probe::new();
    let (release, release_rx) = oneshot::channel();
    let builder = Coalition::builder()
        .agent("c", TestAgent::new(&probe, Then::Ok))
        .agent(
            "a",
            TestAgent::new(&probe, Then::Ok).run_then(release_rx, RunThen::Ok),
        )
        .agent("b", TestAgent::new(&probe, Then::Ok));
    let c = built(builder, GUARD).await?;
    let a = handle_of(&c, "a")?;
    for name in ["a", "b", "c"] {
        wait_running(&handle_of(&c, name)?, GUARD).await?;
    }
    if release.send(()).is_err() {
        return Err("a's run does not wait on its release".to_owned());
    }
    let exit = wait_exit(&a, GUARD).await?;
    if !matches!(exit, Some(Exit::Completed)) {
        return Err(format!("a: exited() = {exit:?}, want Some(Completed)"));
    }

    let first = shut_down(&c, GUARD).await?;
    let mut failures = Vec::new();
    let exits = exits_of(&first);
    if exits != ["b: Cancelled", "c: Cancelled"] {
        failures.push(format!(
            "exits() = {exits:?}, want [\"b: Cancelled\", \"c: Cancelled\"]"
        ));
    }
    let a_reported = first.get("a");
    if a_reported.is_some() {
        failures.push(format!("get(\"a\") = {a_reported:?}, want None"));
    }
    let b_reported = first.get("b");
    if !matches!(b_reported, Some(Exit::Cancelled)) {
        failures.push(format!("get(\"b\") = {b_reported:?}, want Some(Cancelled)"));
    }
    let second = exits_of(&shut_down(&c, GUARD).await?);
    if second != exits {
        failures.push(format!(
            "the second call's exits() = {second:?}, the first call's = {exits:?}"
        ));
    }
    Ok(failures)
}

on_all_flavors!(
    shutdown_returns_a_report_of_the_agents_live_at_the_drain,
    |flavor| {
        match report_case().await {
            Ok(failures) => assert!(failures.is_empty(), "{flavor:?}: {failures:#?}"),
            Err(e) => panic!("{flavor:?}: {e}"),
        }
    }
);

/// Every failed check of: `shutdown` runs twice with `a` ignoring its token and `b` running.
async fn abort_at_grace_case() -> Result<Vec<String>, String> {
    let a_probe = Probe::new();
    let b_probe = Probe::new();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            stop_grace: GRACE,
            ..Timeouts::default()
        })
        .agent("a", TestAgent::new(&a_probe, Then::Ok).ignore_token())
        .agent("b", TestAgent::new(&b_probe, Then::Ok));
    let c = built(builder, PAUSED_GUARD).await?;
    for name in ["a", "b"] {
        wait_running(&handle_of(&c, name)?, PAUSED_GUARD).await?;
    }

    let start = Instant::now();
    let first = shut_down(&c, PAUSED_GUARD).await?;
    let at = start.elapsed();
    let mut failures = Vec::new();
    if at != GRACE {
        failures.push(format!("shutdown returned at {at:?}, want {GRACE:?}"));
    }
    let exits = exits_of(&first);
    if exits != ["a: Aborted", "b: Cancelled"] {
        failures.push(format!(
            "exits() = {exits:?}, want [\"a: Aborted\", \"b: Cancelled\"]"
        ));
    }
    let live = a_probe.live();
    if live != 0 {
        failures.push(format!(
            "a's future is not dropped after shutdown: live = {live}, want 0"
        ));
    }

    let start = Instant::now();
    let second = exits_of(&shut_down(&c, PAUSED_GUARD).await?);
    let at = start.elapsed();
    if at != Duration::ZERO {
        failures.push(format!("the second shutdown took {at:?}, want 0 ns"));
    }
    if second != exits {
        failures.push(format!(
            "the second call's exits() = {second:?}, the first call's = {exits:?}"
        ));
    }
    Ok(failures)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn shutdown_aborts_an_agent_that_ignores_its_token_at_exactly_stop_grace() {
    match abort_at_grace_case().await {
        Ok(failures) => assert!(failures.is_empty(), "{failures:#?}"),
        Err(e) => panic!("{e}"),
    }
}

/// Every failed check of: `shutdown` runs `LONG_IDLE` after `build`, with `a` ignoring its token
/// and `b` running.
async fn shutdown_after_idle_case() -> Result<Vec<String>, String> {
    let a_probe = Probe::new();
    let b_probe = Probe::new();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            stop_grace: GRACE,
            ..Timeouts::default()
        })
        .agent("a", TestAgent::new(&a_probe, Then::Ok).ignore_token())
        .agent("b", TestAgent::new(&b_probe, Then::Ok));
    let c = built(builder, PAUSED_GUARD).await?;
    for name in ["a", "b"] {
        wait_running(&handle_of(&c, name)?, PAUSED_GUARD).await?;
    }
    idle_long().await?;

    let start = Instant::now();
    let report = shut_down(&c, PAUSED_GUARD).await?;
    let at = start.elapsed();
    let mut failures = Vec::new();
    if at != GRACE {
        failures.push(format!(
            "shutdown after {LONG_IDLE:?} returned at {at:?}, want {GRACE:?}"
        ));
    }
    let exits = exits_of(&report);
    if exits != ["a: Aborted", "b: Cancelled"] {
        failures.push(format!(
            "exits() = {exits:?}, want [\"a: Aborted\", \"b: Cancelled\"]"
        ));
    }
    Ok(failures)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn shutdown_after_a_long_idle_time_returns_the_report() {
    match shutdown_after_idle_case().await {
        Ok(failures) => assert!(failures.is_empty(), "{failures:#?}"),
        Err(e) => panic!("{e}"),
    }
}

async fn parent_cancel_case() -> Result<(), String> {
    let probe = Probe::new();
    let parent = CancellationToken::new();
    let builder = Coalition::builder()
        .parent(&parent)
        .agent("b", TestAgent::new(&probe, Then::Ok))
        .agent("a", TestAgent::new(&probe, Then::Ok));
    let c = built(builder, GUARD).await?;
    let handles = [handle_of(&c, "a")?, handle_of(&c, "b")?];
    for h in &handles {
        wait_running(h, GUARD).await?;
    }
    parent.cancel();
    for h in &handles {
        let exit = wait_exit(h, GUARD).await?;
        if !matches!(exit, Some(Exit::Cancelled)) {
            return Err(format!(
                "{}: exited() = {exit:?} after the parent cancel, want Some(Cancelled)",
                h.name()
            ));
        }
    }
    let exits = exits_of(&shut_down(&c, GUARD).await?);
    if exits != ["a: Cancelled", "b: Cancelled"] {
        return Err(format!(
            "exits() = {exits:?} after a parent cancel, want [\"a: Cancelled\", \"b: Cancelled\"]"
        ));
    }
    Ok(())
}

on_all_flavors!(
    shutdown_after_a_parent_cancel_returns_that_drains_report,
    |flavor| {
        if let Err(e) = parent_cancel_case().await {
            panic!("{flavor:?}: {e}");
        }
    }
);
