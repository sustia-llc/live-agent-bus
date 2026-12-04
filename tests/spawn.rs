//! `spawn_agent`: the handle it returns, the start gate of a spawned agent, a taken name, the
//! setup outcomes, the ready timeout, a cancelled coalition, the reuse of a name, the state edges
//! of a spawn, concurrent spawns of one name, a stop during a spawn, a shutdown during a spawn, a
//! dropped spawn future, and the exit policy of a failed spawn.

#[macro_use]
mod common;

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use common::{
    Flavor, GUARD, LONG_IDLE, PAUSED_GUARD, Probe, RunThen, TestAgent, TestError, Then, built,
    check_flavor, exits_of, guarded, handle_of, idle_long, naive_spawn, poll_once, shut_down,
    wait_count, wait_exit, wait_joined, wait_running, wait_state,
};
use live_agent_bus::{AgentHandle, AgentState, Coalition, Error, Exit, ExitPolicy, Timeouts};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// A built coalition whose one agent `b` reads `Running`.
struct Base {
    c: Coalition,
    b: AgentHandle,
}

/// Builds `b`, which runs until cancelled under `ExitPolicy::Isolate`, with `timeouts`. Returns
/// once `b` reads `Running`.
async fn base(timeouts: Timeouts, guard: Duration) -> Result<Base, String> {
    let probe = Probe::new();
    let builder = Coalition::builder()
        .timeouts(timeouts)
        .agent("b", TestAgent::new(&probe, Then::Ok));
    let c = built(builder, guard).await?;
    let b = handle_of(&c, "b")?;
    wait_running(&b, guard).await?;
    Ok(Base { c, b })
}

/// Checks that `b` reads `Running` and that the coalition's root token is not cancelled.
fn b_runs_and_root_is_live(base: &Base) -> Result<(), String> {
    let state = base.b.state();
    let cancelled = base.c.cancellation_token().is_cancelled();
    if matches!(state, AgentState::Running) && !cancelled {
        Ok(())
    } else {
        Err(format!(
            "b: state = {state:?} and the root token cancelled = {cancelled}, want Running and \
             false"
        ))
    }
}

/// What `spawn_agent(name, agent, policy)` returned; `Err` when it does not return within
/// `guard`.
async fn spawn(
    c: &Coalition,
    name: &str,
    agent: TestAgent,
    policy: ExitPolicy,
    guard: Duration,
) -> Result<Result<AgentHandle, Error>, String> {
    let what = format!("spawn_agent({name:?})");
    guarded(&what, guard, c.spawn_agent(name, agent, policy)).await
}

/// The handle of a spawn the test expects to succeed; `what` names the spawn in the error.
fn spawned_ok(spawned: Result<AgentHandle, Error>, what: &str) -> Result<AgentHandle, String> {
    spawned.map_err(|e| format!("{what}: spawn_agent returned {e:?}, want Ok"))
}

/// What a `spawn_agent` call returned, with a handle shown as its name and its state.
fn shown(spawned: &Result<AgentHandle, Error>) -> String {
    match spawned {
        Ok(h) => format!("Ok(a handle of {:?} at {:?})", h.name(), h.state()),
        Err(e) => format!("Err({e:?})"),
    }
}

/// Polls `spawn` until `entered` fires. `Err` when `spawn` returns first, when the agent drops
/// its sender, or when `guard` passes.
async fn drive_until_entered<F>(
    mut spawn: Pin<&mut F>,
    entered: oneshot::Receiver<()>,
    guard: Duration,
) -> Result<(), String>
where
    F: Future<Output = Result<AgentHandle, Error>>,
{
    let driven = async {
        tokio::select! {
            biased;
            r = &mut spawn => Err(format!(
                "spawn_agent returned {} while its agent's setup was held",
                shown(&r)
            )),
            r = entered => r.map_err(|_| "the spawned agent dropped its entered sender".to_owned()),
        }
    };
    guarded("the entry of the spawned agent's setup", guard, driven).await?
}

/// Fails the test with every message of `failures`.
fn report(flavor: Flavor, failures: &[String]) {
    assert!(failures.is_empty(), "{flavor:?}: {failures:#?}");
}

async fn returns_a_handle_case() -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let agent = TestAgent::new(&probe, Then::Ok);
    let spawned = spawn(&base.c, "a", agent, ExitPolicy::Isolate, GUARD).await?;
    let a = spawned_ok(spawned, "a")?;
    let mut failures = Vec::new();
    if a.name() != "a" {
        failures.push(format!(
            "the returned handle names {:?}, want \"a\"",
            a.name()
        ));
    }
    if let Err(e) = wait_running(&a, GUARD).await {
        failures.push(e);
    }
    let found = base.c.agent("a");
    let found = found.as_ref().map(AgentHandle::name);
    if found != Some("a") {
        failures.push(format!(
            "agent(\"a\") names {found:?}, want a handle that names \"a\""
        ));
    }
    let names = base.c.agent_names();
    if names != ["a", "b"] {
        failures.push(format!("agent_names() = {names:?}, want [\"a\", \"b\"]"));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(spawn_agent_returns_a_handle_and_the_agent_runs, |flavor| {
    match returns_a_handle_case().await {
        Ok(failures) => report(flavor, &failures),
        Err(e) => panic!("{flavor:?}: {e}"),
    }
});

async fn no_run_before_ok_case() -> Result<(), String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let (run_tx, mut run_started) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Ok)
        .entered(entered_tx)
        .release(release_rx)
        .run_started(run_tx);
    let mut spawn = pin!(base.c.spawn_agent("a", agent, ExitPolicy::Isolate));
    drive_until_entered(spawn.as_mut(), entered, GUARD).await?;
    if release.send(()).is_err() {
        return Err("a's setup does not wait on its release".to_owned());
    }
    let first = async {
        tokio::select! {
            biased;
            _ = &mut run_started => None,
            r = &mut spawn => Some(r),
        }
    };
    let first = guarded("spawn_agent(\"a\") or the start of a's run", GUARD, first).await?;
    let Some(spawned) = first else {
        return Err(format!(
            "a's run started before spawn_agent returned; entered_run = {}",
            probe.entered_run()
        ));
    };
    spawned_ok(spawned, "a")?;
    shut_down(&base.c, GUARD).await?;
    Ok(())
}

mod no_run_starts_before_spawn_agent_returns_ok {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn current_thread() {
        let flavor = Flavor::CurrentThread;
        check_flavor(flavor).await;
        if let Err(e) = no_run_before_ok_case().await {
            panic!("{flavor:?}: {e}");
        }
    }

    #[tokio::test(flavor = "local")]
    async fn local() {
        let flavor = Flavor::Local;
        check_flavor(flavor).await;
        if let Err(e) = no_run_before_ok_case().await {
            panic!("{flavor:?}: {e}");
        }
    }
}

/// Every failed check of: a spawn under the name of the built agent `b`, and under the name of
/// the spawned agent `a`.
async fn live_name_case() -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let a_probe = Probe::new();
    let agent = TestAgent::new(&a_probe, Then::Ok);
    let spawned = spawn(&base.c, "a", agent, ExitPolicy::Isolate, GUARD).await?;
    let a = spawned_ok(spawned, "a")?;
    wait_running(&a, GUARD).await?;

    let mut failures = Vec::new();
    let cases = [
        ("b", &base.b, "a built agent"),
        ("a", &a, "a spawned agent"),
    ];
    for (name, live_agent, what) in cases {
        let probe = Probe::new();
        let rejected = TestAgent::new(&probe, Then::Ok);
        let spawned = spawn(&base.c, name, rejected, ExitPolicy::Isolate, GUARD).await?;
        let entered = probe.entered_setup();
        let live = probe.live();
        let state = live_agent.state();
        let duplicate =
            matches!(&spawned, Err(Error::DuplicateAgentName { agent }) if agent == name);
        if !duplicate || entered != 0 || live != 0 || !matches!(state, AgentState::Running) {
            failures.push(format!(
                "the name of {what}: spawn_agent({name:?}) = {}, the rejected agent has \
                 entered_setup = {entered} and live = {live}, and the live agent reads {state:?}; \
                 want Err(DuplicateAgentName {{ agent: {name:?} }}), 0, 0 and Running",
                shown(&spawned)
            ));
        }
    }
    shut_down(&base.c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(
    spawn_of_a_live_name_returns_duplicate_agent_name,
    |flavor| {
        match live_name_case().await {
            Ok(failures) => report(flavor, &failures),
            Err(e) => panic!("{flavor:?}: {e}"),
        }
    }
);

/// Every failed check of: a spawn of `a` whose setup returns `Err(X)`, then a second spawn of
/// `a` whose setup returns `Ok`.
async fn setup_error_case() -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let failing = TestAgent::new(&probe, Then::Err(TestError::X));
    let spawned = spawn(&base.c, "a", failing, ExitPolicy::Isolate, GUARD).await?;
    let found = base.c.agent("a");

    let mut failures = Vec::new();
    let typed = matches!(
        &spawned,
        Err(Error::Setup { agent, source })
            if agent == "a" && source.downcast_ref::<TestError>() == Some(&TestError::X)
    );
    if !typed {
        failures.push(format!(
            "spawn_agent(\"a\") = {}, want Err(Setup {{ agent: \"a\", source: X }})",
            shown(&spawned)
        ));
    }
    if let Some(h) = found {
        failures.push(format!(
            "agent(\"a\") = a handle at {:?} when spawn_agent returned, want None",
            h.state()
        ));
    }
    let agent = TestAgent::new(&probe, Then::Ok);
    let again = spawn(&base.c, "a", agent, ExitPolicy::Isolate, GUARD).await?;
    if let Err(e) = again {
        failures.push(format!(
            "the second spawn_agent(\"a\") returned {e:?}, want Ok"
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(
    spawn_setup_error_returns_typed_and_frees_the_name,
    |flavor| {
        match setup_error_case().await {
            Ok(failures) => report(flavor, &failures),
            Err(e) => panic!("{flavor:?}: {e}"),
        }
    }
);

/// Every failed check of: a spawn of `a` whose setup panics.
async fn setup_panic_case() -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let panicking = TestAgent::new(&probe, Then::Panic);
    let spawned = spawn(&base.c, "a", panicking, ExitPolicy::Isolate, GUARD).await?;
    let found = base.c.agent("a");

    let mut failures = Vec::new();
    if !matches!(&spawned, Err(Error::AgentDropped { agent }) if agent == "a") {
        failures.push(format!(
            "spawn_agent(\"a\") = {}, want Err(AgentDropped {{ agent: \"a\" }})",
            shown(&spawned)
        ));
    }
    if let Some(h) = found {
        failures.push(format!(
            "agent(\"a\") = a handle at {:?} when spawn_agent returned, want None",
            h.state()
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(spawn_setup_panic_returns_agent_dropped, |flavor| {
    match setup_panic_case().await {
        Ok(failures) => report(flavor, &failures),
        Err(e) => panic!("{flavor:?}: {e}"),
    }
});

/// The ready timeout of the test on a paused clock. It differs from the default `ready` and from
/// the default `stop_grace`.
const READY: Duration = Duration::from_secs(7);

/// Every failed check of: a spawn of `a` whose setup never returns, with a ready timeout of
/// `READY`.
async fn ready_timeout_case() -> Result<Vec<String>, String> {
    let timeouts = Timeouts {
        ready: READY,
        ..Timeouts::default()
    };
    let base = base(timeouts, PAUSED_GUARD).await?;
    let probe = Probe::new();
    let stalled = TestAgent::new(&probe, Then::Never);
    let start = Instant::now();
    let spawned = spawn(&base.c, "a", stalled, ExitPolicy::Isolate, PAUSED_GUARD).await?;
    let at = start.elapsed();
    let found = base.c.agent("a");
    let live = probe.live();

    let mut failures = Vec::new();
    let timed_out = matches!(
        &spawned,
        Err(Error::ReadyTimeout { agent, timeout }) if agent == "a" && *timeout == READY
    );
    if !timed_out || at != READY {
        failures.push(format!(
            "spawn_agent(\"a\") = {} at {at:?}, want Err(ReadyTimeout {{ agent: \"a\", timeout: \
             {READY:?} }}) at {READY:?}",
            shown(&spawned)
        ));
    }
    if live != 0 {
        failures.push(format!(
            "a's future is not dropped when spawn_agent returned: live = {live}, want 0"
        ));
    }
    if let Some(h) = found {
        failures.push(format!(
            "agent(\"a\") = a handle at {:?} when spawn_agent returned, want None",
            h.state()
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, PAUSED_GUARD).await?;
    Ok(failures)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn spawn_ready_timeout_fires_at_exactly_ready() {
    match ready_timeout_case().await {
        Ok(failures) => assert!(failures.is_empty(), "{failures:#?}"),
        Err(e) => panic!("{e}"),
    }
}

async fn after_shutdown_case() -> Result<(), String> {
    let base = base(Timeouts::default(), GUARD).await?;
    shut_down(&base.c, GUARD).await?;
    let probe = Probe::new();
    let agent = TestAgent::new(&probe, Then::Ok);
    let spawned = spawn(&base.c, "a", agent, ExitPolicy::Isolate, GUARD).await?;
    let entered = probe.entered_setup();
    let live = probe.live();
    if !matches!(spawned, Err(Error::ShuttingDown)) || entered != 0 || live != 0 {
        return Err(format!(
            "spawn_agent(\"a\") after shutdown = {}, with entered_setup = {entered} and live = \
             {live}; want Err(ShuttingDown), 0 and 0",
            shown(&spawned)
        ));
    }
    Ok(())
}

on_all_flavors!(spawn_after_shutdown_returns_shutting_down, |flavor| {
    if let Err(e) = after_shutdown_case().await {
        panic!("{flavor:?}: {e}");
    }
});

/// Every failed check of: the root is cancelled, `a` holds the drain open and reads `Stopping`,
/// and `spawn_agent` is called under the new name `b` and under `a`.
async fn during_a_drain_case() -> Result<Vec<String>, String> {
    let a_probe = Probe::new();
    let (finish, finish_rx) = oneshot::channel();
    let holds = TestAgent::new(&a_probe, Then::Ok).hold_after_cancel(finish_rx);
    let c = built(Coalition::builder().agent("a", holds), GUARD).await?;
    let a = handle_of(&c, "a")?;
    wait_running(&a, GUARD).await?;
    c.cancellation_token().cancel();
    let stopping = |s: &AgentState| matches!(s, AgentState::Stopping);
    wait_state(&a, "Stopping", stopping, GUARD).await?;

    let mut failures = Vec::new();
    let cases = [("b", "a new name"), ("a", "the draining agent's name")];
    for (name, what) in cases {
        let probe = Probe::new();
        let agent = TestAgent::new(&probe, Then::Ok);
        let spawned = spawn(&c, name, agent, ExitPolicy::Isolate, GUARD).await?;
        let entered = probe.entered_setup();
        let live = probe.live();
        if !matches!(spawned, Err(Error::ShuttingDown)) || entered != 0 || live != 0 {
            failures.push(format!(
                "{what}: spawn_agent({name:?}) = {}, with entered_setup = {entered} and live = \
                 {live}; want Err(ShuttingDown), 0 and 0",
                shown(&spawned)
            ));
        }
    }
    let state = a.state();
    if !matches!(state, AgentState::Stopping) {
        failures.push(format!(
            "a: state = {state:?} after the two spawns, want Stopping"
        ));
    }

    if finish.send(()).is_err() {
        return Err("a does not wait on its finish signal".to_owned());
    }
    let report = shut_down(&c, GUARD).await?;
    let exits = exits_of(&report);
    if exits != ["a: Cancelled"] {
        failures.push(format!("exits() = {exits:?}, want [\"a: Cancelled\"]"));
    }
    if let Some(exit) = report.get("b") {
        failures.push(format!("report.get(\"b\") = Some({exit:?}), want None"));
    }
    Ok(failures)
}

on_all_flavors!(spawn_during_a_drain_returns_shutting_down, |flavor| {
    match during_a_drain_case().await {
        Ok(failures) => report(flavor, &failures),
        Err(e) => panic!("{flavor:?}: {e}"),
    }
});

/// How the first agent `a` of `name_is_free_case` ends.
#[derive(Clone, Copy, Debug)]
enum FirstEnd {
    /// `stop_agent("a")` stops it.
    Stopped,
    /// Its run returns `Ok` on its release.
    Completed,
}

/// Spawns `a`, ends it as `end` names, spawns `a` again, then stops the second `a`.
async fn name_is_free_case(end: FirstEnd) -> Result<(), String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let old_probe = Probe::new();
    let (release, release_rx) = oneshot::channel();
    let first = TestAgent::new(&old_probe, Then::Ok).run_then(release_rx, RunThen::Ok);
    let spawned = spawn(&base.c, "a", first, ExitPolicy::Isolate, GUARD).await?;
    let old = spawned_ok(spawned, "the first spawn of a")?;
    wait_running(&old, GUARD).await?;
    match end {
        FirstEnd::Stopped => {
            let stopped = guarded("stop_agent(\"a\")", GUARD, base.c.stop_agent("a")).await?;
            if !matches!(stopped, Ok(Exit::Cancelled)) {
                return Err(format!(
                    "stop_agent(\"a\") of the first agent = {stopped:?}, want Ok(Cancelled)"
                ));
            }
        }
        FirstEnd::Completed => {
            if release.send(()).is_err() {
                return Err("the first a's run does not wait on its release".to_owned());
            }
            let exit = wait_exit(&old, GUARD).await?;
            if !matches!(exit, Some(Exit::Completed)) {
                return Err(format!(
                    "the first a: exited() = {exit:?}, want Some(Completed)"
                ));
            }
        }
    }

    let new_probe = Probe::new();
    let second = TestAgent::new(&new_probe, Then::Ok);
    let spawned = spawn(&base.c, "a", second, ExitPolicy::Isolate, GUARD).await?;
    let new = spawned_ok(spawned, "the second spawn of a")?;

    let mut failures = Vec::new();
    let old_state = old.state();
    let old_exit_kept = matches!(
        (end, &old_state),
        (FirstEnd::Stopped, AgentState::Exited(Exit::Cancelled))
            | (FirstEnd::Completed, AgentState::Exited(Exit::Completed))
    );
    if !old_exit_kept {
        failures.push(format!(
            "the first handle reads {old_state:?} after the second spawn, want the first \
             agent's exit"
        ));
    }
    let found = handle_of(&base.c, "a")?;
    if let Err(e) = wait_running(&found, GUARD).await {
        failures.push(format!("agent(\"a\") does not read the second agent: {e}"));
    }
    let stopped = guarded("stop_agent(\"a\")", GUARD, base.c.stop_agent("a")).await?;
    let new_state = new.state();
    let new_live = new_probe.live();
    let new_stopped = matches!(stopped, Ok(Exit::Cancelled))
        && matches!(new_state, AgentState::Exited(Exit::Cancelled))
        && new_live == 0;
    if !new_stopped {
        failures.push(format!(
            "stop_agent(\"a\") = {stopped:?}, the second handle reads {new_state:?} and the \
             second agent has live = {new_live}; want Ok(Cancelled), Exited(Cancelled) and 0"
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, GUARD).await?;
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!("{failures:#?}"))
    }
}

on_all_flavors!(name_is_free_after_a_join, |flavor| {
    let mut failures = Vec::new();
    for end in [FirstEnd::Stopped, FirstEnd::Completed] {
        if let Err(e) = name_is_free_case(end).await {
            failures.push(format!("{end:?}: {e}"));
        }
    }
    report(flavor, &failures);
});

async fn state_rises_case() -> Result<(), String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Ok)
        .entered(entered_tx)
        .release(release_rx);
    let mut spawn = pin!(base.c.spawn_agent("a", agent, ExitPolicy::Isolate));
    drive_until_entered(spawn.as_mut(), entered, GUARD).await?;

    let a = handle_of(&base.c, "a")?;
    let state = a.state();
    if !matches!(state, AgentState::Starting) {
        return Err(format!(
            "a: state = {state:?} once its setup was entered, want Starting"
        ));
    }

    if release.send(()).is_err() {
        return Err("a's setup does not wait on its release".to_owned());
    }
    // The spawn future is not polled here: only it opens a's start gate.
    let left_starting = |s: &AgentState| !matches!(s, AgentState::Starting);
    let state = wait_state(&a, "a state after Starting", left_starting, GUARD).await?;
    if !matches!(state, AgentState::Ready) {
        return Err(format!(
            "a: state = {state:?} after the release with the spawn future not polled, want Ready"
        ));
    }

    let spawned = guarded("spawn_agent(\"a\")", GUARD, spawn).await?;
    spawned_ok(spawned, "a")?;
    wait_running(&a, GUARD).await?;
    shut_down(&base.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(spawned_agent_state_rises_from_starting, |flavor| {
    if let Err(e) = state_rises_case().await {
        panic!("{flavor:?}: {e}");
    }
});

/// What a task that calls `spawn_agent("a")` returns.
type SpawnTask = JoinHandle<Result<AgentHandle, Error>>;

/// Spawns a task that calls `spawn_agent("a")` with an agent whose setup waits on the returned
/// release.
fn spawn_a_on_a_task(c: &Arc<Coalition>, probe: &Probe) -> (oneshot::Sender<()>, SpawnTask) {
    let (release, release_rx) = oneshot::channel();
    let agent = TestAgent::new(probe, Then::Ok).release(release_rx);
    let c = Arc::clone(c);
    let task = tokio::spawn(async move { c.spawn_agent("a", agent, ExitPolicy::Isolate).await });
    (release, task)
}

/// Every failed check of: two tasks call `spawn_agent("a")`, and the setup of each agent waits
/// on a release that is sent once one of the two calls has returned.
async fn concurrent_spawns_case() -> Result<Vec<String>, String> {
    let Base { c, b } = base(Timeouts::default(), GUARD).await?;
    let c = Arc::new(c);
    let probe = Probe::new();
    let (first_release, mut first) = spawn_a_on_a_task(&c, &probe);
    let (second_release, mut second) = spawn_a_on_a_task(&c, &probe);

    let mut entered = probe.entered_setup.subscribe();
    let early = async {
        tokio::select! {
            biased;
            r = &mut first => Ok((r, false)),
            r = &mut second => Ok((r, true)),
            r = entered.wait_for(|n| *n > 1) => Err(format!(
                "entered_setup = {:?} with neither setup released, want 1",
                r.map(|n| *n)
            )),
        }
    };
    let (rejected, second_returned) =
        guarded("the first of the two spawns to return", GUARD, early).await??;
    let pending = if second_returned { first } else { second };

    let mut failures = Vec::new();
    let duplicate =
        matches!(&rejected, Ok(Err(Error::DuplicateAgentName { agent })) if agent == "a");
    if !duplicate {
        failures.push(format!(
            "the spawn that returned with both setups held = {:?}, want \
             Err(DuplicateAgentName {{ agent: \"a\" }})",
            rejected.as_ref().map(shown)
        ));
    }
    wait_count(&probe.entered_setup, "entered_setup", 1, GUARD).await;
    for release in [first_release, second_release] {
        // The rejected agent was dropped with its release receiver, so one send fails.
        let _ = release.send(());
    }
    let started = guarded("the other spawn", GUARD, pending).await?;
    match &started {
        Ok(Ok(a)) if a.name() == "a" => {
            if let Err(e) = wait_running(a, GUARD).await {
                failures.push(e);
            }
        }
        other => failures.push(format!(
            "the other spawn = {:?}, want Ok with a handle that names \"a\"",
            other.as_ref().map(shown)
        )),
    }
    let entered = probe.entered_setup();
    let live = probe.live();
    if entered != 1 || live != 1 {
        failures.push(format!(
            "entered_setup = {entered} and live = {live} after both spawns returned, want 1 and 1"
        ));
    }
    let state = b.state();
    if !matches!(state, AgentState::Running) {
        failures.push(format!("b: state = {state:?}, want Running"));
    }
    shut_down(&c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(concurrent_spawns_of_one_name_start_one_agent, |flavor| {
    match concurrent_spawns_case().await {
        Ok(failures) => report(flavor, &failures),
        Err(e) => panic!("{flavor:?}: {e}"),
    }
});

/// Every failed check of: `stop_agent("a")` is called once the setup of the spawned agent `a`
/// was entered, with the `spawn_agent` future pending.
async fn stop_during_a_spawn_case() -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Never).entered(entered_tx);
    let mut spawn = pin!(base.c.spawn_agent("a", agent, ExitPolicy::Isolate));
    drive_until_entered(spawn.as_mut(), entered, GUARD).await?;

    let both = async { tokio::join!(&mut spawn, base.c.stop_agent("a")) };
    let (spawned, stopped) = guarded("the spawn and the stop of a", GUARD, both).await?;

    let mut failures = Vec::new();
    if !matches!(&spawned, Err(Error::Cancelled { agent: Some(agent) }) if agent == "a") {
        failures.push(format!(
            "spawn_agent(\"a\") = {}, want Err(Cancelled {{ agent: Some(\"a\") }})",
            shown(&spawned)
        ));
    }
    if !matches!(stopped, Ok(Exit::Cancelled)) {
        failures.push(format!(
            "stop_agent(\"a\") = {stopped:?}, want Ok(Cancelled)"
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(stop_during_a_spawn_returns_cancelled, |flavor| {
    match stop_during_a_spawn_case().await {
        Ok(failures) => report(flavor, &failures),
        Err(e) => panic!("{flavor:?}: {e}"),
    }
});

/// Every failed check of: `shutdown` is called once the setup of the spawned agent `a` was
/// entered, with the `spawn_agent` future pending.
async fn cancelled_by_shutdown_case() -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Never).entered(entered_tx);
    let mut spawn = pin!(base.c.spawn_agent("a", agent, ExitPolicy::Isolate));
    drive_until_entered(spawn.as_mut(), entered, GUARD).await?;

    let both = async { tokio::join!(&mut spawn, base.c.shutdown()) };
    let (spawned, report) = guarded("the spawn and the shutdown of a", GUARD, both).await?;
    let report = report.map_err(|e| format!("shutdown returned {e:?}"))?;

    let mut failures = Vec::new();
    if !matches!(&spawned, Err(Error::Cancelled { agent: Some(agent) }) if agent == "a") {
        failures.push(format!(
            "spawn_agent(\"a\") = {}, want Err(Cancelled {{ agent: Some(\"a\") }})",
            shown(&spawned)
        ));
    }
    let reported = report.get("a");
    if !matches!(reported, Some(Exit::Cancelled)) {
        failures.push(format!(
            "report.get(\"a\") = {reported:?} in the report {:?}, want Some(Cancelled)",
            exits_of(&report)
        ));
    }
    let entered_run = probe.entered_run();
    if entered_run != 0 {
        failures.push(format!("a: entered_run = {entered_run}, want 0"));
    }
    Ok(failures)
}

on_all_flavors!(
    spawn_cancelled_by_shutdown_returns_cancelled_and_is_in_the_report,
    |flavor| {
        match cancelled_by_shutdown_case().await {
            Ok(failures) => report(flavor, &failures),
            Err(e) => panic!("{flavor:?}: {e}"),
        }
    }
);

/// Where a `spawn_agent` future is dropped.
#[derive(Clone, Copy, Debug)]
enum DropPoint {
    /// The agent's setup was entered and has not returned.
    DuringSetup,
    /// The agent reads `Ready` and the future was not polled since.
    AfterReady,
}

/// Every failed check of: a `spawn_agent("a")` future is dropped at `point`, and `spawn_agent`
/// is then called again under the name `a`.
async fn dropped_spawn_case(point: DropPoint, guard: Duration) -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), guard).await?;
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Ok)
        .entered(entered_tx)
        .release(release_rx);
    let mut dropped = Box::pin(base.c.spawn_agent("a", agent, ExitPolicy::Isolate));
    drive_until_entered(dropped.as_mut(), entered, guard).await?;
    let a = handle_of(&base.c, "a")?;
    match point {
        DropPoint::DuringSetup => {}
        DropPoint::AfterReady => {
            if release.send(()).is_err() {
                return Err("a's setup does not wait on its release".to_owned());
            }
            // The spawn future is not polled here: only it opens a's start gate.
            let ready = |s: &AgentState| matches!(s, AgentState::Ready);
            wait_state(&a, "Ready", ready, guard).await?;
        }
    }
    drop(dropped);

    let exit = wait_exit(&a, guard).await?;
    let mut failures = Vec::new();
    if !matches!(exit, Some(Exit::Cancelled)) {
        failures.push(format!(
            "a: exited() = {exit:?} after its spawn future was dropped, want Some(Cancelled)"
        ));
    }
    let entered_run = probe.entered_run();
    if entered_run != 0 {
        failures.push(format!("a: entered_run = {entered_run}, want 0"));
    }
    if let Some(h) = base.c.agent("a") {
        failures.push(format!(
            "agent(\"a\") = a handle at {:?} once a had exited, want None",
            h.state()
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    let again_probe = Probe::new();
    let again = TestAgent::new(&again_probe, Then::Ok);
    let spawned = spawn(&base.c, "a", again, ExitPolicy::Isolate, guard).await?;
    if let Err(e) = spawned {
        failures.push(format!(
            "the second spawn_agent(\"a\") returned {e:?}, want Ok"
        ));
    }
    shut_down(&base.c, guard).await?;
    Ok(failures)
}

/// Every failed check of: a `spawn_agent("a")` future is dropped with no poll.
async fn unpolled_spawn_case(guard: Duration) -> Result<Vec<String>, String> {
    let base = base(Timeouts::default(), guard).await?;
    let probe = Probe::new();
    let agent = TestAgent::new(&probe, Then::Ok);
    drop(base.c.spawn_agent("a", agent, ExitPolicy::Isolate));
    let entered = probe.entered_setup();
    let live = probe.live();
    let names = base.c.agent_names();

    let mut failures = Vec::new();
    if entered != 0 || live != 0 || names != ["b"] {
        failures.push(format!(
            "entered_setup = {entered}, live = {live} and agent_names() = {names:?}; want 0, 0 \
             and [\"b\"]"
        ));
    }
    if let Err(e) = b_runs_and_root_is_live(&base) {
        failures.push(e);
    }
    shut_down(&base.c, guard).await?;
    Ok(failures)
}

/// Every failed check of the two drop points and of the future that is never polled.
async fn dropped_spawn_failures(guard: Duration) -> Vec<String> {
    let mut failures = Vec::new();
    for point in [DropPoint::DuringSetup, DropPoint::AfterReady] {
        match dropped_spawn_case(point, guard).await {
            Ok(found) => failures.extend(found.into_iter().map(|f| format!("{point:?}: {f}"))),
            Err(e) => failures.push(format!("{point:?}: {e}")),
        }
    }
    match unpolled_spawn_case(guard).await {
        Ok(found) => failures.extend(found.into_iter().map(|f| format!("never polled: {f}"))),
        Err(e) => failures.push(format!("never polled: {e}")),
    }
    failures
}

mod dropped_spawn_future_leaves_no_agent {
    use super::*;

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn paused() {
        let failures = dropped_spawn_failures(PAUSED_GUARD).await;
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_thread() {
        let flavor = Flavor::MultiThread;
        check_flavor(flavor).await;
        let failures = dropped_spawn_failures(GUARD).await;
        report(flavor, &failures);
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn naive_spawn_leaves_the_agent_parked_when_dropped() {
    let probe = Probe::new();
    let root = CancellationToken::new();
    let tracker = TaskTracker::new();
    let (reported_tx, reported) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Ok);
    {
        let mut start = Box::pin(naive_spawn(&root, &tracker, agent, reported_tx));
        let done = poll_once(start.as_mut()).await;
        assert!(!done, "the naive start completed in its first poll");
        // The start is not polled again: its next poll would open the start gate.
        let reported = tokio::time::timeout(PAUSED_GUARD, reported).await;
        assert!(
            matches!(reported, Ok(Ok(()))),
            "the naive start's task sent no setup result within {PAUSED_GUARD:?}: {reported:?}"
        );
    }
    if let Err(e) = idle_long().await {
        panic!("{e}");
    }
    let live = probe.live();
    let tasks = tracker.len();
    assert!(
        live == 1 && tasks == 1,
        "{LONG_IDLE:?} after the naive start was dropped: live = {live} and {tasks} tracked \
         tasks, want 1 and 1"
    );

    root.cancel();
    tracker.close();
    let drained = tokio::time::timeout(PAUSED_GUARD, tracker.wait()).await;
    let live = probe.live();
    assert!(
        drained.is_ok() && live == 0,
        "after the root cancel: the tracker drained = {} and live = {live}, want true and 0",
        drained.is_ok()
    );
}

/// Spawns the `FailFast` agent `a`, whose setup follows `then` on its release, takes a handle to
/// `a` during the spawn, and returns the error of the spawn once `a`'s state channel has closed
/// with `b` running and the root live.
async fn fail_fast_spawn_case(then: Then) -> Result<Error, String> {
    let base = base(Timeouts::default(), GUARD).await?;
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let agent = TestAgent::new(&probe, then)
        .entered(entered_tx)
        .release(release_rx);
    let mut spawn = pin!(base.c.spawn_agent("a", agent, ExitPolicy::FailFast));
    drive_until_entered(spawn.as_mut(), entered, GUARD).await?;
    let a = handle_of(&base.c, "a")?;
    if release.send(()).is_err() {
        return Err("a's setup does not wait on its release".to_owned());
    }
    let spawned = guarded("spawn_agent(\"a\")", GUARD, spawn).await?;
    // a's state channel closes once the handling of a's exit has finished.
    wait_joined(&a, GUARD).await?;
    b_runs_and_root_is_live(&base)
        .map_err(|e| format!("spawn_agent(\"a\") = {}; {e}", shown(&spawned)))?;
    shut_down(&base.c, GUARD).await?;
    match spawned {
        Ok(h) => Err(format!(
            "spawn_agent(\"a\") returned a handle of {:?} at {:?}",
            h.name(),
            h.state()
        )),
        Err(e) => Ok(e),
    }
}

on_all_flavors!(
    fail_fast_spawn_failure_leaves_the_coalition_running,
    |flavor| {
        let mut failures = Vec::new();
        match fail_fast_spawn_case(Then::Err(TestError::X)).await {
            Ok(Error::Setup { agent, source })
                if agent == "a" && source.downcast_ref::<TestError>() == Some(&TestError::X) => {}
            other => failures.push(format!(
                "setup returns Err(X): got {other:?}, want Setup {{ agent: \"a\", source: X }}"
            )),
        }
        match fail_fast_spawn_case(Then::Panic).await {
            Ok(Error::AgentDropped { agent }) if agent == "a" => {}
            other => failures.push(format!(
                "setup panics: got {other:?}, want AgentDropped {{ agent: \"a\" }}"
            )),
        }
        report(flavor, &failures);
    }
);
