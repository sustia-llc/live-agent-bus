//! `stop_agent`: the exit it returns, the grace deadline, unknown names, a dropped stop future,
//! a shutdown during a stop, the state edges of a stop, and an agent that cancels its own token.

#[macro_use]
mod common;

use std::convert::Infallible;
use std::time::Duration;

use common::{
    Flavor, GUARD, LONG_IDLE, PAUSED_GUARD, Probe, RunThen, TestAgent, Then, built, check_flavor,
    guarded, handle_of, idle_long, poll_once, shut_down, wait_exit, wait_running, wait_state,
};
use live_agent_bus::{
    Agent, AgentHandle, AgentState, Coalition, Context, Error, Exit, ExitPolicy, Timeouts,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// The stop grace of the tests on a paused clock.
const GRACE: Duration = Duration::from_secs(10);

/// A built coalition of `a` and `b`, both of which read `Running`.
struct Pair {
    c: Coalition,
    a: AgentHandle,
    b: AgentHandle,
}

/// Builds `b`, which runs until cancelled under `ExitPolicy::Isolate`, then `a` under `policy`,
/// with `stop_grace` as the stop grace. Returns once both agents read `Running`.
async fn pair(
    a: TestAgent,
    policy: ExitPolicy,
    stop_grace: Duration,
    guard: Duration,
) -> Result<Pair, String> {
    let b_probe = Probe::new();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            stop_grace,
            ..Timeouts::default()
        })
        .agent("b", TestAgent::new(&b_probe, Then::Ok))
        .agent_with_policy("a", a, policy);
    let c = built(builder, guard).await?;
    let a = handle_of(&c, "a")?;
    let b = handle_of(&c, "b")?;
    wait_running(&a, guard).await?;
    wait_running(&b, guard).await?;
    Ok(Pair { c, a, b })
}

/// The result of `stop_agent(name)` and the time it took, read on the tokio clock.
async fn timed_stop(
    c: &Coalition,
    name: &str,
    guard: Duration,
) -> Result<(Result<Exit, Error>, Duration), String> {
    let start = Instant::now();
    let stopped = guarded(&format!("stop_agent({name:?})"), guard, c.stop_agent(name)).await?;
    Ok((stopped, start.elapsed()))
}

/// Checks that `b` reads `Running`.
fn b_is_running(p: &Pair) -> Result<(), String> {
    let state = p.b.state();
    if matches!(state, AgentState::Running) {
        Ok(())
    } else {
        Err(format!("b: state = {state:?}, want Running"))
    }
}

/// Checks that the coalition's root token is not cancelled.
fn root_is_live(p: &Pair) -> Result<(), String> {
    if p.c.cancellation_token().is_cancelled() {
        Err("the root token is cancelled".to_owned())
    } else {
        Ok(())
    }
}

/// Checks that `stop_agent(name)` returns `UnknownAgent` naming `name`.
async fn stop_is_unknown(c: &Coalition, name: &str, guard: Duration) -> Result<(), String> {
    let (stopped, _) = timed_stop(c, name, guard).await?;
    if matches!(&stopped, Err(Error::UnknownAgent { agent }) if agent == name) {
        Ok(())
    } else {
        Err(format!(
            "stop_agent({name:?}) = {stopped:?}, want Err(UnknownAgent {{ agent: {name:?} }})"
        ))
    }
}

/// Fails the test with every message of `failures`.
fn report(failures: &[String]) {
    assert!(failures.is_empty(), "{failures:#?}");
}

async fn cooperative_stop_at_once_case() -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok);
    let p = pair(a, ExitPolicy::Isolate, GRACE, PAUSED_GUARD).await?;
    let (stopped, at) = timed_stop(&p.c, "a", PAUSED_GUARD).await?;
    if !matches!(stopped, Ok(Exit::Cancelled)) || at != Duration::ZERO {
        return Err(format!(
            "stop_agent(\"a\") = {stopped:?} at {at:?}, want Ok(Cancelled) at 0 ns"
        ));
    }
    b_is_running(&p)?;
    shut_down(&p.c, PAUSED_GUARD).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn stop_of_a_cooperative_agent_returns_cancelled_at_once() {
    if let Err(e) = cooperative_stop_at_once_case().await {
        panic!("{e}");
    }
}

async fn cooperative_stop_case() -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok);
    let p = pair(
        a,
        ExitPolicy::Isolate,
        Timeouts::default().stop_grace,
        GUARD,
    )
    .await?;
    let (stopped, _) = timed_stop(&p.c, "a", GUARD).await?;
    let found = p.c.agent("a");
    let names = p.c.agent_names();
    if !matches!(stopped, Ok(Exit::Cancelled)) {
        return Err(format!(
            "stop_agent(\"a\") = {stopped:?}, want Ok(Cancelled)"
        ));
    }
    if let Some(h) = found {
        return Err(format!(
            "agent(\"a\") = Some({h:?}) after the stop's reply, want None"
        ));
    }
    if names != ["b"] {
        return Err(format!(
            "agent_names() = {names:?} after the stop's reply, want [\"b\"]"
        ));
    }
    shut_down(&p.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(stop_of_a_cooperative_agent_returns_cancelled, |flavor| {
    if let Err(e) = cooperative_stop_case().await {
        panic!("{flavor:?}: {e}");
    }
});

async fn abort_at_grace_case(policy: ExitPolicy) -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok).ignore_token();
    let p = pair(a, policy, GRACE, PAUSED_GUARD).await?;
    let (stopped, at) = timed_stop(&p.c, "a", PAUSED_GUARD).await?;
    if !matches!(stopped, Ok(Exit::Aborted)) || at != GRACE {
        return Err(format!(
            "stop_agent(\"a\") = {stopped:?} at {at:?}, want Ok(Aborted) at {GRACE:?}"
        ));
    }
    let live = probe.live();
    if live != 0 {
        return Err(format!(
            "a's future is not dropped after the stop's reply: live = {live}, want 0"
        ));
    }
    b_is_running(&p)?;
    root_is_live(&p)?;
    shut_down(&p.c, PAUSED_GUARD).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn stop_aborts_an_agent_that_ignores_its_token_at_exactly_stop_grace() {
    let mut failures = Vec::new();
    for policy in [ExitPolicy::Isolate, ExitPolicy::FailFast] {
        if let Err(e) = abort_at_grace_case(policy).await {
            failures.push(format!("{policy:?}: {e}"));
        }
    }
    report(&failures);
}

async fn stop_after_idle_case() -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok).ignore_token();
    let p = pair(a, ExitPolicy::Isolate, GRACE, PAUSED_GUARD).await?;
    idle_long().await?;
    let (stopped, at) = timed_stop(&p.c, "a", PAUSED_GUARD).await?;
    if !matches!(stopped, Ok(Exit::Aborted)) || at != GRACE {
        return Err(format!(
            "stop_agent(\"a\") after {LONG_IDLE:?} = {stopped:?} at {at:?}, want Ok(Aborted) at {GRACE:?}"
        ));
    }
    b_is_running(&p)?;
    root_is_live(&p)?;
    shut_down(&p.c, PAUSED_GUARD).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn stop_after_a_long_idle_time_aborts_at_exactly_stop_grace() {
    if let Err(e) = stop_after_idle_case().await {
        panic!("{e}");
    }
}

async fn second_stop_case() -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok).ignore_token();
    let p = pair(a, ExitPolicy::Isolate, GRACE, PAUSED_GUARD).await?;
    let start = Instant::now();
    let first = async {
        let stopped = p.c.stop_agent("a").await;
        (stopped, start.elapsed())
    };
    let second = async {
        let stopping = |s: &AgentState| matches!(s, AgentState::Stopping);
        wait_state(&p.a, "Stopping", stopping, PAUSED_GUARD).await?;
        tokio::time::advance(GRACE / 2).await;
        let sent_at = start.elapsed();
        let stopped = p.c.stop_agent("a").await;
        Ok::<_, String>((stopped, sent_at, start.elapsed()))
    };
    let both = async { tokio::join!(first, second) };
    let ((first, first_at), second) = guarded("the two stops", PAUSED_GUARD, both).await?;
    let (second, sent_at, second_at) = second?;
    let mut failures = Vec::new();
    if sent_at != GRACE / 2 {
        failures.push(format!(
            "the second stop was sent at {sent_at:?}, want {:?}",
            GRACE / 2
        ));
    }
    if !matches!(first, Ok(Exit::Aborted)) || first_at != GRACE {
        failures.push(format!(
            "first stop = {first:?} at {first_at:?}, want Ok(Aborted) at {GRACE:?}"
        ));
    }
    if !matches!(second, Ok(Exit::Aborted)) || second_at != GRACE {
        failures.push(format!(
            "second stop = {second:?} at {second_at:?}, want Ok(Aborted) at {GRACE:?}"
        ));
    }
    shut_down(&p.c, PAUSED_GUARD).await?;
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!("{failures:#?}"))
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn second_stop_arms_no_second_deadline() {
    if let Err(e) = second_stop_case().await {
        panic!("{e}");
    }
}

/// Half a millisecond.
const HALF_MS: Duration = Duration::from_micros(500);

/// Advances the paused clock by `HALF_MS`; `Err` when the clock then reads another advance.
async fn advance_half_ms() -> Result<(), String> {
    let start = Instant::now();
    tokio::time::advance(HALF_MS).await;
    let moved = start.elapsed();
    if moved == HALF_MS {
        Ok(())
    } else {
        Err(format!("the clock advanced {moved:?}, want {HALF_MS:?}"))
    }
}

/// The result of `stop_agent("a")` and the time it took, in a coalition of `a` and `b` whose
/// stop grace is zero.
async fn zero_grace_stop(a: TestAgent) -> Result<(Result<Exit, Error>, Duration), String> {
    let p = pair(a, ExitPolicy::Isolate, Duration::ZERO, PAUSED_GUARD).await?;
    let stop = timed_stop(&p.c, "a", PAUSED_GUARD).await?;
    shut_down(&p.c, PAUSED_GUARD).await?;
    Ok(stop)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn zero_stop_grace_aborts_without_waiting() {
    if let Err(e) = advance_half_ms().await {
        panic!("{e}");
    }
    let mut failures = Vec::new();

    let probe = Probe::new();
    let (finish, finish_rx) = oneshot::channel();
    let holds = TestAgent::new(&probe, Then::Ok).hold_after_cancel(finish_rx);
    match zero_grace_stop(holds).await {
        Ok((Ok(Exit::Aborted), at)) if at == Duration::ZERO => {}
        other => failures.push(format!(
            "holds after the cancel: {other:?}, want Ok(Aborted) at 0 ns"
        )),
    }
    // The sender lived through the stop, so the abort is what ended the hold.
    drop(finish);

    let probe = Probe::new();
    let cooperative = TestAgent::new(&probe, Then::Ok);
    match zero_grace_stop(cooperative).await {
        Ok((Ok(Exit::Cancelled), at)) if at == Duration::ZERO => {}
        other => failures.push(format!(
            "cooperative: {other:?}, want Ok(Cancelled) at 0 ns"
        )),
    }
    report(&failures);
}

/// Every failed check of: a name never added and the name of a joined agent each give
/// `UnknownAgent`.
async fn unknown_name_case() -> Result<Vec<String>, String> {
    let probe = Probe::new();
    let (release, release_rx) = oneshot::channel();
    let a = TestAgent::new(&probe, Then::Ok).run_then(release_rx, RunThen::Ok);
    let p = pair(
        a,
        ExitPolicy::Isolate,
        Timeouts::default().stop_grace,
        GUARD,
    )
    .await?;
    let mut failures = Vec::new();
    if let Err(e) = stop_is_unknown(&p.c, "nobody", GUARD).await {
        failures.push(format!("a name never added: {e}"));
    }
    if release.send(()).is_err() {
        return Err("a's run does not wait on its release".to_owned());
    }
    let exit = wait_exit(&p.a, GUARD).await?;
    if !matches!(exit, Some(Exit::Completed)) {
        return Err(format!("a: exited() = {exit:?}, want Some(Completed)"));
    }
    if let Err(e) = stop_is_unknown(&p.c, "a", GUARD).await {
        failures.push(format!("the name of a joined agent: {e}"));
    }
    shut_down(&p.c, GUARD).await?;
    Ok(failures)
}

on_all_flavors!(stop_of_an_unknown_name_returns_unknown_agent, |flavor| {
    match unknown_name_case().await {
        Ok(failures) => assert!(failures.is_empty(), "{flavor:?}: {failures:#?}"),
        Err(e) => panic!("{flavor:?}: {e}"),
    }
});

async fn stop_after_shutdown_case() -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok);
    let p = pair(
        a,
        ExitPolicy::Isolate,
        Timeouts::default().stop_grace,
        GUARD,
    )
    .await?;
    shut_down(&p.c, GUARD).await?;
    let (stopped, _) = timed_stop(&p.c, "a", GUARD).await?;
    if !matches!(stopped, Err(Error::ShuttingDown)) {
        return Err(format!(
            "stop_agent(\"a\") after shutdown = {stopped:?}, want Err(ShuttingDown)"
        ));
    }
    Ok(())
}

on_all_flavors!(stop_after_shutdown_returns_shutting_down, |flavor| {
    if let Err(e) = stop_after_shutdown_case().await {
        panic!("{flavor:?}: {e}");
    }
});

/// The root is cancelled, `a` holds the drain open and reads `Stopping`, and `stop_agent` is
/// called with a name never added.
async fn unknown_name_during_a_drain_case() -> Result<(), String> {
    let probe = Probe::new();
    let (finish, finish_rx) = oneshot::channel();
    let holds = TestAgent::new(&probe, Then::Ok).hold_after_cancel(finish_rx);
    let c = built(Coalition::builder().agent("a", holds), GUARD).await?;
    let a = handle_of(&c, "a")?;
    wait_running(&a, GUARD).await?;
    c.cancellation_token().cancel();
    let stopping = |s: &AgentState| matches!(s, AgentState::Stopping);
    wait_state(&a, "Stopping", stopping, GUARD).await?;

    let unknown = stop_is_unknown(&c, "nobody", GUARD).await;
    let state = a.state();
    if finish.send(()).is_err() {
        return Err("a does not wait on its finish signal".to_owned());
    }
    shut_down(&c, GUARD).await?;
    unknown?;
    if !matches!(state, AgentState::Stopping) {
        return Err(format!(
            "a: state = {state:?} when stop_agent(\"nobody\") returned, want Stopping"
        ));
    }
    Ok(())
}

on_all_flavors!(
    stop_of_an_unknown_name_during_a_drain_returns_unknown_agent,
    |flavor| {
        if let Err(e) = unknown_name_during_a_drain_case().await {
            panic!("{flavor:?}: {e}");
        }
    }
);

/// Polls a `stop_agent("a")` future once, drops it, and returns `a`'s exit with the time from
/// that poll to the exit.
async fn dropped_stop_case(
    ignore_token: bool,
    stop_grace: Duration,
    guard: Duration,
) -> Result<(Option<Exit>, Duration), String> {
    let probe = Probe::new();
    let mut a = TestAgent::new(&probe, Then::Ok);
    if ignore_token {
        a = a.ignore_token();
    }
    let p = pair(a, ExitPolicy::Isolate, stop_grace, guard).await?;
    let start = Instant::now();
    let mut stop = Box::pin(p.c.stop_agent("a"));
    poll_once(stop.as_mut()).await;
    drop(stop);
    let exit = wait_exit(&p.a, guard).await?;
    let at = start.elapsed();
    shut_down(&p.c, guard).await?;
    Ok((exit, at))
}

/// Drops a `stop_agent("a")` future that was never polled, stops `b`, and checks that `a` still
/// runs.
async fn unpolled_stop_case(guard: Duration) -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok);
    let p = pair(
        a,
        ExitPolicy::Isolate,
        Timeouts::default().stop_grace,
        guard,
    )
    .await?;
    drop(p.c.stop_agent("a"));
    // A barrier: this stop returns after `b`'s token was cancelled and `b`'s task was joined.
    let (stopped, _) = timed_stop(&p.c, "b", guard).await?;
    if !matches!(stopped, Ok(Exit::Cancelled)) {
        return Err(format!(
            "stop_agent(\"b\") = {stopped:?}, want Ok(Cancelled)"
        ));
    }
    let state = p.a.state();
    if !matches!(state, AgentState::Running) {
        return Err(format!(
            "a: state = {state:?} after an unpolled stop future dropped, want Running"
        ));
    }
    shut_down(&p.c, guard).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn dropped_stop_future_still_stops_the_agent_paused() {
    let mut failures = Vec::new();
    match dropped_stop_case(false, GRACE, PAUSED_GUARD).await {
        Ok((Some(Exit::Cancelled), at)) if at == Duration::ZERO => {}
        other => failures.push(format!(
            "cooperative: {other:?}, want Some(Cancelled) at 0 ns"
        )),
    }
    match dropped_stop_case(true, GRACE, PAUSED_GUARD).await {
        Ok((Some(Exit::Aborted), at)) if at == GRACE => {}
        other => failures.push(format!(
            "ignores its token: {other:?}, want Some(Aborted) at {GRACE:?}"
        )),
    }
    if let Err(e) = unpolled_stop_case(PAUSED_GUARD).await {
        failures.push(format!("never polled: {e}"));
    }
    report(&failures);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_stop_future_still_stops_the_agent_multi_thread() {
    check_flavor(Flavor::MultiThread).await;
    let mut failures = Vec::new();
    match dropped_stop_case(false, Timeouts::default().stop_grace, GUARD).await {
        Ok((Some(Exit::Cancelled), _)) => {}
        other => failures.push(format!("cooperative: {other:?}, want Some(Cancelled)")),
    }
    if let Err(e) = unpolled_stop_case(GUARD).await {
        failures.push(format!("never polled: {e}"));
    }
    report(&failures);
}

/// A stop written in the caller's future: cancel `token`, wait `grace` for `task`, then abort it.
async fn naive_stop(token: &CancellationToken, task: &mut JoinHandle<()>, grace: Duration) {
    token.cancel();
    if tokio::time::timeout(grace, &mut *task).await.is_err() {
        task.abort();
        // The abort's join error is the expected end of the task.
        let _ = task.await;
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn naive_stop_leaves_the_agent_live_when_dropped() {
    let token = CancellationToken::new();
    let (pings, mut pings_rx) = mpsc::unbounded_channel::<oneshot::Sender<()>>();
    // The task never reads the token. It answers each ping until the ping sender drops.
    let mut task = tokio::spawn(async move {
        while let Some(pong) = pings_rx.recv().await {
            // The test may have stopped waiting for this pong.
            let _ = pong.send(());
        }
    });
    {
        let mut stop = Box::pin(naive_stop(&token, &mut task, GRACE));
        let done = poll_once(stop.as_mut()).await;
        assert!(!done, "the naive stop completed in its first poll");
    }
    let start = Instant::now();
    assert!(
        token.is_cancelled(),
        "the naive stop's first poll did not cancel the token"
    );
    tokio::time::advance(GRACE * 2).await;
    let at = start.elapsed();
    assert_eq!(
        at,
        GRACE * 2,
        "the clock reads {at:?}, want {:?}",
        GRACE * 2
    );

    let (pong, pong_rx) = oneshot::channel();
    let sent = pings.send(pong).is_ok();
    assert!(
        sent,
        "the task ended by {at:?}: its ping receiver is closed"
    );
    let answered = tokio::time::timeout(PAUSED_GUARD, pong_rx).await;
    assert!(
        matches!(answered, Ok(Ok(()))),
        "the task did not answer a ping at {at:?}, past the grace of {GRACE:?}: {answered:?}"
    );

    drop(pings);
    let joined = tokio::time::timeout(PAUSED_GUARD, task).await;
    assert!(
        matches!(joined, Ok(Ok(()))),
        "the task did not return once its ping sender dropped: {joined:?}"
    );
}

/// Every failed check of: a stop of `a` at `t`, a shutdown at `t` plus half the grace, with `a`
/// and `b` both ignoring their tokens.
async fn shutdown_during_stop_case() -> Result<Vec<String>, String> {
    let a_probe = Probe::new();
    let b_probe = Probe::new();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            stop_grace: GRACE,
            ..Timeouts::default()
        })
        .agent("a", TestAgent::new(&a_probe, Then::Ok).ignore_token())
        .agent("b", TestAgent::new(&b_probe, Then::Ok).ignore_token());
    let c = built(builder, PAUSED_GUARD).await?;
    let a = handle_of(&c, "a")?;
    let b = handle_of(&c, "b")?;
    wait_running(&a, PAUSED_GUARD).await?;
    wait_running(&b, PAUSED_GUARD).await?;

    let start = Instant::now();
    let stop = async {
        let stopped = c.stop_agent("a").await;
        (stopped, start.elapsed())
    };
    let b_exit = async {
        let exit = b.exited().await;
        (exit, start.elapsed())
    };
    let shutdown = async {
        let stopping = |s: &AgentState| matches!(s, AgentState::Stopping);
        wait_state(&a, "Stopping", stopping, PAUSED_GUARD).await?;
        tokio::time::advance(GRACE / 2).await;
        let called_at = start.elapsed();
        let report = c.shutdown().await;
        Ok::<_, String>((report, called_at, start.elapsed()))
    };
    let all = async { tokio::join!(stop, b_exit, shutdown) };
    let ((stopped, stop_at), (b_exit, b_at), shutdown) =
        guarded("the stop and the shutdown", PAUSED_GUARD, all).await?;
    let (report, called_at, shutdown_at) = shutdown?;
    let report = report.map_err(|e| format!("shutdown returned {e:?}"))?;

    let late = GRACE + GRACE / 2;
    let mut failures = Vec::new();
    if called_at != GRACE / 2 {
        failures.push(format!(
            "shutdown was called at {called_at:?}, want {:?}",
            GRACE / 2
        ));
    }
    if !matches!(stopped, Ok(Exit::Aborted)) || stop_at != GRACE {
        failures.push(format!(
            "stop_agent(\"a\") = {stopped:?} at {stop_at:?}, want Ok(Aborted) at {GRACE:?}"
        ));
    }
    if !matches!(b_exit, Some(Exit::Aborted)) || b_at != late {
        failures.push(format!(
            "b: exited() = {b_exit:?} at {b_at:?}, want Some(Aborted) at {late:?}"
        ));
    }
    if shutdown_at != late {
        failures.push(format!(
            "shutdown returned at {shutdown_at:?}, want {late:?}"
        ));
    }
    let in_report = format!("{:?}", report.get("a"));
    let from_stop = format!("{:?}", stopped.as_ref().ok());
    if in_report != from_stop {
        failures.push(format!(
            "a: the report holds {in_report} and stop_agent gave {from_stop}"
        ));
    }
    let b_reported = report.get("b");
    if !matches!(b_reported, Some(Exit::Aborted)) {
        failures.push(format!(
            "report.get(\"b\") = {b_reported:?}, want Some(Aborted)"
        ));
    }
    Ok(failures)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn shutdown_during_a_stop_keeps_the_stops_deadline() {
    match shutdown_during_stop_case().await {
        Ok(failures) => report(&failures),
        Err(e) => panic!("{e}"),
    }
}

/// One day on a paused clock.
const DAY: Duration = Duration::from_secs(86_400);

/// What the third async block of `overlapping_stops_case` returns.
struct LateStops {
    a_exit: Option<Exit>,
    a_exit_at: Duration,
    c_sent_at: Duration,
    c_stop: Result<Exit, Error>,
    c_at: Duration,
}

/// Every failed check of: with a stop grace of `Timeouts::MAX`, a stop of `a` at 0, a stop of
/// `b` at 363 days, `a`'s return at 364 days and a stop of `c` at 431 days. `b` and `c` ignore
/// their tokens.
async fn overlapping_stops_case() -> Result<Vec<String>, String> {
    let grace = Timeouts::MAX;
    let a_probe = Probe::new();
    let b_probe = Probe::new();
    let c_probe = Probe::new();
    let (finish, finish_rx) = oneshot::channel();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            stop_grace: grace,
            ..Timeouts::default()
        })
        .agent(
            "a",
            TestAgent::new(&a_probe, Then::Ok).hold_after_cancel(finish_rx),
        )
        .agent("b", TestAgent::new(&b_probe, Then::Ok).ignore_token())
        .agent("c", TestAgent::new(&c_probe, Then::Ok).ignore_token());
    let c = built(builder, PAUSED_GUARD).await?;
    let a = handle_of(&c, "a")?;
    let b = handle_of(&c, "b")?;
    let c_handle = handle_of(&c, "c")?;
    wait_running(&a, PAUSED_GUARD).await?;
    wait_running(&b, PAUSED_GUARD).await?;
    wait_running(&c_handle, PAUSED_GUARD).await?;

    let stopping = |s: &AgentState| matches!(s, AgentState::Stopping);
    let start = Instant::now();
    let stop_a = c.stop_agent("a");
    let stop_b = async {
        wait_state(&a, "Stopping", stopping, PAUSED_GUARD).await?;
        tokio::time::advance(DAY * 363).await;
        let sent_at = start.elapsed();
        let stopped = c.stop_agent("b").await;
        Ok::<_, String>((stopped, sent_at, start.elapsed()))
    };
    let late = async {
        wait_state(&b, "Stopping", stopping, LONG_IDLE).await?;
        tokio::time::advance(DAY).await;
        if finish.send(()).is_err() {
            return Err("a does not wait on its finish signal".to_owned());
        }
        let a_exit = wait_exit(&a, PAUSED_GUARD).await?;
        let a_exit_at = start.elapsed();
        tokio::time::advance(DAY * 67).await;
        let c_sent_at = start.elapsed();
        let c_stop = c.stop_agent("c").await;
        Ok::<_, String>(LateStops {
            a_exit,
            a_exit_at,
            c_sent_at,
            c_stop,
            c_at: start.elapsed(),
        })
    };
    let all = async { tokio::join!(stop_a, stop_b, late) };
    let (a_stop, stop_b, late) = guarded("the three stops", LONG_IDLE, all).await?;
    let (b_stop, b_sent_at, b_at) = stop_b?;
    let late = late?;

    let mut failures = Vec::new();
    if !matches!(a_stop, Ok(Exit::Cancelled)) {
        failures.push(format!(
            "stop_agent(\"a\") = {a_stop:?}, want Ok(Cancelled)"
        ));
    }
    if !matches!(late.a_exit, Some(Exit::Cancelled)) || late.a_exit_at != DAY * 364 {
        failures.push(format!(
            "a: exited() = {:?} at {:?}, want Some(Cancelled) at {:?}",
            late.a_exit,
            late.a_exit_at,
            DAY * 364
        ));
    }
    if b_sent_at != DAY * 363 {
        failures.push(format!(
            "the stop of b was sent at {b_sent_at:?}, want {:?}",
            DAY * 363
        ));
    }
    if late.c_sent_at != DAY * 431 {
        failures.push(format!(
            "the stop of c was sent at {:?}, want {:?}",
            late.c_sent_at,
            DAY * 431
        ));
    }
    if matches!(late.c_stop, Err(Error::ShuttingDown)) {
        failures.push("stop_agent(\"c\") = Err(ShuttingDown)".to_owned());
    }
    let c_want = late.c_sent_at + grace;
    if !matches!(late.c_stop, Ok(Exit::Aborted)) || late.c_at != c_want {
        failures.push(format!(
            "stop_agent(\"c\") = {:?} at {:?}, want Ok(Aborted) at {c_want:?}",
            late.c_stop, late.c_at
        ));
    }
    let b_want = b_sent_at + grace;
    if !matches!(b_stop, Ok(Exit::Aborted)) || b_at != b_want {
        failures.push(format!(
            "stop_agent(\"b\") = {b_stop:?} at {b_at:?}, want Ok(Aborted) at {b_want:?}"
        ));
    }
    if let Err(e) = shut_down(&c, PAUSED_GUARD).await {
        failures.push(e);
    }
    Ok(failures)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn overlapping_stops_a_year_apart_abort_at_their_own_deadlines() {
    match overlapping_stops_case().await {
        Ok(failures) => report(&failures),
        Err(e) => panic!("{e}"),
    }
}

/// The next value of `rx` that it has not seen; `want` names it in the error.
async fn next_state(
    rx: &mut watch::Receiver<AgentState>,
    want: &str,
) -> Result<AgentState, String> {
    match tokio::time::timeout(GUARD, rx.changed()).await {
        Err(_) => Err(format!(
            "state = {:?} after {GUARD:?}, want a change to {want}",
            *rx.borrow()
        )),
        Ok(Err(_)) => Err(format!(
            "state channel closed at {:?}, want a change to {want}",
            *rx.borrow()
        )),
        Ok(Ok(())) => Ok(rx.borrow_and_update().clone()),
    }
}

async fn state_edges_case(flavor: Flavor) -> Result<(), String> {
    let probe = Probe::new();
    let (started_tx, started) = oneshot::channel();
    let (finish, finish_rx) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Ok)
        .run_started(started_tx)
        .hold_after_cancel(finish_rx);
    let c = built(Coalition::builder().agent("a", agent), GUARD).await?;
    let a = handle_of(&c, "a")?;
    if matches!(flavor, Flavor::CurrentThread | Flavor::Local) {
        let state = a.state();
        if !matches!(state, AgentState::Ready) {
            return Err(format!("state = {state:?} when build returned, want Ready"));
        }
    }
    let mut rx = a.subscribe();

    if guarded("the start of a's run", GUARD, started)
        .await?
        .is_err()
    {
        return Err("a dropped its run_started sender".to_owned());
    }
    let state = rx.borrow_and_update().clone();
    if !matches!(state, AgentState::Running) {
        return Err(format!(
            "state = {state:?} once run had started, want Running"
        ));
    }

    let stop = guarded("stop_agent(\"a\")", GUARD, c.stop_agent("a"));
    let edges = async {
        let state = next_state(&mut rx, "Stopping").await?;
        if !matches!(state, AgentState::Stopping) {
            return Err(format!("state = {state:?} after Running, want Stopping"));
        }
        if finish.send(()).is_err() {
            return Err("a does not wait on its finish signal".to_owned());
        }
        let state = next_state(&mut rx, "Exited(Cancelled)").await?;
        if !matches!(state, AgentState::Exited(Exit::Cancelled)) {
            return Err(format!(
                "state = {state:?} after Stopping, want Exited(Cancelled)"
            ));
        }
        Ok(())
    };
    let (stopped, edges) = tokio::join!(stop, edges);
    edges?;
    let stopped = stopped?;
    if !matches!(stopped, Ok(Exit::Cancelled)) {
        return Err(format!(
            "stop_agent(\"a\") = {stopped:?}, want Ok(Cancelled)"
        ));
    }

    match guarded("the close of a's state channel", GUARD, rx.changed()).await? {
        Err(_) => {}
        Ok(()) => {
            return Err(format!(
                "state = {:?} written after Exited(Cancelled)",
                *rx.borrow()
            ));
        }
    }
    shut_down(&c, GUARD).await?;
    Ok(())
}

on_all_flavors!(state_rises_through_every_observable_edge, |flavor| {
    if let Err(e) = state_edges_case(flavor).await {
        panic!("{flavor:?}: {e}");
    }
});

/// An agent whose run cancels its own token, sends on `cancelled`, then answers each ping until
/// the ping sender drops.
struct CancelsItself {
    cancelled: oneshot::Sender<()>,
    pings: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
}

impl Agent for CancelsItself {
    type Error = Infallible;

    async fn setup(&mut self, _ctx: &Context) -> Result<(), Infallible> {
        Ok(())
    }

    async fn run(self, ctx: Context) -> Result<(), Infallible> {
        let Self {
            cancelled,
            mut pings,
        } = self;
        ctx.token().cancel();
        // The test fails on its own guard when it has stopped listening.
        let _ = cancelled.send(());
        while let Some(pong) = pings.recv().await {
            // The test may have stopped waiting for this pong.
            let _ = pong.send(());
        }
        Ok(())
    }
}

/// Every failed check of: `a` cancels its own token in `run` and holds, nothing stops it, the
/// clock passes the stop grace, and `a` is then released.
async fn self_cancel_case() -> Result<Vec<String>, String> {
    let b_probe = Probe::new();
    let (cancelled_tx, cancelled) = oneshot::channel();
    let (pings, pings_rx) = mpsc::unbounded_channel();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            stop_grace: GRACE,
            ..Timeouts::default()
        })
        .agent("b", TestAgent::new(&b_probe, Then::Ok))
        .agent(
            "a",
            CancelsItself {
                cancelled: cancelled_tx,
                pings: pings_rx,
            },
        );
    let c = built(builder, PAUSED_GUARD).await?;
    let a = handle_of(&c, "a")?;
    let b = handle_of(&c, "b")?;
    wait_running(&b, PAUSED_GUARD).await?;
    let p = Pair { c, a, b };

    if guarded("a's cancel of its own token", PAUSED_GUARD, cancelled)
        .await?
        .is_err()
    {
        return Err("a dropped its cancelled sender".to_owned());
    }
    let start = Instant::now();
    let mut failures = Vec::new();
    let state = p.a.state();
    if !matches!(state, AgentState::Running) {
        failures.push(format!(
            "a: state = {state:?} once it had cancelled its own token, want Running"
        ));
    }

    tokio::time::advance(GRACE * 2).await;
    let at = start.elapsed();
    if at != GRACE * 2 {
        return Err(format!("the clock advanced {at:?}, want {:?}", GRACE * 2));
    }
    let (pong, pong_rx) = oneshot::channel();
    let answered = pings.send(pong).is_ok()
        && guarded("a's answer to a ping", PAUSED_GUARD, pong_rx)
            .await?
            .is_ok();
    let state = p.a.state();
    if !answered || !matches!(state, AgentState::Running) {
        failures.push(format!(
            "a: state = {state:?} and a ping answered = {answered}, {at:?} after it cancelled its \
             own token with a stop grace of {GRACE:?}; want Running and true"
        ));
    }

    drop(pings);
    let exit = wait_exit(&p.a, PAUSED_GUARD).await?;
    if !matches!(exit, Some(Exit::Cancelled)) {
        failures.push(format!(
            "a: exited() = {exit:?} once released, want Some(Cancelled)"
        ));
    }
    if let Err(e) = root_is_live(&p) {
        failures.push(e);
    }
    if let Err(e) = b_is_running(&p) {
        failures.push(e);
    }
    shut_down(&p.c, PAUSED_GUARD).await?;
    Ok(failures)
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn agent_that_cancels_its_own_token_is_not_stopped() {
    match self_cancel_case().await {
        Ok(failures) => report(&failures),
        Err(e) => panic!("{e}"),
    }
}
