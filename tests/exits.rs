//! How an agent's exit is recorded, what a handle reads, the membership, and the exit policy.

#[macro_use]
mod common;

use common::{
    Flavor, GUARD, Payload, Probe, RUN_PANIC, RunThen, TestAgent, TestError, Then, check_flavor,
    exits_of, guarded, shut_down, wait_cancelled, wait_exit, wait_joined, wait_running, wait_state,
};
use live_agent_bus::{AgentHandle, AgentState, Coalition, Error, Exit, ExitPolicy};
use tokio::sync::oneshot;

/// A built coalition whose agents have all entered `run`.
struct Started {
    c: Coalition,
    /// Releases the run of `a`; `None` once sent, and when `a`'s run waits on no release.
    release: Option<oneshot::Sender<()>>,
    a: AgentHandle,
    others: Vec<AgentHandle>,
}

/// Builds `others`, which run until cancelled under `ExitPolicy::Isolate`, then `a`, whose run
/// follows `then` on its release under `policy`. Returns once every agent reads `Running`.
async fn started(
    probe: &Probe,
    then: RunThen,
    policy: ExitPolicy,
    others: &[&str],
) -> Result<Started, String> {
    let (release, release_rx) = oneshot::channel();
    let a = TestAgent::new(probe, Then::Ok).run_then(release_rx, then);
    let mut s = started_with(probe, a, policy, others).await?;
    s.release = Some(release);
    Ok(s)
}

/// Builds `others`, which run until cancelled under `ExitPolicy::Isolate`, then the agent `a`
/// under `policy`. Returns once every agent reads `Running`, with no release of `a`'s run.
async fn started_with(
    probe: &Probe,
    a: TestAgent,
    policy: ExitPolicy,
    others: &[&str],
) -> Result<Started, String> {
    let mut builder = Coalition::builder();
    for name in others {
        builder = builder.agent(*name, TestAgent::new(probe, Then::Ok));
    }
    let builder = builder.agent_with_policy("a", a, policy);
    let c = match tokio::time::timeout(GUARD, builder.build()).await {
        Err(_) => return Err(format!("build did not return within {GUARD:?}")),
        Ok(Err(e)) => return Err(format!("build returned {e:?}")),
        Ok(Ok(c)) => c,
    };
    let handle = |name: &str| {
        c.agent(name)
            .ok_or_else(|| format!("agent({name:?}) = None after build"))
    };
    let a = handle("a")?;
    let others = others
        .iter()
        .map(|name| handle(name))
        .collect::<Result<Vec<_>, _>>()?;
    for h in others.iter().chain([&a]) {
        wait_running(h, GUARD).await?;
    }
    Ok(Started {
        c,
        release: None,
        a,
        others,
    })
}

/// Releases the run of `a` and waits until `a`'s task has been joined and the handling of its
/// exit has finished. Returns what `exited()` gave.
async fn release_and_join(s: &mut Started) -> Result<Option<Exit>, String> {
    release(s)?;
    let exit = wait_exit(&s.a, GUARD).await?;
    wait_joined(&s.a, GUARD).await?;
    Ok(exit)
}

/// Releases the run of `a`.
fn release(s: &mut Started) -> Result<(), String> {
    match s.release.take().map(|tx| tx.send(())) {
        Some(Ok(())) => Ok(()),
        Some(Err(())) => Err("a's run does not wait on its release".to_owned()),
        None => Err("a's run was already released".to_owned()),
    }
}

/// Checks that every other agent reads `Running` and that the root token is live.
fn others_run_and_root_is_live(s: &Started) -> Result<(), String> {
    for h in &s.others {
        let state = h.state();
        if !matches!(state, AgentState::Running) {
            return Err(format!(
                "{}: state = {state:?} after a's exit, want Running",
                h.name()
            ));
        }
    }
    if s.c.cancellation_token().is_cancelled() {
        return Err("the root token is cancelled after a's exit".to_owned());
    }
    Ok(())
}

/// Fails the test with every message of `failures`.
fn report(flavor: Flavor, failures: &[String]) {
    assert!(failures.is_empty(), "{flavor:?}: {failures:#?}");
}

async fn run_ok_case() -> Result<(), String> {
    let probe = Probe::new();
    let mut s = started(&probe, RunThen::Ok, ExitPolicy::Isolate, &["b"]).await?;
    let exit = release_and_join(&mut s).await?;
    if !matches!(exit, Some(Exit::Completed)) {
        return Err(format!("exited() = {exit:?}, want Some(Completed)"));
    }
    let state = s.a.state();
    if !matches!(state, AgentState::Exited(Exit::Completed)) {
        return Err(format!("state = {state:?}, want Exited(Completed)"));
    }
    others_run_and_root_is_live(&s)?;
    shut_down(&s.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(run_ok_exits_completed, |flavor| {
    if let Err(e) = run_ok_case().await {
        panic!("{flavor:?}: {e}");
    }
});

async fn run_err_case() -> Result<(), String> {
    let probe = Probe::new();
    let then = RunThen::Err(TestError::X);
    let mut s = started(&probe, then, ExitPolicy::Isolate, &["b"]).await?;
    let exit = release_and_join(&mut s).await?;
    match &exit {
        Some(Exit::Failed(e)) => {
            let down = e.downcast_ref::<TestError>();
            if down != Some(&TestError::X) {
                return Err(format!("payload {e:?} downcasts to {down:?}, want Some(X)"));
            }
        }
        other => return Err(format!("exited() = {other:?}, want Some(Failed(X))")),
    }
    let state = s.a.state();
    if !matches!(state, AgentState::Exited(Exit::Failed(_))) {
        return Err(format!("state = {state:?}, want Exited(Failed(X))"));
    }
    others_run_and_root_is_live(&s)?;
    shut_down(&s.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(run_err_exits_failed_with_the_agents_error, |flavor| {
    if let Err(e) = run_err_case().await {
        panic!("{flavor:?}: {e}");
    }
});

async fn run_panic_case(payload: Payload, want: Option<&str>) -> Result<(), String> {
    let probe = Probe::new();
    let then = RunThen::Panic(payload);
    let mut s = started(&probe, then, ExitPolicy::Isolate, &["b"]).await?;
    let exit = release_and_join(&mut s).await?;
    match &exit {
        Some(Exit::Panicked { message }) if message.as_deref() == want => {}
        other => {
            return Err(format!(
                "exited() = {other:?}, want Some(Panicked {{ message: {want:?} }})"
            ));
        }
    }
    others_run_and_root_is_live(&s)?;
    shut_down(&s.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(run_panic_exits_panicked_and_isolates, |flavor| {
    let cases = [
        (Payload::Str, Some(RUN_PANIC)),
        (Payload::String, Some("run of a panics")),
        (Payload::Other, None),
    ];
    let mut failures = Vec::new();
    for (payload, want) in cases {
        if let Err(e) = run_panic_case(payload, want).await {
            failures.push(format!("{payload:?}: {e}"));
        }
    }
    report(flavor, &failures);
});

/// Whether `exit` is the exit that a released run following `then` gives.
fn is_exit_of(then: &RunThen, exit: Option<&Exit>) -> bool {
    matches!(
        (then, exit),
        (RunThen::Ok, Some(Exit::Completed))
            | (RunThen::Err(_), Some(Exit::Failed(_)))
            | (RunThen::Panic(_), Some(Exit::Panicked { .. }))
    )
}

async fn fail_fast_exit_case(then: RunThen) -> Result<(), String> {
    let probe = Probe::new();
    let mut s = started(&probe, then.clone(), ExitPolicy::FailFast, &["b", "c"]).await?;
    let exit = release_and_join(&mut s).await?;
    if !is_exit_of(&then, exit.as_ref()) {
        return Err(format!("a: exited() = {exit:?}"));
    }
    wait_cancelled(s.c.cancellation_token(), GUARD)
        .await
        .map_err(|e| format!("root {e}"))?;
    for h in &s.others {
        let exit = wait_exit(h, GUARD).await?;
        if !matches!(exit, Some(Exit::Cancelled)) {
            return Err(format!(
                "{}: exited() = {exit:?}, want Some(Cancelled)",
                h.name()
            ));
        }
    }
    let report = shut_down(&s.c, GUARD).await?;
    let exits = exits_of(&report);
    if exits != ["b: Cancelled", "c: Cancelled"] {
        return Err(format!(
            "report = {exits:?}, want [\"b: Cancelled\", \"c: Cancelled\"]"
        ));
    }
    if let Some(exit) = report.get("a") {
        return Err(format!("report.get(\"a\") = Some({exit:?}), want None"));
    }
    Ok(())
}

on_all_flavors!(fail_fast_exit_cancels_every_agent, |flavor| {
    let cases = [
        RunThen::Ok,
        RunThen::Err(TestError::X),
        RunThen::Panic(Payload::Str),
    ];
    let mut failures = Vec::new();
    for then in cases {
        if let Err(e) = fail_fast_exit_case(then.clone()).await {
            failures.push(format!("{then:?}: {e}"));
        }
    }
    report(flavor, &failures);
});

async fn fail_fast_requested_stop_case() -> Result<(), String> {
    let probe = Probe::new();
    let s = started(&probe, RunThen::Ok, ExitPolicy::FailFast, &["b"]).await?;
    let stopped = guarded("stop_agent(\"a\")", GUARD, s.c.stop_agent("a")).await?;
    if !matches!(stopped, Ok(Exit::Cancelled)) {
        return Err(format!(
            "stop_agent(\"a\") = {stopped:?}, want Ok(Cancelled)"
        ));
    }
    // a's state channel closes once the handling of a's exit has finished.
    wait_joined(&s.a, GUARD).await?;
    others_run_and_root_is_live(&s)?;
    shut_down(&s.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(fail_fast_ignores_a_requested_stop, |flavor| {
    if let Err(e) = fail_fast_requested_stop_case().await {
        panic!("{flavor:?}: {e}");
    }
});

/// Stops the `FailFast` agent `a`, whose run follows `after` once its token is cancelled.
async fn fail_fast_failure_after_stop_case(after: RunThen) -> Result<(), String> {
    let probe = Probe::new();
    let a = TestAgent::new(&probe, Then::Ok).after_cancel(after.clone());
    let s = started_with(&probe, a, ExitPolicy::FailFast, &["b"]).await?;
    let stopped = guarded("stop_agent(\"a\")", GUARD, s.c.stop_agent("a")).await?;
    if !is_exit_of(&after, stopped.as_ref().ok()) {
        return Err(format!("stop_agent(\"a\") = {stopped:?}"));
    }
    // a's state channel closes once the handling of a's exit has finished.
    wait_joined(&s.a, GUARD).await?;
    others_run_and_root_is_live(&s)?;
    shut_down(&s.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(
    fail_fast_ignores_a_failure_after_a_requested_stop,
    |flavor| {
        let cases = [
            (RunThen::Err(TestError::X), "Ok(Failed(X))"),
            (RunThen::Panic(Payload::Str), "Ok(Panicked { .. })"),
        ];
        let mut failures = Vec::new();
        for (after, want) in cases {
            if let Err(e) = fail_fast_failure_after_stop_case(after.clone()).await {
                failures.push(format!(
                    "{after:?} after the stop, want stop_agent(\"a\") = {want}: {e}"
                ));
            }
        }
        report(flavor, &failures);
    }
);

/// Releases the `FailFast` agent `a`, whose run then cancels its own token and returns `Ok`.
/// Nothing stops `a`.
async fn fail_fast_self_cancel_case() -> Result<(), String> {
    let probe = Probe::new();
    let then = RunThen::CancelOwnToken;
    let mut s = started(&probe, then, ExitPolicy::FailFast, &["b"]).await?;
    let exit = release_and_join(&mut s).await?;
    if !matches!(exit, Some(Exit::Cancelled)) {
        return Err(format!("a: exited() = {exit:?}, want Some(Cancelled)"));
    }
    others_run_and_root_is_live(&s)?;
    shut_down(&s.c, GUARD).await?;
    Ok(())
}

on_all_flavors!(
    fail_fast_ignores_an_agent_that_cancels_its_own_token,
    |flavor| {
        if let Err(e) = fail_fast_self_cancel_case().await {
            panic!("{flavor:?}: {e}");
        }
    }
);

/// Builds `a`, whose setup stalls, and the `FailFast` agent `b`, whose setup follows `b_then`
/// once `a` has entered setup. Returns the error of the build.
async fn fail_fast_setup_case(b_then: Then) -> Result<Error, String> {
    let probe = Probe::new();
    let (a_entered_tx, a_entered) = oneshot::channel();
    let (b_release, b_release_rx) = oneshot::channel();
    let builder = Coalition::builder()
        .agent(
            "a",
            TestAgent::new(&probe, Then::Never).entered(a_entered_tx),
        )
        .agent_with_policy(
            "b",
            TestAgent::new(&probe, b_then).release(b_release_rx),
            ExitPolicy::FailFast,
        );
    let driver = async {
        a_entered.await.expect("a's setup entered");
        b_release.send(()).expect("b's setup waits on its release");
    };
    let both = async { tokio::join!(builder.build(), driver).0 };
    match tokio::time::timeout(GUARD, both).await {
        Err(_) => Err(format!("build did not return within {GUARD:?}")),
        Ok(Ok(c)) => {
            shut_down(&c, GUARD).await?;
            Err("build returned Ok".to_owned())
        }
        Ok(Err(e)) => Ok(e),
    }
}

on_all_flavors!(fail_fast_setup_failure_returns_the_setup_error, |flavor| {
    let mut failures = Vec::new();
    match fail_fast_setup_case(Then::Err(TestError::X)).await {
        Ok(Error::Setup { agent, source })
            if agent == "b" && source.downcast_ref::<TestError>() == Some(&TestError::X) => {}
        other => failures.push(format!(
            "setup returns Err(X): got {other:?}, want Setup {{ agent: \"b\", source: X }}"
        )),
    }
    match fail_fast_setup_case(Then::Panic).await {
        Ok(Error::AgentDropped { agent }) if agent == "b" => {}
        other => failures.push(format!(
            "setup panics: got {other:?}, want AgentDropped {{ agent: \"b\" }}"
        )),
    }
    report(flavor, &failures);
});

async fn exited_after_the_join_case() -> Result<(), String> {
    let probe = Probe::new();
    let mut s = started(&probe, RunThen::Ok, ExitPolicy::Isolate, &["b"]).await?;
    let names = s.c.agent_names();
    if names != ["a", "b"] {
        return Err(format!(
            "agent_names() = {names:?} before the exit, want [\"a\", \"b\"]"
        ));
    }
    release(&mut s)?;
    let Started { c, a, .. } = &s;
    wait_state(a, "Exited", |s| matches!(s, AgentState::Exited(_)), GUARD).await?;
    wait_joined(a, GUARD).await?;

    let exit = wait_exit(a, GUARD).await?;
    if !matches!(exit, Some(Exit::Completed)) {
        return Err(format!(
            "exited() = {exit:?} after the join, want Some(Completed)"
        ));
    }
    if let Some(h) = c.agent("a") {
        return Err(format!(
            "agent(\"a\") = Some({h:?}) after the join, want None"
        ));
    }
    let names = c.agent_names();
    if names != ["b"] {
        return Err(format!(
            "agent_names() = {names:?} after the join, want [\"b\"]"
        ));
    }
    shut_down(c, GUARD).await?;
    Ok(())
}

on_all_flavors!(exited_returns_the_exit_after_the_join, |flavor| {
    if let Err(e) = exited_after_the_join_case().await {
        panic!("{flavor:?}: {e}");
    }
});
