//! `build`: input checks, setup outcomes, the ready timeout and the start gate.

#[macro_use]
mod common;

use std::pin::pin;
use std::time::Duration;

use common::{
    BuildFuture, CancelAndPoll, Flavor, GUARD, Polled, Probe, TestAgent, TestError, Then,
    check_flavor, expect_err, expect_ok, shutdown_ok,
};
use live_agent_bus::{Coalition, Error, Timeouts};
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

on_all_flavors!(duplicate_name_is_rejected_before_any_spawn, |flavor| {
    let probe = Probe::new();
    let r = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Ok))
        .agent("b", TestAgent::new(&probe, Then::Ok))
        .agent("a", TestAgent::new(&probe, Then::Ok))
        .build()
        .await;
    let err = expect_err(r, "names a, b, a").await;
    assert!(
        matches!(&err, Error::DuplicateAgentName { agent } if agent == "a"),
        "{flavor:?}: got {err:?}, want DuplicateAgentName {{ agent: \"a\" }}"
    );
    let entered = probe.entered_setup();
    assert_eq!(entered, 0, "{flavor:?}: entered_setup = {entered}, want 0");
});

on_all_flavors!(timeout_above_max_is_rejected_before_any_spawn, |flavor| {
    let over = Timeouts::MAX + Duration::from_nanos(1);
    let cases = [
        (
            "ready",
            Timeouts {
                ready: over,
                stop_grace: Timeouts::MAX,
            },
        ),
        (
            "stop_grace",
            Timeouts {
                ready: Timeouts::MAX,
                stop_grace: over,
            },
        ),
    ];
    for (want_field, timeouts) in cases {
        let probe = Probe::new();
        let r = Coalition::builder()
            .agent("a", TestAgent::new(&probe, Then::Ok))
            .timeouts(timeouts)
            .build()
            .await;
        let err = expect_err(r, want_field).await;
        assert!(
            matches!(&err, Error::InvalidTimeout { field, value } if *field == want_field && *value == over),
            "{flavor:?}: got {err:?}, want InvalidTimeout {{ field: {want_field:?}, value: {over:?} }}"
        );
        let entered = probe.entered_setup();
        assert_eq!(
            entered, 0,
            "{flavor:?} {want_field}: entered_setup = {entered}, want 0"
        );
    }
    let probe = Probe::new();
    let r = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Ok))
        .timeouts(Timeouts {
            ready: Timeouts::MAX,
            stop_grace: Timeouts::MAX,
        })
        .build()
        .await;
    shutdown_ok(&expect_ok(r, "ready and stop_grace at Timeouts::MAX")).await;
});

#[test]
fn timeouts_default() {
    let Timeouts { ready, stop_grace } = Timeouts::default();
    assert_eq!(
        ready,
        Duration::from_secs(30),
        "default ready = {ready:?}, want 30 s"
    );
    assert_eq!(
        stop_grace,
        Duration::from_secs(10),
        "default stop_grace = {stop_grace:?}, want 10 s"
    );
}

on_all_flavors!(setup_error_returns_typed, |flavor| {
    let probe = Probe::new();
    let r = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Err(TestError::X)))
        .build()
        .await;
    let err = expect_err(r, "setup returns Err(X)").await;
    match &err {
        Error::Setup { agent, source } => {
            assert_eq!(agent, "a", "{flavor:?}: Setup names {agent:?}, want \"a\"");
            let down = source.downcast_ref::<TestError>();
            assert_eq!(
                down,
                Some(&TestError::X),
                "{flavor:?}: source {source:?} downcasts to {down:?}"
            );
        }
        other => panic!("{flavor:?}: got {other:?}, want Setup {{ agent: \"a\" }}"),
    }
});

on_all_flavors!(setup_panic_returns_agent_dropped, |flavor| {
    let probe = Probe::new();
    let r = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Panic))
        .build()
        .await;
    let err = expect_err(r, "setup panics").await;
    assert!(
        matches!(&err, Error::AgentDropped { agent } if agent == "a"),
        "{flavor:?}: got {err:?}, want AgentDropped {{ agent: \"a\" }}"
    );
});

const READY: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn ready_timeout_fires_at_exactly_ready() {
    let probe = Probe::new();
    let start = Instant::now();
    let r = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Never))
        .timeouts(Timeouts {
            ready: READY,
            ..Timeouts::default()
        })
        .build()
        .await;
    let at = start.elapsed();
    let err = expect_err(r, "stalled setup").await;
    assert!(
        matches!(&err, Error::ReadyTimeout { agent, timeout } if agent == "a" && *timeout == READY),
        "got {err:?}, want ReadyTimeout {{ agent: \"a\", timeout: {READY:?} }}"
    );
    assert_eq!(at, READY, "ReadyTimeout at {at:?}, want {READY:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn ready_timeout_names_the_stalled_agent_at_exactly_ready() {
    let probe = Probe::new();
    let start = Instant::now();
    let r = Coalition::builder()
        .agent(
            "a",
            TestAgent::new(&probe, Then::SleepThenOk(READY - Duration::from_secs(1))),
        )
        .agent("b", TestAgent::new(&probe, Then::Never))
        .timeouts(Timeouts {
            ready: READY,
            ..Timeouts::default()
        })
        .build()
        .await;
    let at = start.elapsed();
    let err = expect_err(r, "a ready at ready - 1 s, b stalled").await;
    assert!(
        matches!(&err, Error::ReadyTimeout { agent, timeout } if agent == "b" && *timeout == READY),
        "got {err:?}, want ReadyTimeout {{ agent: \"b\", timeout: {READY:?} }}"
    );
    assert_eq!(at, READY, "ReadyTimeout at {at:?}, want {READY:?}");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn setup_error_behind_a_stalled_agent_returns_at_once() {
    let probe = Probe::new();
    let start = Instant::now();
    let r = Coalition::builder()
        .agent("a", TestAgent::new(&probe, Then::Never))
        .agent("b", TestAgent::new(&probe, Then::Err(TestError::X)))
        .timeouts(Timeouts {
            ready: READY,
            ..Timeouts::default()
        })
        .build()
        .await;
    let at = start.elapsed();
    let err = expect_err(r, "a stalled, b fails").await;
    assert!(
        matches!(&err, Error::Setup { agent, .. } if agent == "b"),
        "got {err:?} at {at:?}, want Setup {{ agent: \"b\" }}"
    );
    assert_eq!(at, Duration::ZERO, "Setup at {at:?}, want 0 ns");
}

async fn no_run_starts_before_build_returns_ok() {
    let probe = Probe::new();
    let (a_entered_tx, a_entered) = oneshot::channel();
    let (a_run_tx, mut a_run) = oneshot::channel();
    let (b_release, b_release_rx) = oneshot::channel();
    let mut build = pin!(
        Coalition::builder()
            .agent(
                "a",
                TestAgent::new(&probe, Then::Ok)
                    .entered(a_entered_tx)
                    .run_started(a_run_tx),
            )
            .agent("b", TestAgent::new(&probe, Then::Ok).release(b_release_rx),)
            .build()
    );
    let phase1 = tokio::time::timeout(GUARD, async {
        tokio::select! {
            biased;
            r = &mut build => {
                let ok = r.is_ok();
                panic!("build returned (ok = {ok}) before b was released");
            }
            r = a_entered => r.expect("a's setup entered"),
        }
    })
    .await;
    if phase1.is_err() {
        panic!(
            "a did not report ready within {GUARD:?}; entered_setup = {}",
            probe.entered_setup()
        );
    }
    b_release.send(()).expect("b's setup waits on its release");
    let phase2 = tokio::time::timeout(GUARD, async {
        tokio::select! {
            biased;
            _ = &mut a_run => None,
            r = &mut build => Some(r),
        }
    })
    .await;
    match phase2 {
        Err(_) => panic!(
            "neither branch completed within {GUARD:?}; entered_run = {}",
            probe.entered_run()
        ),
        Ok(None) => panic!(
            "a's run started before build returned; entered_run = {}",
            probe.entered_run()
        ),
        Ok(Some(r)) => {
            shutdown_ok(&expect_ok(r, "both agents ready")).await;
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn no_run_starts_before_build_returns_ok_current_thread() {
    check_flavor(Flavor::CurrentThread).await;
    no_run_starts_before_build_returns_ok().await;
}

#[tokio::test(flavor = "local")]
async fn no_run_starts_before_build_returns_ok_local() {
    check_flavor(Flavor::Local).await;
    no_run_starts_before_build_returns_ok().await;
}

/// The ready timeout of the `ReadyTimeout` case, on a clock that is not paused.
const REAL_READY: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug)]
enum Failure {
    Setup,
    AgentDropped,
    ReadyTimeout,
    Cancelled,
}

const FAILURES: [Failure; 4] = [
    Failure::Setup,
    Failure::AgentDropped,
    Failure::ReadyTimeout,
    Failure::Cancelled,
];

/// Builds `a` (ready at once, then waits at the gate) and `b`, which fails as `failure` names once
/// `a` has entered setup. Returns the error and `live` read at the instant `build` returned.
async fn failed_build(failure: Failure, probe: &Probe) -> (Error, usize) {
    let b_then = match failure {
        Failure::Setup => Then::Err(TestError::X),
        Failure::AgentDropped => Then::Panic,
        Failure::ReadyTimeout => Then::Never,
        Failure::Cancelled => return cancelled_build(probe).await,
    };
    let ready = match failure {
        Failure::ReadyTimeout => REAL_READY,
        _ => Timeouts::default().ready,
    };
    let (a_entered_tx, a_entered) = oneshot::channel();
    let (b_release, b_release_rx) = oneshot::channel();
    let builder = Coalition::builder()
        .timeouts(Timeouts {
            ready,
            ..Timeouts::default()
        })
        .agent("a", TestAgent::new(probe, Then::Ok).entered(a_entered_tx))
        .agent("b", TestAgent::new(probe, b_then).release(b_release_rx));
    let build = async {
        let r = builder.build().await;
        let live = probe.live();
        (r, live)
    };
    let driver = async {
        a_entered.await.expect("a's setup entered");
        b_release.send(()).expect("b's setup waits on its release");
    };
    let ((r, live), ()) = tokio::join!(build, driver);
    (expect_err(r, &format!("{failure:?}")).await, live)
}

/// The `Cancelled` case of `failed_build`. The test drives `build` until `a` and `b` have entered
/// setup, then hands it to `b`, whose setup cancels the parent token and polls `build` once in
/// the same poll, so `b`'s task is running while `build` handles the cancel.
async fn cancelled_build(probe: &Probe) -> (Error, usize) {
    let parent = CancellationToken::new();
    let (a_entered_tx, a_entered) = oneshot::channel();
    let (b_entered_tx, b_entered) = oneshot::channel();
    let (build_tx, build_rx) = oneshot::channel();
    let (polled_tx, polled_rx) = oneshot::channel();
    let b = TestAgent::new(probe, Then::Never)
        .entered(b_entered_tx)
        .cancel_and_poll(CancelAndPoll {
            parent: parent.clone(),
            build: build_rx,
            polled: polled_tx,
        });
    let mut build: BuildFuture = Box::pin(
        Coalition::builder()
            .parent(&parent)
            .agent("a", TestAgent::new(probe, Then::Ok).entered(a_entered_tx))
            .agent("b", b)
            .build(),
    );
    let entered = tokio::time::timeout(GUARD, async {
        tokio::select! {
            biased;
            r = &mut build => {
                let ok = r.is_ok();
                panic!("build returned (ok = {ok}) before b entered setup");
            }
            r = async { a_entered.await.and(b_entered.await) } => {
                r.expect("a's and b's setups entered");
            }
        }
    })
    .await;
    if entered.is_err() {
        panic!(
            "a and b did not enter setup within {GUARD:?}; entered_setup = {}",
            probe.entered_setup()
        );
    }
    if build_tx.send(build).is_err() {
        panic!("b's setup waits on the build future");
    }
    let (r, live) = match tokio::time::timeout(GUARD, polled_rx).await {
        Err(_) => panic!(
            "b did not poll build within {GUARD:?}; live = {}",
            probe.live()
        ),
        Ok(Err(_)) => panic!("b dropped its polled sender; live = {}", probe.live()),
        Ok(Ok(Polled::Returned(r, live))) => (r, live),
        Ok(Ok(Polled::Pending(build))) => {
            let finished = tokio::time::timeout(GUARD, async {
                let r = build.await;
                let live = probe.live();
                (r, live)
            })
            .await;
            match finished {
                Ok(seen) => seen,
                Err(_) => panic!(
                    "build did not return within {GUARD:?} of the cancel; live = {}",
                    probe.live()
                ),
            }
        }
    };
    (expect_err(r, "Cancelled").await, live)
}

/// The agent names the error of `failure` may carry on `flavor`.
fn accepted_agents(flavor: Flavor, failure: Failure) -> &'static [&'static str] {
    match (failure, flavor) {
        (Failure::Cancelled, Flavor::MultiThread) => &["a", "b"],
        (Failure::Cancelled, Flavor::CurrentThread | Flavor::MultiThreadOne | Flavor::Local)
        | (Failure::Setup | Failure::AgentDropped | Failure::ReadyTimeout, _) => &["b"],
    }
}

/// Whether `err` is the variant of `failure` and names an agent that `flavor` accepts.
fn is_expected(flavor: Flavor, failure: Failure, err: &Error) -> bool {
    let agent = match (failure, err) {
        (Failure::Setup, Error::Setup { agent, .. })
        | (Failure::AgentDropped, Error::AgentDropped { agent })
        | (Failure::ReadyTimeout, Error::ReadyTimeout { agent, .. }) => Some(agent.as_str()),
        (Failure::Cancelled, Error::Cancelled { agent }) => agent.as_deref(),
        _ => None,
    };
    agent.is_some_and(|agent| accepted_agents(flavor, failure).contains(&agent))
}

on_all_flavors!(failed_build_starts_no_run, |flavor| {
    for failure in FAILURES {
        let probe = Probe::new();
        let (err, _) = failed_build(failure, &probe).await;
        assert!(
            is_expected(flavor, failure, &err),
            "{flavor:?} {failure:?}: got {err:?}, want {failure:?} naming one of {:?}",
            accepted_agents(flavor, failure)
        );
        let runs = probe.entered_run();
        assert_eq!(
            runs, 0,
            "{flavor:?} {failure:?}: entered_run = {runs}, want 0"
        );
    }
});

on_all_flavors!(failed_build_leaves_no_agent, |flavor| {
    for failure in FAILURES {
        let probe = Probe::new();
        let (err, live) = failed_build(failure, &probe).await;
        assert!(
            is_expected(flavor, failure, &err),
            "{flavor:?} {failure:?}: got {err:?}, want {failure:?} naming one of {:?}",
            accepted_agents(flavor, failure)
        );
        assert_eq!(
            live, 0,
            "{flavor:?} {failure:?}: live = {live} when build returned, want 0"
        );
    }
});
