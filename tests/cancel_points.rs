//! A parent cancel at every startup await point, on two flavors, against `build` and against a
//! naive startup that awaits a ready receiver before it checks the token.
//!
//! Each of `N` agents enters setup and waits on a permit. The test releases agents `0..k`, waits
//! until all `N` have entered setup, cancels the parent, waits until every agent has dropped, then
//! lets the startup see the cancel. Agent `k` is then the first agent that is not ready.
//!
//! The same for a start of one agent in a running coalition, against `spawn_agent` and against a
//! naive start: the root is cancelled while the agent's setup is held, or once the agent has
//! reported ready, and the start is not polled between the entry of the setup and the drop of
//! the agent. The last test runs `spawn_agent` and `shutdown` in one `join!`.

#[macro_use]
mod common;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use common::{
    NaiveStart, Probe, TestAgent, Then, built, guarded, handle_of, naive_spawn, shut_down,
    wait_count, wait_state,
};
use live_agent_bus::{AgentHandle, AgentState, Coalition, Error, Exit, ExitPolicy};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const N: usize = 3;
const RUNS: usize = 10;
const GUARD: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug)]
enum Flavor {
    CurrentThread,
    MultiThread,
}

fn rt(flavor: Flavor) -> Runtime {
    match flavor {
        Flavor::CurrentThread => Builder::new_current_thread().enable_all().build(),
        Flavor::MultiThread => Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build(),
    }
    .expect("runtime build")
}

#[derive(Clone, Copy, Debug)]
enum Startup {
    Library,
    Naive,
}

/// What a startup returned, as the test compares it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Seen {
    Ok,
    Cancelled(Option<String>),
    AgentDropped(String),
    Setup(String),
    Other(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
    seen: Seen,
    live: usize,
    entered_run: usize,
    entered_setup: usize,
}

fn name(i: usize) -> String {
    format!("agent{i}")
}

type StartupFuture<'a> = Pin<Box<dyn Future<Output = Seen> + 'a>>;

fn library(parent: &CancellationToken, agents: Vec<TestAgent>) -> StartupFuture<'static> {
    let mut builder = Coalition::builder().parent(parent);
    for (i, agent) in agents.into_iter().enumerate() {
        builder = builder.agent(name(i), agent);
    }
    Box::pin(async move {
        match builder.build().await {
            Ok(c) => match c.shutdown().await {
                Ok(_) => Seen::Ok,
                Err(e) => Seen::Other(format!("shutdown returned {e:?}")),
            },
            Err(e) => seen_error(e),
        }
    })
}

/// The error of a startup, as the test compares it.
fn seen_error(e: Error) -> Seen {
    match e {
        Error::Cancelled { agent } => Seen::Cancelled(agent),
        Error::AgentDropped { agent } => Seen::AgentDropped(agent),
        Error::Setup { agent, .. } => Seen::Setup(agent),
        e => Seen::Other(format!("{e:?}")),
    }
}

/// A startup that awaits each ready receiver in spawn order and checks the token only after.
fn naive(parent: &CancellationToken, agents: Vec<TestAgent>) -> StartupFuture<'static> {
    let root = parent.child_token();
    Box::pin(async move {
        let tracker = TaskTracker::new();
        let mut receivers = Vec::with_capacity(agents.len());
        for (i, mut agent) in agents.into_iter().enumerate() {
            let (tx, rx) = oneshot::channel();
            let token = root.child_token();
            tracker.spawn(async move {
                tokio::select! {
                    biased;
                    () = token.cancelled() => {}
                    r = agent.setup_body() => {
                        // The startup may be gone; the agent then just ends.
                        let _ = tx.send(r);
                    }
                }
            });
            receivers.push((name(i), rx));
        }
        let mut seen = None;
        for (agent, rx) in receivers {
            match rx.await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    seen = Some(Seen::Setup(agent));
                    break;
                }
                Err(_) => {
                    seen = Some(Seen::AgentDropped(agent));
                    break;
                }
            }
        }
        let seen = seen.unwrap_or(if root.is_cancelled() {
            Seen::Cancelled(None)
        } else {
            Seen::Ok
        });
        root.cancel();
        tracker.close();
        tracker.wait().await;
        seen
    })
}

/// Runs one startup and cancels its parent at cancel point `k`.
fn cancel_at(flavor: Flavor, startup: Startup, k: usize) -> Observed {
    rt(flavor).block_on(async move {
        let probe = Probe::new();
        let parent = CancellationToken::new();
        let mut permits = Vec::with_capacity(N);
        let mut agents = Vec::with_capacity(N);
        for _ in 0..N {
            let (tx, rx) = oneshot::channel();
            permits.push(tx);
            agents.push(TestAgent::new(&probe, Then::Ok).release(rx));
        }
        let mut start = match startup {
            Startup::Library => library(&parent, agents),
            Startup::Naive => naive(&parent, agents),
        };
        for permit in permits.drain(..k) {
            permit.send(()).expect("setup waits on its permit");
        }
        let early = tokio::select! {
            biased;
            seen = &mut start => Some(seen),
            () = wait_count(&probe.entered_setup, "entered_setup", N, GUARD) => None,
        };
        if let Some(seen) = early {
            panic!("{flavor:?} {startup:?} k={k}: startup returned {seen:?} before the cancel");
        }
        parent.cancel();
        wait_count(&probe.live, "live", 0, GUARD).await;
        let seen = start.await;
        drop(permits);
        Observed {
            seen,
            live: probe.live(),
            entered_run: probe.entered_run(),
            entered_setup: probe.entered_setup(),
        }
    })
}

/// Every (flavor, k, run) whose result differs from `expect(k)`.
fn mismatches(startup: Startup, expect: impl Fn(usize) -> Observed) -> Vec<String> {
    let mut out = Vec::new();
    for flavor in [Flavor::CurrentThread, Flavor::MultiThread] {
        for k in 0..N {
            for run in 0..RUNS {
                let got = cancel_at(flavor, startup, k);
                let want = expect(k);
                if got != want {
                    out.push(format!(
                        "{flavor:?} k={k} run={run}: {got:?}, want {want:?}"
                    ));
                }
            }
        }
    }
    out
}

/// A parent cancelled before `build` gives `Cancelled { agent: None }` with no setup entered.
fn cancelled_before_build(flavor: Flavor) -> Observed {
    rt(flavor).block_on(async {
        let probe = Probe::new();
        let parent = CancellationToken::new();
        parent.cancel();
        let agents = (0..N).map(|_| TestAgent::new(&probe, Then::Ok)).collect();
        let seen = library(&parent, agents).await;
        Observed {
            seen,
            live: probe.live(),
            entered_run: probe.entered_run(),
            entered_setup: probe.entered_setup(),
        }
    })
}

#[test]
fn build_returns_cancelled_at_every_cancel_point() {
    let mut bad = mismatches(Startup::Library, |k| Observed {
        seen: Seen::Cancelled(Some(name(k))),
        live: 0,
        entered_run: 0,
        entered_setup: N,
    });
    for flavor in [Flavor::CurrentThread, Flavor::MultiThread] {
        for run in 0..RUNS {
            let got = cancelled_before_build(flavor);
            let want = Observed {
                seen: Seen::Cancelled(None),
                live: 0,
                entered_run: 0,
                entered_setup: 0,
            };
            if got != want {
                bad.push(format!(
                    "{flavor:?} cancelled before build, run={run}: {got:?}, want {want:?}"
                ));
            }
        }
    }
    assert!(bad.is_empty(), "{} mismatches: {bad:#?}", bad.len());
}

#[test]
fn naive_startup_returns_agent_dropped_at_every_cancel_point() {
    let bad = mismatches(Startup::Naive, |k| Observed {
        seen: Seen::AgentDropped(name(k)),
        live: 0,
        entered_run: 0,
        entered_setup: N,
    });
    assert!(bad.is_empty(), "{} mismatches: {bad:#?}", bad.len());
}

/// The name of the agent that a start of one agent starts.
const SPAWNED: &str = "a";

/// Where the root cancel lands in a start of one agent.
#[derive(Clone, Copy, Debug)]
enum SpawnPoint {
    /// The agent's setup was entered and has not returned.
    DuringSetup,
    /// The agent has reported ready and the start was not polled since.
    AfterReady,
}

/// The handshakes of an agent whose setup the test holds.
struct Held {
    probe: Probe,
    entered: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

/// An agent whose setup sends on `entered`, then waits on `release`, then returns `Ok`.
fn held_agent() -> (TestAgent, Held) {
    let probe = Probe::new();
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    let agent = TestAgent::new(&probe, Then::Ok)
        .entered(entered_tx)
        .release(release_rx);
    let held = Held {
        probe,
        entered,
        release,
    };
    (agent, held)
}

/// Polls `start` until the agent's setup was entered. At `SpawnPoint::AfterReady` it then
/// releases the setup and awaits `reported`. With no further poll of `start` it cancels `root`
/// and waits until the agent has dropped, then returns what `start` gives.
async fn cancel_start(
    mut start: StartupFuture<'_>,
    root: &CancellationToken,
    held: Held,
    point: SpawnPoint,
    reported: impl Future<Output = Result<(), String>>,
) -> Result<Seen, String> {
    let Held {
        probe,
        entered,
        release,
    } = held;
    let entry = async {
        tokio::select! {
            biased;
            seen = &mut start => Err(format!("the start returned {seen:?} before the cancel")),
            r = entered => r.map_err(|_| "the agent dropped its entered sender".to_owned()),
        }
    };
    guarded("the entry of the agent's setup", GUARD, entry).await??;
    match point {
        SpawnPoint::DuringSetup => {}
        SpawnPoint::AfterReady => {
            if release.send(()).is_err() {
                return Err("the agent's setup does not wait on its release".to_owned());
            }
            guarded("the agent's ready report", GUARD, reported).await??;
        }
    }
    root.cancel();
    wait_count(&probe.live, "live", 0, GUARD).await;
    guarded("the start", GUARD, start).await
}

/// Runs one start of the agent `SPAWNED` and cancels its root at `point`.
fn cancel_spawn_at(
    flavor: Flavor,
    startup: Startup,
    point: SpawnPoint,
) -> Result<Observed, String> {
    rt(flavor).block_on(async move {
        let (agent, held) = held_agent();
        let probe = held.probe.clone();
        let seen = match startup {
            Startup::Library => {
                let b_probe = Probe::new();
                let builder = Coalition::builder().agent("b", TestAgent::new(&b_probe, Then::Ok));
                let c = built(builder, GUARD).await?;
                let root = c.cancellation_token().clone();
                let start: StartupFuture<'_> = Box::pin(async {
                    match c.spawn_agent(SPAWNED, agent, ExitPolicy::Isolate).await {
                        Ok(_) => Seen::Ok,
                        Err(e) => seen_error(e),
                    }
                });
                let reported = async {
                    let a = handle_of(&c, SPAWNED)?;
                    let ready = |s: &AgentState| matches!(s, AgentState::Ready);
                    wait_state(&a, "Ready", ready, GUARD).await.map(|_| ())
                };
                let seen = cancel_start(start, &root, held, point, reported).await?;
                shut_down(&c, GUARD).await?;
                seen
            }
            Startup::Naive => {
                let root = CancellationToken::new();
                let tracker = TaskTracker::new();
                let (reported_tx, reported_rx) = oneshot::channel();
                let start: StartupFuture<'_> = Box::pin(async {
                    let spawned = SPAWNED.to_owned();
                    match naive_spawn(&root, &tracker, agent, reported_tx).await {
                        NaiveStart::Started => Seen::Ok,
                        NaiveStart::Cancelled => Seen::Cancelled(Some(spawned)),
                        NaiveStart::AgentDropped => Seen::AgentDropped(spawned),
                        NaiveStart::Setup => Seen::Setup(spawned),
                    }
                });
                let reported = async {
                    reported_rx
                        .await
                        .map_err(|_| "the naive start's task ended with no report".to_owned())
                };
                let seen = cancel_start(start, &root, held, point, reported).await?;
                tracker.close();
                guarded("the naive start's task", GUARD, tracker.wait()).await?;
                seen
            }
        };
        Ok(Observed {
            seen,
            live: probe.live(),
            entered_run: probe.entered_run(),
            entered_setup: probe.entered_setup(),
        })
    })
}

/// Every (flavor, point, run) of a start of one agent whose result differs from `want`.
fn spawn_mismatches(startup: Startup, points: &[SpawnPoint], want: &Observed) -> Vec<String> {
    let mut out = Vec::new();
    for flavor in [Flavor::CurrentThread, Flavor::MultiThread] {
        for &point in points {
            for run in 0..RUNS {
                match cancel_spawn_at(flavor, startup, point) {
                    Ok(got) if got == *want => {}
                    Ok(got) => out.push(format!(
                        "{flavor:?} {point:?} run={run}: {got:?}, want {want:?}"
                    )),
                    Err(e) => out.push(format!("{flavor:?} {point:?} run={run}: {e}")),
                }
            }
        }
    }
    out
}

#[test]
fn spawn_returns_cancelled_at_every_cancel_point() {
    let points = [SpawnPoint::DuringSetup, SpawnPoint::AfterReady];
    let want = Observed {
        seen: Seen::Cancelled(Some(SPAWNED.to_owned())),
        live: 0,
        entered_run: 0,
        entered_setup: 1,
    };
    let bad = spawn_mismatches(Startup::Library, &points, &want);
    assert!(bad.is_empty(), "{} mismatches: {bad:#?}", bad.len());
}

#[test]
fn naive_spawn_returns_agent_dropped_at_a_cancel_point() {
    let want = Observed {
        seen: Seen::AgentDropped(SPAWNED.to_owned()),
        live: 0,
        entered_run: 0,
        entered_setup: 1,
    };
    let bad = spawn_mismatches(Startup::Naive, &[SpawnPoint::DuringSetup], &want);
    assert!(bad.is_empty(), "{} mismatches: {bad:#?}", bad.len());
}

/// What a `spawn_agent` that ran in one `join!` with a `shutdown` gave.
#[derive(Clone, Copy, Debug)]
enum Raced {
    /// `ShuttingDown`, and the report does not hold the name.
    ShuttingDown,
    /// `Cancelled` with the name, and the report holds the name as `Cancelled`.
    Cancelled,
    /// `Ok`, and the report holds the name.
    Started,
}

/// Runs `join!(spawn_agent, shutdown)` once in a coalition of one built agent. `Err` when the
/// two results are none of the three of `Raced`, or when an agent is live after the `join!`.
fn race_shutdown(flavor: Flavor) -> Result<Raced, String> {
    rt(flavor).block_on(async {
        let probe = Probe::new();
        let builder = Coalition::builder().agent("b", TestAgent::new(&probe, Then::Ok));
        let c = built(builder, GUARD).await?;
        let agent = TestAgent::new(&probe, Then::Ok);
        let both = async {
            tokio::join!(
                c.spawn_agent(SPAWNED, agent, ExitPolicy::Isolate),
                c.shutdown()
            )
        };
        let (spawned, report) = guarded("the spawn and the shutdown", GUARD, both).await?;
        let live = probe.live();
        let names = c.agent_names();
        let report = report.map_err(|e| format!("shutdown returned {e:?}"))?;
        let reported = report.get(SPAWNED);
        let raced = match (&spawned, reported) {
            (Err(Error::ShuttingDown), None) => Some(Raced::ShuttingDown),
            (Err(Error::Cancelled { agent: Some(agent) }), Some(Exit::Cancelled))
                if agent == SPAWNED =>
            {
                Some(Raced::Cancelled)
            }
            (Ok(_), Some(_)) => Some(Raced::Started),
            _ => None,
        };
        match raced {
            Some(raced) if live == 0 && names.is_empty() => Ok(raced),
            _ => Err(format!(
                "spawn_agent = {:?} and the report holds {reported:?} for {SPAWNED:?}, with live \
                 = {live} and agent_names() = {names:?} after the shutdown; want one of \
                 (Err(ShuttingDown), None), (Err(Cancelled {{ agent: Some({SPAWNED:?}) }}), \
                 Some(Cancelled)) and (Ok, Some), with 0 and []",
                spawned.as_ref().map(AgentHandle::name)
            )),
        }
    })
}

#[test]
fn spawn_racing_shutdown_leaves_no_agent() {
    let mut bad = Vec::new();
    let mut gave = Vec::new();
    for flavor in [Flavor::CurrentThread, Flavor::MultiThread] {
        let mut raced = Vec::with_capacity(RUNS);
        for run in 0..RUNS {
            match race_shutdown(flavor) {
                Ok(r) => raced.push(r),
                Err(e) => bad.push(format!("{flavor:?} run={run}: {e}")),
            }
        }
        gave.push(format!("{flavor:?}: {raced:?}"));
    }
    assert!(
        bad.is_empty(),
        "{} mismatches: {bad:#?}; the other runs gave {gave:#?}",
        bad.len()
    );
}
