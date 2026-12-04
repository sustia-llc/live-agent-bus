//! Shared test helpers: an all-flavors macro, the probe counters, a configurable agent and a
//! naive start of one agent.

#![allow(dead_code, unused_macros)]

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use live_agent_bus::{
    Agent, AgentHandle, AgentState, Coalition, CoalitionBuilder, Context, Error, Exit,
    ShutdownReport,
};

/// The hang guard of a wait on a paused clock; it is longer than every grace a test sets.
pub const PAUSED_GUARD: Duration = Duration::from_secs(3600);
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// An idle time on a paused clock: 3 years of 365 days.
pub const LONG_IDLE: Duration = Duration::from_secs(3 * 365 * 86_400);

/// Advances the paused clock by `LONG_IDLE`; `Err` when the clock then reads another advance.
pub async fn idle_long() -> Result<(), String> {
    let start = tokio::time::Instant::now();
    tokio::time::advance(LONG_IDLE).await;
    let idle = start.elapsed();
    if idle == LONG_IDLE {
        Ok(())
    } else {
        Err(format!("the clock advanced {idle:?}, want {LONG_IDLE:?}"))
    }
}

/// The hang guard of a wait on a runtime whose clock is not paused.
pub const GUARD: Duration = Duration::from_secs(5);

/// The flavor a generated test module runs on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flavor {
    CurrentThread,
    MultiThread,
    MultiThreadOne,
    Local,
}

/// Fails unless the current runtime is the one `expected` names.
pub async fn check_flavor(expected: Flavor) {
    let handle = Handle::current();
    let seen = (handle.runtime_flavor(), handle.metrics().num_workers());
    let want = match expected {
        Flavor::CurrentThread | Flavor::Local => (RuntimeFlavor::CurrentThread, 1),
        Flavor::MultiThread => (RuntimeFlavor::MultiThread, 2),
        Flavor::MultiThreadOne => (RuntimeFlavor::MultiThread, 1),
    };
    assert_eq!(seen, want, "module {expected:?} ran on {seen:?}");
    if expected == Flavor::Local {
        let v = tokio::task::spawn_local(async { 7 })
            .await
            .expect("spawn_local task");
        assert_eq!(v, 7, "module Local: spawn_local returned {v}");
    }
}

/// Emits `mod $name { current_thread, multi_thread, multi_thread_one, local }`.
/// The body sees the module's flavor as `$flavor`.
macro_rules! on_all_flavors {
    ($name:ident, |$flavor:ident| $body:block) => {
        mod $name {
            use super::*;

            #[tokio::test(flavor = "current_thread")]
            async fn current_thread() {
                let $flavor = Flavor::CurrentThread;
                check_flavor($flavor).await;
                $body
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn multi_thread() {
                let $flavor = Flavor::MultiThread;
                check_flavor($flavor).await;
                $body
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
            async fn multi_thread_one() {
                let $flavor = Flavor::MultiThreadOne;
                check_flavor($flavor).await;
                $body
            }

            #[tokio::test(flavor = "local")]
            async fn local() {
                let $flavor = Flavor::Local;
                check_flavor($flavor).await;
                $body
            }
        }
    };
}

/// Counters the agents write: setups entered, runs entered, and agents alive.
#[derive(Clone)]
pub struct Probe {
    pub entered_setup: watch::Sender<usize>,
    pub entered_run: watch::Sender<usize>,
    pub live: watch::Sender<usize>,
}

impl Probe {
    pub fn new() -> Self {
        Self {
            entered_setup: watch::Sender::new(0),
            entered_run: watch::Sender::new(0),
            live: watch::Sender::new(0),
        }
    }

    pub fn entered_setup(&self) -> usize {
        *self.entered_setup.borrow()
    }

    pub fn entered_run(&self) -> usize {
        *self.entered_run.borrow()
    }

    pub fn live(&self) -> usize {
        *self.live.borrow()
    }
}

/// Waits until `counter` reads `want`, under a hang guard of `guard`.
pub async fn wait_count(counter: &watch::Sender<usize>, what: &str, want: usize, guard: Duration) {
    let mut rx = counter.subscribe();
    let waited = tokio::time::timeout(guard, async {
        rx.wait_for(|n| *n == want)
            .await
            .map(|_| ())
            .expect("probe sender alive");
    })
    .await;
    if waited.is_err() {
        panic!(
            "{what} = {} after {guard:?}, want {want}",
            *counter.borrow()
        );
    }
}

/// The error a test agent's setup returns.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TestError {
    #[error("x")]
    X,
}

/// What a test agent's setup does after it has entered and been released.
#[derive(Clone, Debug)]
pub enum Then {
    Ok,
    Err(TestError),
    Panic,
    Never,
    SleepThenOk(Duration),
}

/// The payload of a test agent's run panic.
#[derive(Clone, Copy, Debug)]
pub enum Payload {
    /// A `&'static str`: `RUN_PANIC`.
    Str,
    /// A `String`: "run of <agent name> panics".
    String,
    /// A `u32`.
    Other,
}

/// The `&str` payload of `Payload::Str`.
pub const RUN_PANIC: &str = "test agent run panics";

/// How a test agent's run ends: on the test's release under `run_then`, and once its token is
/// cancelled under `after_cancel`.
#[derive(Clone, Debug)]
pub enum RunThen {
    Ok,
    Err(TestError),
    Panic(Payload),
    /// The run cancels the agent's own token, then returns `Ok`.
    CancelOwnToken,
}

/// Ends a run of the agent of `ctx` as `then` names.
fn end_run(then: RunThen, ctx: &Context) -> Result<(), TestError> {
    match then {
        RunThen::Ok => Ok(()),
        RunThen::Err(e) => Err(e),
        RunThen::Panic(Payload::Str) => panic!("test agent run panics"),
        RunThen::Panic(Payload::String) => panic!("run of {} panics", ctx.name()),
        RunThen::Panic(Payload::Other) => std::panic::panic_any(7_u32),
        RunThen::CancelOwnToken => {
            ctx.token().cancel();
            Ok(())
        }
    }
}

/// A boxed `build` future that a test hands to an agent's setup.
pub type BuildFuture = Pin<Box<dyn Future<Output = Result<Coalition, Error>> + Send>>;

/// What a setup saw when it polled a handed-over `build` once.
pub enum Polled {
    /// `build` returned, with `live` read in the same poll.
    Returned(Result<Coalition, Error>, usize),
    /// `build` was pending; the test finishes it.
    Pending(BuildFuture),
}

/// A setup step: receive `build`, cancel `parent`, poll `build` once in the same poll, and
/// send what that poll returned on `polled`.
pub struct CancelAndPoll {
    pub parent: CancellationToken,
    pub build: oneshot::Receiver<BuildFuture>,
    pub polled: oneshot::Sender<Polled>,
}

/// An agent whose setup and run the test controls.
///
/// Setup increments `entered_setup`, sends on `entered` if set, waits on `release` if set
/// (forever if the release sender is dropped unsent), runs `cancel_and_poll` if set (waiting
/// forever if the build sender is dropped unsent), then follows `then`. Run increments
/// `entered_run` and sends on `run_started` if set. With `ignore_token` set, it then never
/// returns and never reads its token. With `run_then` set, it then waits for the
/// release or the token, whichever comes first, and on the release follows the `RunThen`. In
/// every other case it waits until its token is cancelled, then waits on `hold_after_cancel` if
/// set (until a send or the sender's drop), then follows `after_cancel` if set and returns `Ok`
/// otherwise.
/// Construction increments `live`; `Drop` decrements it.
pub struct TestAgent {
    probe: Probe,
    then: Then,
    entered: Option<oneshot::Sender<()>>,
    release: Option<oneshot::Receiver<()>>,
    cancel_and_poll: Option<CancelAndPoll>,
    run_started: Option<oneshot::Sender<()>>,
    run_then: Option<(oneshot::Receiver<()>, RunThen)>,
    ignore_token: bool,
    hold_after_cancel: Option<oneshot::Receiver<()>>,
    after_cancel: Option<RunThen>,
}

impl TestAgent {
    pub fn new(probe: &Probe, then: Then) -> Self {
        probe.live.send_modify(|n| *n += 1);
        Self {
            probe: probe.clone(),
            then,
            entered: None,
            release: None,
            cancel_and_poll: None,
            run_started: None,
            run_then: None,
            ignore_token: false,
            hold_after_cancel: None,
            after_cancel: None,
        }
    }

    pub fn ignore_token(mut self) -> Self {
        self.ignore_token = true;
        self
    }

    pub fn hold_after_cancel(mut self, finish: oneshot::Receiver<()>) -> Self {
        self.hold_after_cancel = Some(finish);
        self
    }

    pub fn after_cancel(mut self, then: RunThen) -> Self {
        self.after_cancel = Some(then);
        self
    }

    pub fn run_then(mut self, release: oneshot::Receiver<()>, then: RunThen) -> Self {
        self.run_then = Some((release, then));
        self
    }

    pub fn cancel_and_poll(mut self, step: CancelAndPoll) -> Self {
        self.cancel_and_poll = Some(step);
        self
    }

    pub fn entered(mut self, tx: oneshot::Sender<()>) -> Self {
        self.entered = Some(tx);
        self
    }

    pub fn release(mut self, rx: oneshot::Receiver<()>) -> Self {
        self.release = Some(rx);
        self
    }

    pub fn run_started(mut self, tx: oneshot::Sender<()>) -> Self {
        self.run_started = Some(tx);
        self
    }

    /// The setup body, callable without a `Context`.
    pub async fn setup_body(&mut self) -> Result<(), TestError> {
        self.probe.entered_setup.send_modify(|n| *n += 1);
        if let Some(tx) = self.entered.take() {
            // The test may have stopped listening; the entry count above still records it.
            let _ = tx.send(());
        }
        if let Some(rx) = self.release.take()
            && rx.await.is_err()
        {
            std::future::pending::<()>().await;
        }
        if let Some(CancelAndPoll {
            parent,
            build,
            polled,
        }) = self.cancel_and_poll.take()
        {
            let Ok(mut build) = build.await else {
                return std::future::pending().await;
            };
            parent.cancel();
            let report = match poll_fn(|cx| Poll::Ready(build.as_mut().poll(cx))).await {
                Poll::Ready(r) => Polled::Returned(r, self.probe.live()),
                Poll::Pending => Polled::Pending(build),
            };
            if polled.send(report).is_err() {
                panic!("the test stopped waiting for the polled build");
            }
        }
        match self.then.clone() {
            Then::Ok => Ok(()),
            Then::Err(e) => Err(e),
            Then::Panic => panic!("test agent setup panics"),
            Then::Never => std::future::pending().await,
            Then::SleepThenOk(d) => {
                tokio::time::sleep(d).await;
                Ok(())
            }
        }
    }
}

impl Drop for TestAgent {
    fn drop(&mut self) {
        self.probe.live.send_modify(|n| *n -= 1);
    }
}

impl Agent for TestAgent {
    type Error = TestError;

    async fn setup(&mut self, _ctx: &Context) -> Result<(), TestError> {
        self.setup_body().await
    }

    async fn run(mut self, ctx: Context) -> Result<(), TestError> {
        self.probe.entered_run.send_modify(|n| *n += 1);
        if let Some(tx) = self.run_started.take() {
            // The test may have stopped listening; the run count above still records it.
            let _ = tx.send(());
        }
        if self.ignore_token {
            std::future::pending::<()>().await;
        }
        if let Some((release, then)) = self.run_then.take() {
            let released = tokio::select! {
                biased;
                r = release => r.is_ok(),
                () = ctx.cancelled() => false,
            };
            if released {
                return end_run(then, &ctx);
            }
        }
        ctx.cancelled().await;
        if let Some(finish) = self.hold_after_cancel.take() {
            // A send and a dropped sender both let the run return.
            let _ = finish.await;
        }
        match self.after_cancel.take() {
            Some(then) => end_run(then, &ctx),
            None => Ok(()),
        }
    }
}

/// Polls `fut` once and reports whether it completed.
pub async fn poll_once<F: Future>(mut fut: Pin<&mut F>) -> bool {
    poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx).is_ready())).await
}

/// What `naive_spawn` returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NaiveStart {
    /// The setup returned `Ok`, `root` then read live, and the start gate was opened.
    Started,
    /// The setup returned `Ok` and `root` then read cancelled.
    Cancelled,
    /// The task ended with no setup result.
    AgentDropped,
    /// The setup returned an error.
    Setup,
}

/// A start of one agent written from public tokio pieces.
///
/// Its task runs on `tracker` under a child of `root`. The task races the agent's setup against
/// that token, sends the setup result, sends on `reported`, waits for the start gate or the
/// token, and after the gate for the token. The start awaits the setup result before it reads
/// `root`, and it holds no guard: a drop of its future cancels nothing.
pub async fn naive_spawn(
    root: &CancellationToken,
    tracker: &TaskTracker,
    mut agent: TestAgent,
    reported: oneshot::Sender<()>,
) -> NaiveStart {
    let token = root.child_token();
    let gate = CancellationToken::new();
    let opened = gate.clone();
    let (ready, ready_rx) = oneshot::channel();
    tracker.spawn(async move {
        let setup = tokio::select! {
            biased;
            () = token.cancelled() => return,
            r = agent.setup_body() => r,
        };
        let ready_ok = setup.is_ok();
        let sent = ready.send(setup).is_ok();
        // The test may not wait for the report.
        let _ = reported.send(());
        if !(ready_ok && sent) {
            return;
        }
        tokio::select! {
            biased;
            () = token.cancelled() => return,
            () = opened.cancelled() => {}
        }
        token.cancelled().await;
    });
    match ready_rx.await {
        Ok(Ok(())) if root.is_cancelled() => NaiveStart::Cancelled,
        Ok(Ok(())) => {
            gate.cancel();
            NaiveStart::Started
        }
        Ok(Err(_)) => NaiveStart::Setup,
        Err(_) => NaiveStart::AgentDropped,
    }
}

/// Waits until `handle` reads a state that `pred` accepts and returns it; `Err` says what was
/// read when `guard` passed or the state channel closed.
pub async fn wait_state(
    handle: &AgentHandle,
    what: &str,
    pred: impl FnMut(&AgentState) -> bool,
    guard: Duration,
) -> Result<AgentState, String> {
    let mut rx = handle.subscribe();
    let waited = tokio::time::timeout(guard, async {
        rx.wait_for(pred).await.map(|s| s.clone()).map_err(|_| ())
    })
    .await;
    let name = handle.name();
    match waited {
        Ok(Ok(state)) => Ok(state),
        Ok(Err(())) => Err(format!(
            "{name}: state channel closed at {:?}, want {what}",
            handle.state()
        )),
        Err(_) => Err(format!(
            "{name}: state = {:?} after {guard:?}, want {what}",
            handle.state()
        )),
    }
}

/// Waits until `handle` reads `Running`.
pub async fn wait_running(handle: &AgentHandle, guard: Duration) -> Result<(), String> {
    wait_state(
        handle,
        "Running",
        |s| matches!(s, AgentState::Running),
        guard,
    )
    .await
    .map(|_| ())
}

/// Waits until every sender of the agent's state has dropped: the agent's task has been joined
/// and the handling of its exit has finished.
pub async fn wait_joined(handle: &AgentHandle, guard: Duration) -> Result<(), String> {
    let mut rx = handle.subscribe();
    let waited = tokio::time::timeout(guard, async { while rx.changed().await.is_ok() {} }).await;
    waited.map_err(|_| {
        format!(
            "{}: state channel still open after {guard:?}; state = {:?}",
            handle.name(),
            handle.state()
        )
    })
}

/// The result of `handle.exited()`; `Err` when it does not return within `guard`.
pub async fn wait_exit(handle: &AgentHandle, guard: Duration) -> Result<Option<Exit>, String> {
    tokio::time::timeout(guard, handle.exited())
        .await
        .map_err(|_| {
            format!(
                "{}: exited() did not return within {guard:?}; state = {:?}",
                handle.name(),
                handle.state()
            )
        })
}

/// Waits until `token` is cancelled; `Err` when it is not within `guard`.
pub async fn wait_cancelled(token: &CancellationToken, guard: Duration) -> Result<(), String> {
    tokio::time::timeout(guard, token.cancelled())
        .await
        .map_err(|_| format!("token not cancelled after {guard:?}"))
}

/// The output of `fut`; `Err` when it does not complete within `guard`.
pub async fn guarded<T>(
    what: &str,
    guard: Duration,
    fut: impl Future<Output = T>,
) -> Result<T, String> {
    tokio::time::timeout(guard, fut)
        .await
        .map_err(|_| format!("{what} did not return within {guard:?}"))
}

/// The report of `c.shutdown()`; fails the test when `shutdown` returns an error.
pub async fn shutdown_ok(c: &Coalition) -> ShutdownReport {
    match c.shutdown().await {
        Ok(report) => report,
        Err(e) => panic!("shutdown returned {e:?}"),
    }
}

/// The report of `c.shutdown()`; `Err` when it does not return within `guard` or returns an
/// error.
pub async fn shut_down(c: &Coalition, guard: Duration) -> Result<ShutdownReport, String> {
    guarded("shutdown", guard, c.shutdown())
        .await?
        .map_err(|e| format!("shutdown returned {e:?}"))
}

/// The coalition `builder` builds; `Err` when `build` does not return within `guard` or returns
/// an error.
pub async fn built(builder: CoalitionBuilder, guard: Duration) -> Result<Coalition, String> {
    guarded("build", guard, builder.build())
        .await?
        .map_err(|e| format!("build returned {e:?}"))
}

/// The handle of the live agent `name`.
pub fn handle_of(c: &Coalition, name: &str) -> Result<AgentHandle, String> {
    c.agent(name)
        .ok_or_else(|| format!("agent({name:?}) = None, want a handle"))
}

/// The names and exits of `report`, in the report's order, as text.
pub fn exits_of(report: &ShutdownReport) -> Vec<String> {
    report
        .exits()
        .map(|(name, exit)| format!("{name}: {exit:?}"))
        .collect()
}

/// The error of a build the test expects to fail; a returned coalition is shut down first.
pub async fn expect_err(r: Result<Coalition, Error>, what: &str) -> Error {
    match r {
        Ok(c) => {
            shutdown_ok(&c).await;
            panic!("{what}: build returned Ok");
        }
        Err(e) => e,
    }
}

/// The coalition of a build the test expects to succeed.
pub fn expect_ok(r: Result<Coalition, Error>, what: &str) -> Coalition {
    match r {
        Ok(c) => c,
        Err(e) => panic!("{what}: build returned {e:?}"),
    }
}
