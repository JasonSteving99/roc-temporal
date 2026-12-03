//! Hosts the Roc workflow app (the `workflow` platform).
//!
//! Each workflow run executes the Roc app on a corosensei fiber. `run` is a plain async driver
//! loop: resume the fiber; the Roc code runs until it calls a hosted function, which suspends
//! with a `Cmd`; the driver performs it (for awaits, `.await`s the SDK future outside the fiber)
//! and resumes the fiber with the result. Temporal history makes this replay-safe: after a worker
//! restart or cache eviction the program simply runs again and earlier awaits resolve from
//! history.

use std::{
    any::Any,
    cell::Cell,
    collections::{BTreeMap, HashMap},
    pin::Pin,
    sync::OnceLock,
    task::{Context, Poll},
    time::Duration,
};

use corosensei::{Coroutine, CoroutineResult, Yielder};
use futures_util::{FutureExt, future::LocalBoxFuture};
use serde::Deserialize;
use temporalio_common::{
    ActivityCloseTimeouts, RetryPolicy, UntypedActivity, WorkflowDefinition, data_converters::RawValue,
};
use temporalio_sdk::{
    ActivityCancellationType, ActivityExecutionError, ActivityOptions, ApplicationFailure,
    CancellableFuture, TimerResult, WorkerOptions, WorkflowContext, WorkflowContextView,
    WorkflowTermination,
};
use temporalio_workflow::{
    workflow_interceptors::WorkflowOutputValue,
    workflows::{WorkflowDefinitionDescriptor, WorkflowError, WorkflowImplementation},
};

use crate::{
    abi::{Arena, RocListU64, RocStr, RocTryStr, bytes_to_string, live_allocations},
    activity::{activity_names, json_payload, payload_json},
};

unsafe extern "C" {
    /// `provides { "roc_workflow_run": ... }`: run workflow `name` on JSON input.
    fn roc_workflow_run(name: RocStr, input: RocStr) -> RocTryStr;
    /// `provides { "roc_workflow_names_json": ... }`: registered workflow names, as JSON.
    fn roc_workflow_names_json() -> RocStr;
}

// ---------------------------------------------------------------- registration
//
// Like Activities, workflows are registered by Rust type. `RocWorkflow<N>` is slot N of the list
// of workflow names the Roc app exports.

/// Most workflow types one worker can register (one generic slot each).
pub const MAX_WORKFLOWS: usize = 64;

static NAMES: OnceLock<Vec<String>> = OnceLock::new();

/// Workflow type names registered by the linked Roc workflow app (empty if there is none).
pub fn workflow_names() -> &'static [String] {
    NAMES.get_or_init(|| {
        let json = unsafe { roc_workflow_names_json() }.into_string();
        serde_json::from_str(&json).expect("roc_workflow_names_json returns a JSON list of names")
    })
}

pub struct RocWorkflow<const N: usize>;

impl<const N: usize> WorkflowDefinition for RocWorkflow<N> {
    type Input = RawValue;
    type Output = RawValue;
    fn name(&self) -> &str {
        &workflow_names()[N]
    }
}

fn unsupported(what: &str, name: &str) -> WorkflowError {
    WorkflowError::Execution(format!("{what} {name:?}: not supported by roc-temporal yet").into())
}

impl<const N: usize> WorkflowImplementation for RocWorkflow<N> {
    type Run = Self;
    const HAS_INIT: bool = false;
    const INIT_TAKES_INPUT: bool = false;

    fn name() -> &'static str {
        &workflow_names()[N]
    }

    fn definition() -> WorkflowDefinitionDescriptor {
        WorkflowDefinitionDescriptor {
            workflow_type: <Self as WorkflowImplementation>::name().to_string(),
            has_init: false,
            init_takes_input: false,
            signals: vec![],
            queries: vec![],
            updates: vec![],
        }
    }

    fn init(_ctx: WorkflowContextView, _input: Option<RawValue>) -> Self {
        RocWorkflow
    }

    fn run(
        ctx: WorkflowContext<Self>,
        input: Option<RawValue>,
    ) -> LocalBoxFuture<'static, Result<Box<dyn WorkflowOutputValue>, WorkflowTermination>> {
        let json = input.as_ref().map(payload_json).unwrap_or_else(|| "null".into());
        async move {
            let out = drive(&ctx, <Self as WorkflowImplementation>::name(), json).await?;
            Ok(Box::new(json_payload(&out)) as Box<dyn WorkflowOutputValue>)
        }
        .boxed_local()
    }

    fn dispatch_signal(
        _ctx: WorkflowContext<Self>,
        name: &str,
        _input: Box<dyn Any>,
    ) -> LocalBoxFuture<'static, Result<(), WorkflowError>> {
        let e = unsupported("signal", name);
        async move { Err(e) }.boxed_local()
    }

    fn dispatch_query(
        &self,
        _ctx: WorkflowContextView,
        name: &str,
        _input: Box<dyn Any>,
    ) -> Result<Box<dyn WorkflowOutputValue>, WorkflowError> {
        Err(unsupported("query", name))
    }

    fn dispatch_update(
        _ctx: WorkflowContext<Self>,
        name: &str,
        _input: Box<dyn Any>,
    ) -> LocalBoxFuture<'static, Result<Box<dyn WorkflowOutputValue>, WorkflowError>> {
        let e = unsupported("update", name);
        async move { Err(e) }.boxed_local()
    }

    fn validate_update(
        &self,
        _ctx: WorkflowContextView,
        name: &str,
        _input: Box<dyn Any>,
    ) -> Result<(), WorkflowError> {
        Err(unsupported("update", name))
    }
}

macro_rules! register_slots {
    ($opts:ident, $count:expr, $($n:literal)*) => {
        $( if $n < $count { $opts.register_workflow::<RocWorkflow<$n>>()?; } )*
    };
}

/// Register every workflow the Roc app defines.
pub fn register_all(opts: &mut WorkerOptions) -> anyhow::Result<()> {
    let count = workflow_names().len();
    anyhow::ensure!(count <= MAX_WORKFLOWS, "at most {MAX_WORKFLOWS} workflow types per worker");
    register_slots!(opts, count,
        0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31
        32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63);
    Ok(())
}

// ---------------------------------------------------------------- guest <-> host protocol

type HandleId = u64;

/// What the Roc app asks the host to do.
enum Cmd {
    StartActivity { name: String, input: String, options: String },
    StartTimer(Duration),
    Await(HandleId),
    AwaitAny(Vec<HandleId>),
    Log(String),
    /// Roc `crash`. The fiber is never resumed after this.
    Crashed(String),
}

/// What the host hands back when it resumes the app.
enum Resp {
    Start,
    Unit,
    Handle(HandleId),
    Value(Result<String, String>),
}

thread_local! {
    /// Yielder of the workflow fiber running on this thread. Other workflows' fibers can run on
    /// the same thread between a suspend and its resume, so each hosted call restores its own.
    static YIELDER: Cell<*const Yielder<Resp, Cmd>> = const { Cell::new(std::ptr::null()) };
}

fn call(cmd: Cmd) -> Resp {
    let y = YIELDER.get();
    assert!(!y.is_null(), "Roc workflow hosted function called outside a workflow fiber");
    let resp = unsafe { &*y }.suspend(cmd);
    YIELDER.set(y);
    resp
}

// ---------------------------------------------------------------- outstanding operations

/// An Activity or timer started by the Roc app. Keeps the SDK future's `cancel()`.
enum Op<'a> {
    Activity(Pin<Box<dyn CancellableFuture<Output = Result<RawValue, ActivityExecutionError>> + 'a>>),
    Timer(Pin<Box<dyn CancellableFuture<Output = TimerResult> + 'a>>),
    Failed(Option<String>),
}

impl Op<'_> {
    fn poll_result(&mut self, cx: &mut Context<'_>) -> Poll<Result<String, String>> {
        match self {
            Op::Activity(f) => f.as_mut().poll(cx).map(|r| r.map(|v| payload_json(&v)).map_err(|e| e.to_string())),
            Op::Timer(f) => f.as_mut().poll(cx).map(|r| match r {
                TimerResult::Fired => Ok("null".to_string()),
                TimerResult::Cancelled => Err("timer cancelled".to_string()),
            }),
            Op::Failed(m) => Poll::Ready(Err(m.take().unwrap_or_default())),
        }
    }
    async fn result(mut self) -> Result<String, String> {
        std::future::poll_fn(|cx| self.poll_result(cx)).await
    }
    fn cancel(&self) {
        match self {
            Op::Activity(f) => f.cancel(),
            Op::Timer(f) => f.cancel(),
            Op::Failed(_) => {}
        }
    }
}

/// When a workflow ends (return, failure or crash), nothing it started may keep running: cancel
/// every unawaited handle, in handle order (deterministic on replay), and wait for each
/// cancellation, so the history shows them closed before the workflow closes.
async fn cancel_unawaited(handles: &mut BTreeMap<HandleId, Op<'_>>) {
    for op in handles.values() {
        op.cancel();
    }
    while let Some((id, op)) = handles.pop_first() {
        let r = op.result().await;
        crate::debug!("cancelled unawaited handle {id}: {r:?}");
    }
}

/// Owns the Roc fiber and its arena. Dropped while suspended (cache eviction, crash), the Roc
/// stack is discarded without unwinding (Roc emits no cleanup code) and the arena frees every
/// allocation the run still held.
struct FiberGuard {
    fiber: Option<Coroutine<Resp, Cmd, Result<String, String>>>,
    arena: Option<Arena>,
}

impl FiberGuard {
    /// Normal completion: anything left in the arena is a real leak and is reported.
    fn finish(mut self) {
        drop(self.fiber.take());
        self.arena.take().unwrap().finish(false);
    }
}

impl Drop for FiberGuard {
    fn drop(&mut self) {
        if let Some(mut f) = self.fiber.take() {
            if !f.done() {
                unsafe { f.force_reset() };
            }
        }
        if let Some(a) = self.arena.take() {
            a.finish(true);
        }
    }
}

// ---------------------------------------------------------------- Activity options

/// `Workflow.ActivityOptions` from the platform, as JSON. 0 means "not set".
#[derive(Deserialize)]
struct RocActivityOptions {
    start_to_close_secs: u64,
    schedule_to_close_secs: u64,
    heartbeat_secs: u64,
    max_attempts: u64,
}

fn activity_options(json: &str) -> Result<ActivityOptions, String> {
    let o: RocActivityOptions = serde_json::from_str(json).map_err(|e| format!("bad Activity options {json}: {e}"))?;
    let secs = Duration::from_secs;
    let builder = match (o.start_to_close_secs, o.schedule_to_close_secs) {
        (0, 0) => ActivityOptions::with_start_to_close_timeout(secs(60)),
        (s, 0) => ActivityOptions::with_start_to_close_timeout(secs(s)),
        (0, s) => ActivityOptions::with_schedule_to_close_timeout(secs(s)),
        (a, b) => ActivityOptions::with_close_timeouts(ActivityCloseTimeouts::ScheduleAndStartToClose {
            schedule_to_close: secs(b),
            start_to_close: secs(a),
        }),
    };
    let mut opts = builder
        // When a workflow ends, its unawaited Activities are cancelled and waited for.
        .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
        .build();
    if o.heartbeat_secs > 0 {
        opts.heartbeat_timeout = Some(secs(o.heartbeat_secs));
    }
    if o.max_attempts > 0 {
        opts.retry_policy = Some(RetryPolicy::builder().maximum_attempts(o.max_attempts as u32).build());
    }
    Ok(opts)
}

// ---------------------------------------------------------------- the driver

thread_local! { static RUNS: Cell<u64> = const { Cell::new(0) }; }

async fn drive<W>(ctx: &WorkflowContext<W>, name: &'static str, input: String) -> Result<String, WorkflowTermination> {
    let run_no = RUNS.with(|r| {
        r.set(r.get() + 1);
        r.get()
    });
    let wf_id = ctx.workflow_id().to_string();
    crate::debug!("workflow {name} {wf_id}: fiber #{run_no} start (replaying={})", ctx.is_replaying());

    let mut guard = FiberGuard {
        fiber: Some(Coroutine::new(move |y: &Yielder<Resp, Cmd>, _: Resp| {
            YIELDER.set(y);
            let r = unsafe { roc_workflow_run(RocStr::new(name), RocStr::new(&input)) }.into_result();
            YIELDER.set(std::ptr::null());
            r
        })),
        arena: Some(Arena::new(format!("workflow {name} {wf_id}"))),
    };

    // Handle IDs come from a per-run counter, so they are identical on replay. BTreeMap, not
    // HashMap: anything that iterates handles must do so in a deterministic order.
    let mut next_id: HandleId = 1;
    let mut handles: BTreeMap<HandleId, Op<'_>> = BTreeMap::new();
    // Results already taken by await_any, waiting for the app's follow-up await.
    let mut ready: HashMap<HandleId, Result<String, String>> = HashMap::new();
    let mut resp = Resp::Start;

    loop {
        let step = {
            let _in = guard.arena.as_ref().unwrap().enter();
            guard.fiber.as_mut().unwrap().resume(resp)
        };
        let cmd = match step {
            CoroutineResult::Yield(cmd) => cmd,
            // The Roc entry point returned: Ok(JSON output) or Err(failure message).
            CoroutineResult::Return(result) => {
                guard.finish();
                cancel_unawaited(&mut handles).await;
                crate::debug!("workflow {name} {wf_id}: done; live Roc allocations: {}", live_allocations());
                return result.map_err(|msg| WorkflowTermination::failed_application(ApplicationFailure::new(msg)));
            }
        };
        resp = match cmd {
            Cmd::StartActivity { name: act, input, options } => {
                let op = if !activity_names().is_empty() && !activity_names().contains(&act) {
                    Op::Failed(Some(format!("activity {act} is not implemented by the linked Roc activity app")))
                } else {
                    match activity_options(&options) {
                        Ok(opts) => Op::Activity(Box::pin(ctx.execute_activity(
                            UntypedActivity::new(act),
                            json_payload(&input),
                            opts,
                        ))),
                        Err(e) => Op::Failed(Some(e)),
                    }
                };
                let id = next_id;
                next_id += 1;
                handles.insert(id, op);
                Resp::Handle(id)
            }
            Cmd::StartTimer(d) => {
                let id = next_id;
                next_id += 1;
                handles.insert(id, Op::Timer(Box::pin(ctx.timer(d))));
                Resp::Handle(id)
            }
            Cmd::Await(h) => {
                if let Some(v) = ready.remove(&h) {
                    Resp::Value(v)
                } else if let Some(op) = handles.remove(&h) {
                    Resp::Value(op.result().await)
                } else {
                    Resp::Value(Err(format!("handle {h} was already awaited or does not exist")))
                }
            }
            Cmd::AwaitAny(hs) => {
                // Poll in the app's list order so same-activation ties replay identically.
                let ids: Vec<_> = hs.into_iter().filter(|h| handles.contains_key(h) || ready.contains_key(h)).collect();
                if let Some(h) = ids.iter().find(|h| ready.contains_key(h)) {
                    Resp::Handle(*h)
                } else if ids.is_empty() {
                    Resp::Handle(0) // the follow-up await(0) gives a clean Err
                } else {
                    let (winner, v) = std::future::poll_fn(|cx| {
                        for &h in &ids {
                            if let Poll::Ready(v) = handles.get_mut(&h).unwrap().poll_result(cx) {
                                return Poll::Ready((h, v));
                            }
                        }
                        Poll::Pending
                    })
                    .await;
                    handles.remove(&winner);
                    ready.insert(winner, v);
                    Resp::Handle(winner)
                }
            }
            Cmd::Log(msg) => {
                if !ctx.is_replaying() {
                    crate::info!("[{name} {wf_id}] {msg}");
                }
                Resp::Unit
            }
            Cmd::Crashed(msg) => {
                // A crash fails the workflow, not just the task: retrying deterministic code
                // would crash again forever.
                crate::info!("[{name} {wf_id}] Roc crashed: {msg}");
                drop(guard);
                cancel_unawaited(&mut handles).await;
                return Err(WorkflowTermination::failed_application(ApplicationFailure::new(format!(
                    "Roc workflow crashed: {msg}"
                ))));
            }
        };
    }
}

// ---------------------------------------------------------------- hosted functions

#[unsafe(no_mangle)]
extern "C" fn roc_tw_start_activity(name: RocStr, input: RocStr, options: RocStr) -> u64 {
    let cmd = Cmd::StartActivity { name: name.into_string(), input: input.into_string(), options: options.into_string() };
    match call(cmd) {
        Resp::Handle(h) => h,
        _ => unreachable!(),
    }
}

#[unsafe(no_mangle)]
extern "C" fn roc_tw_start_timer(secs: u64) -> u64 {
    match call(Cmd::StartTimer(Duration::from_secs(secs))) {
        Resp::Handle(h) => h,
        _ => unreachable!(),
    }
}

#[unsafe(no_mangle)]
extern "C" fn roc_tw_await(handle: u64) -> RocTryStr {
    match call(Cmd::Await(handle)) {
        Resp::Value(v) => RocTryStr::from_result(v),
        _ => unreachable!(),
    }
}

#[unsafe(no_mangle)]
extern "C" fn roc_tw_await_any(handles: RocListU64) -> u64 {
    let hs = handles.to_vec();
    drop(handles);
    match call(Cmd::AwaitAny(hs)) {
        Resp::Handle(h) => h,
        _ => unreachable!(),
    }
}

#[unsafe(no_mangle)]
extern "C" fn roc_tw_log(msg: RocStr) {
    call(Cmd::Log(msg.into_string()));
}

/// Shared by both Roc apps: an Activity crash fails that attempt; a workflow crash fails the
/// workflow. Never returns.
#[unsafe(no_mangle)]
extern "C" fn roc_crashed(b: *const u8, n: usize) {
    let msg = bytes_to_string(b, n);
    if crate::activity::crash_current(msg.clone()) {
        unreachable!();
    }
    if YIELDER.get().is_null() {
        eprintln!("roc-temporal: Roc crashed outside a workflow or Activity: {msg}");
        std::process::abort();
    }
    call(Cmd::Crashed(msg));
    std::process::abort();
}
