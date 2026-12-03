//! Hosts the Roc activity app (the `activity` platform).
//!
//! Every Activity call runs the app's entry point synchronously on a blocking thread, on its own
//! corosensei fiber and arena. The fiber exists so that a Roc `crash` can stop the call cleanly:
//! `roc_crashed` suspends the fiber, which is then discarded without unwinding, and the attempt
//! fails (Temporal retries it according to the Activity's retry policy).

use std::{
    cell::Cell,
    collections::HashMap,
    sync::{Arc, OnceLock},
    time::Duration,
};

use corosensei::{Coroutine, CoroutineResult, Yielder};
use futures_util::{FutureExt, future::BoxFuture};
use temporalio_common::{
    ActivityDefinition, data_converters::RawValue, protos::temporal::api::common::v1::Payload,
};
use temporalio_sdk::{
    ApplicationFailure,
    activities::{
        ActivityContext, ActivityDefinitions, ActivityError, ActivityImplementer, ExecutableActivity,
    },
};

use crate::abi::{Arena, RocStr, RocTryStr, live_allocations};

unsafe extern "C" {
    /// `provides { "roc_activity_run": ... }`: run Activity `name` on JSON input.
    fn roc_activity_run(name: RocStr, input: RocStr) -> RocTryStr;
    /// `provides { "roc_activity_names_json": ... }`: registered Activity names, as JSON.
    fn roc_activity_names_json() -> RocStr;
}

// ---------------------------------------------------------------- registration
//
// The SDK registers Activities by Rust type, not by runtime name. `RocActivity<N>` is a generic
// marker whose name is slot N of the list the Roc app exports, so Rust needs no code per Activity.

/// Most Activities one worker can register (one generic slot each).
pub const MAX_ACTIVITIES: usize = 64;

static NAMES: OnceLock<Vec<String>> = OnceLock::new();

/// Activity names registered by the linked Roc activity app (empty if there is none).
pub fn activity_names() -> &'static [String] {
    NAMES.get_or_init(|| {
        let json = unsafe { roc_activity_names_json() }.into_string();
        serde_json::from_str(&json).expect("roc_activity_names_json returns a JSON list of names")
    })
}

/// JSON text as a Temporal payload with `json/plain` encoding (the UI then shows real JSON).
pub fn json_payload(json: &str) -> RawValue {
    RawValue::new(vec![Payload {
        metadata: HashMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
        data: json.as_bytes().to_vec(),
        ..Default::default()
    }])
}

/// The JSON text of a payload (`null` if there is none).
pub fn payload_json(v: &RawValue) -> String {
    v.payloads
        .first()
        .filter(|p| !p.data.is_empty())
        .map(|p| String::from_utf8_lossy(&p.data).into_owned())
        .unwrap_or_else(|| "null".into())
}

pub struct RocActivity<const N: usize>;

impl<const N: usize> ActivityDefinition for RocActivity<N> {
    type Input = RawValue;
    type Output = RawValue;
    fn name(&self) -> &str {
        &activity_names()[N]
    }
}

impl<const N: usize> ExecutableActivity for RocActivity<N> {
    type Implementer = RocActivities;
    const REQUIRES_INSTANCE: bool = false;
    fn definition() -> Self {
        RocActivity
    }
    fn execute(
        _: Option<Arc<RocActivities>>,
        ctx: ActivityContext,
        input: RawValue,
    ) -> BoxFuture<'static, Result<RawValue, ActivityError>> {
        let name = activity_names()[N].as_str();
        let json = payload_json(&input);
        async move { run(ctx, name, json).await.map(|out| json_payload(&out)) }.boxed()
    }
}

/// Registers every Activity the Roc app implements.
pub struct RocActivities;

macro_rules! register_slots {
    ($defs:ident, $me:ident, $count:expr, $($n:literal)*) => {
        $( if $n < $count { $defs.register_activity::<RocActivity<$n>>($me.clone()); } )*
    };
}

impl ActivityImplementer for RocActivities {
    fn register_all(self: Arc<Self>, defs: &mut ActivityDefinitions) {
        let count = activity_names().len();
        assert!(count <= MAX_ACTIVITIES, "at most {MAX_ACTIVITIES} Activities per worker");
        register_slots!(defs, self, count,
            0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31
            32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63);
    }
}

// ---------------------------------------------------------------- running a call

struct CallCtx {
    ctx: ActivityContext,
    rt: tokio::runtime::Handle,
}

thread_local! {
    static CALL: Cell<*const CallCtx> = const { Cell::new(std::ptr::null()) };
    static CRASH_YIELDER: Cell<*const Yielder<(), String>> = const { Cell::new(std::ptr::null()) };
}

fn call_ctx() -> &'static CallCtx {
    let p = CALL.get();
    assert!(!p.is_null(), "Activity hosted function called outside an Activity");
    unsafe { &*p }
}

/// Called by `roc_crashed`: if a Roc Activity is running on this thread, suspend its fiber
/// (never resumed) and return true. Otherwise false.
pub(crate) fn crash_current(msg: String) -> bool {
    let y = CRASH_YIELDER.get();
    if y.is_null() {
        return false;
    }
    unsafe { &*y }.suspend(msg);
    unreachable!("a crashed Activity fiber was resumed");
}

async fn run(ctx: ActivityContext, name: &'static str, input: String) -> Result<String, ActivityError> {
    let rt = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || run_blocking(CallCtx { ctx, rt }, name, input))
        .await
        .map_err(|e| ActivityError::from(anyhow::anyhow!("Roc activity thread failed: {e}")))?
}

fn run_blocking(call: CallCtx, name: &'static str, input: String) -> Result<String, ActivityError> {
    crate::debug!("activity {name} start (attempt {})", call.ctx.info().attempt);
    let arena = Arena::new(format!("activity {name}"));
    CALL.set(&call);
    let mut fiber: Coroutine<(), String, Result<String, String>> = Coroutine::new(move |y, ()| {
        CRASH_YIELDER.set(y);
        let r = unsafe { roc_activity_run(RocStr::new(name), RocStr::new(&input)) }.into_result();
        CRASH_YIELDER.set(std::ptr::null());
        r
    });
    let outcome = {
        let _in = arena.enter();
        fiber.resume(())
    };
    CALL.set(std::ptr::null());
    let result = match outcome {
        CoroutineResult::Return(r) => {
            arena.finish(false);
            r.map_err(|e| {
                if call.ctx.is_cancelled() {
                    ActivityError::cancelled()
                } else {
                    ActivityError::application(ApplicationFailure::new(e))
                }
            })
        }
        CoroutineResult::Yield(crash) => {
            unsafe { fiber.force_reset() };
            arena.finish(true);
            crate::info!("activity {name} crashed: {crash}");
            Err(ActivityError::application(ApplicationFailure::new(format!(
                "Roc activity crashed: {crash}"
            ))))
        }
    };
    crate::debug!("activity {name} done; live Roc allocations: {}", live_allocations());
    result
}

// ---------------------------------------------------------------- hosted functions

#[unsafe(no_mangle)]
extern "C" fn roc_ta_log(msg: RocStr) {
    let msg = msg.into_string();
    let c = call_ctx();
    let info = c.ctx.info();
    crate::info!("[{} {}] {msg}", info.activity_type, info.workflow_id.as_deref().unwrap_or("-"));
}

#[unsafe(no_mangle)]
extern "C" fn roc_ta_sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

#[unsafe(no_mangle)]
extern "C" fn roc_ta_heartbeat(details: RocStr) {
    let details = details.into_string();
    let c = call_ctx();
    // Hosted functions are synchronous and this is a blocking thread, so block on the SDK call.
    let _ = c.rt.block_on(c.ctx.record_heartbeat(details));
}

#[unsafe(no_mangle)]
extern "C" fn roc_ta_is_cancelled() -> bool {
    call_ctx().ctx.is_cancelled()
}

#[unsafe(no_mangle)]
extern "C" fn roc_ta_attempt() -> u64 {
    call_ctx().ctx.info().attempt as u64
}
