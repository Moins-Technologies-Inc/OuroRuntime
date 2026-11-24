//! Regression reproducer for B-F4, B-F7, B-F9 (I3, I4, I5):
//! - `Serial` batches in flight are counted in `ShutdownReport` (`timed_out`, `live_jobs`),
//! - `Serial::try_send` after `Runtime::shutdown` returns `Err(SendError::Gone)`,
//! - `async_spawn` and `blocking` after `Runtime::shutdown` yield `Err(JobError::ShuttingDown)`,
//! - `block_on_local` after `Runtime::shutdown` panics with an Ouro message (not Tokio internals).

use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::{
    AppInfo, AppKind, JobError, LogConfig, RuntimeConfig, SendError, exec, init, time,
};

struct Gate {
    open: Mutex<bool>,
    cv: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn wait(&self, timeout: Duration) -> bool {
        let mut g = self.open.lock().unwrap();
        let deadline = Instant::now() + timeout;
        while !*g {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (next, res) = self.cv.wait_timeout(g, rem).unwrap();
            g = next;
            if res.timed_out() {
                return *g;
            }
        }
        true
    }
}

#[test]
fn adv_05_serial_shutdown_tracking_and_post_shutdown_errors() {
    let rt = init(AppInfo {
        name: "adv_05",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let cfg: RuntimeConfig =
        toml_edit::de::from_str("shutdown_timeout_ms = 50\n").expect("parse config");
    rt.apply(&LogConfig::default(), &cfg).expect("apply");
    let ex = exec().expect("exec");

    let batch_started = Gate::new();
    let batch_release = Gate::new();
    let bs = Arc::clone(&batch_started);
    let br = Arc::clone(&batch_release);

    let stuck_serial = ex.serial(
        "adv05_stuck",
        NonZeroUsize::new(2).unwrap(),
        (),
        move |_, batch| {
            for _ in batch.drain() {
                bs.open();
                let _ = br.wait(Duration::from_secs(5));
            }
        },
    );
    let post_sd_serial = ex.serial(
        "adv05_post_sd",
        NonZeroUsize::new(2).unwrap(),
        (),
        |_, batch| {
            for _ in batch.drain() {}
        },
    );

    stuck_serial.try_send(1_u32).expect("trigger stuck batch");
    assert!(batch_started.wait(Duration::from_secs(2)));

    let report = rt.shutdown();
    batch_release.open();

    // B-F4 (part 1): in-flight Serial batch must be reflected in ShutdownReport.
    assert!(
        report.timed_out,
        "shutdown with stuck Serial batch must report timed_out=true, got {report:?}"
    );
    assert!(
        report.live_jobs >= 1,
        "shutdown with stuck Serial batch must report live_jobs >= 1, got {report:?}"
    );

    // B-F4 (part 2): Serial::try_send after shutdown must return Gone, not Ok/Full.
    assert_eq!(post_sd_serial.try_send(10_u32), Err(SendError::Gone(10)));
    assert_eq!(post_sd_serial.try_send(20_u32), Err(SendError::Gone(20)));

    // B-F7: async_spawn and blocking after shutdown must return JobError::ShuttingDown.
    let async_res = ex.async_spawn("after_sd_async", async { 1_u32 }).wait();
    assert!(
        matches!(async_res, Err(JobError::ShuttingDown)),
        "expected JobError::ShuttingDown for async_spawn after shutdown, got {async_res:?}"
    );
    let blk_res = ex.blocking("after_sd_blk", || 1_u32).wait();
    assert!(
        matches!(blk_res, Err(JobError::ShuttingDown)),
        "expected JobError::ShuttingDown for blocking after shutdown, got {blk_res:?}"
    );

    // B-F9: block_on_local after shutdown must panic with a clear Ouro message (never Tokio internals).
    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ex.block_on_local(async {
            let res = time::timeout(Duration::from_millis(10), std::future::pending::<()>()).await;
            assert!(res.is_err());
        });
    }));
    let payload = panic_res.expect_err("block_on_local after shutdown must panic");
    let msg = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        msg.contains("ouro_runtime::Exec::block_on_local called after shutdown"),
        "expected Ouro shutdown panic message, got: {msg:?}"
    );
}
