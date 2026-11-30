//! Slice 1a test: panic hook, debug slow-poll watchdog, and unwrapped tokio().spawn R10.

use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init, on_async_worker};

#[test]
fn panic_hook_slow_poll_watchdog_and_unwrapped_spawn() {
    let rt = init(AppInfo {
        name: "panic-wd",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_slow_poll_warn_ms(1);
    rt.apply(&log_cfg, &rt_cfg).expect("apply");

    // 1. Panic on a separate thread exercises the installed panic hook without aborting
    let h = thread::Builder::new()
        .name("panic-probe".to_owned())
        .spawn(|| {
            panic!("expected panic hook probe");
        })
        .expect("spawn");
    assert!(h.join().is_err());

    // 2. Slow poll exercises debug watchdog
    let ex = exec().expect("exec");
    ex.async_spawn("slow_poll", async {
        thread::sleep(Duration::from_millis(3));
    })
    .wait()
    .expect("slow poll completed");

    // 3. Unwrapped Exec::tokio().spawn runs on ouro-async and sees on_async_worker() == true
    let unwrapped_flag = ex
        .run(
            {
                let handle = ex.tokio().clone();
                async move {
                    handle
                        .spawn(async { on_async_worker() })
                        .await
                        .expect("join")
                }
            },
            Duration::from_secs(2),
        )
        .expect("run");
    assert!(
        unwrapped_flag,
        "ouro-async sets ASYNC_WORKER on thread start"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
