//! M5 test: blocking pool scales back to idle thread count after keepalive_ms.

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .count()
}

#[test]
fn blocking_pool_scales_to_zero_after_keepalive_ms() {
    let rt = init(AppInfo {
        name: "m5-keepalive",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_keepalive_ms(100);
    rt.apply(&log_cfg, &rt_cfg).expect("apply keepalive_ms=100");

    let ex = exec().expect("exec");
    let idle_threads = thread_count();

    let n = 4usize;
    let barrier = Arc::new(Barrier::new(n + 1));
    let mut jobs = Vec::with_capacity(n);
    for _ in 0..n {
        let b = Arc::clone(&barrier);
        jobs.push(ex.blocking("scale_probe", move || {
            b.wait();
        }));
    }
    barrier.wait();
    for j in jobs {
        j.wait().expect("scale_probe wait");
    }

    // Pool threads must exit within keepalive_ms (100ms) + generous 1.5s margin.
    let deadline = Instant::now() + Duration::from_millis(1_500);
    while thread_count() > idle_threads && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(25));
    }
    assert_eq!(
        thread_count(),
        idle_threads,
        "blocking pool threads did not scale back to idle ({idle_threads}) after keepalive_ms"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
