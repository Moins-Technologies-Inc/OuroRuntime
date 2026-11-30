//! R3-B2(b) regression test: `Exec::run(pending(), 25ms)` returns `Err(RunError::Timeout)` in
//! < 50ms immediately after a `blocking_max` burst while idle keepalive threads remain alive.

use std::future::pending;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RunError, RuntimeConfig, exec, init};

#[test]
fn exec_run_timeout_preserved_after_blocking_max_burst_with_idle_keepalive_threads() {
    let rt = init(AppInfo {
        name: "r3-b2-keepalive",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply blocking_max=4");

    let ex = exec().expect("exec");

    // 1. Trigger a full `blocking_max` (4) burst so all 4 pool threads spawn and stay alive
    //    as idle keepalive threads (`pool_threads == blocking_max`).
    let burst_barrier = Arc::new(Barrier::new(5));
    let mut burst_jobs = Vec::with_capacity(4);
    for _ in 0..4 {
        let b = Arc::clone(&burst_barrier);
        burst_jobs.push(ex.blocking("r3_b2_burst", move || {
            b.wait();
        }));
    }
    burst_barrier.wait();
    for j in burst_jobs {
        j.wait().expect("burst job wait");
    }

    // 2. Immediately run `Exec::run(pending(), 25ms)` on a pool thread while submitting slow
    //    blocking jobs (< blocking_max active). Must NOT steal slow jobs.
    let start_barrier = Arc::new(Barrier::new(2));
    let b_probe = Arc::clone(&start_barrier);
    let ex_probe = ex.clone();
    let probe_job = ex.blocking("r3_b2_probe", move || {
        b_probe.wait();
        let t0 = Instant::now();
        let res = ex_probe.run(pending::<()>(), Duration::from_millis(25));
        (res, t0.elapsed())
    });

    start_barrier.wait();
    let mut slow_jobs = Vec::with_capacity(2);
    for _ in 0..2 {
        slow_jobs.push(ex.blocking("r3_b2_slow", || {
            thread::sleep(Duration::from_millis(250));
        }));
    }

    let (res, elapsed) = probe_job.wait().expect("probe job wait");
    assert!(
        matches!(res, Err(RunError::Timeout)),
        "expected RunError::Timeout, got {res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(50),
        "Exec::run(pending(), 25ms) took {elapsed:?} (>= 50ms); idle keepalive threads regressed R2-M1"
    );

    for j in slow_jobs {
        j.wait().expect("slow job wait");
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
