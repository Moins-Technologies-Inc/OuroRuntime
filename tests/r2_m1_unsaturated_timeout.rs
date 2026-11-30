//! R2-M1 regression test: `Exec::run(pending(), 25ms)` on a pool thread returns
//! `Err(RunError::Timeout)` in < 50ms while < blocking_max pool threads are active and slow
//! blocking jobs are concurrently submitted.

use std::future::pending;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, RunError, exec, init};

#[test]
fn pool_thread_exec_run_timeout_not_hijacked_by_slow_blocking_when_unsaturated() {
    let rt = init(AppInfo {
        name: "r2-m1-timeout",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let start_barrier = Arc::new(Barrier::new(2));
    let b_probe = Arc::clone(&start_barrier);
    let ex_probe = ex.clone();

    let probe_job = ex.blocking("r2_m1_timeout_probe", move || {
        b_probe.wait();
        let t0 = Instant::now();
        let res = ex_probe.run(pending::<()>(), Duration::from_millis(25));
        (res, t0.elapsed())
    });

    // Submit 16 slow blocking jobs concurrently (< blocking_max = 64) right as the probe runs.
    start_barrier.wait();
    let mut slow_jobs = Vec::with_capacity(16);
    for _ in 0..16 {
        slow_jobs.push(ex.blocking("r2_m1_slow", || {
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
        "Exec::run(pending(), 25ms) took {elapsed:?} (>= 50ms); likely stole an unrelated slow blocking job"
    );

    for j in slow_jobs {
        j.wait().expect("slow job wait");
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
