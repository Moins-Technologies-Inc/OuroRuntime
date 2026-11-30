//! R3-B2(a) regression test: 1 unwrapped `ex.tokio().spawn_blocking` + 3 `Exec::blocking`
//! awaiting nested `ex.blocking` with `blocking_max = 4` complete in < 100ms without deadlock.

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

#[test]
fn unwrapped_spawn_blocking_plus_nested_exec_blocking_completes_under_100ms() {
    let rt = init(AppInfo {
        name: "r3-b2-unwrapped",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply blocking_max=4");

    let ex = exec().expect("exec");

    let started = Arc::new(Barrier::new(5));
    let (hold_tx, hold_rx) = mpsc::channel::<()>();

    // 1 unwrapped Tokio spawn_blocking occupying 1 of the 4 blocking-pool threads.
    let b_unwrapped = Arc::clone(&started);
    let unwrapped_jh = ex.tokio().spawn_blocking(move || {
        b_unwrapped.wait();
        hold_rx.recv().expect("release unwrapped");
    });

    // 3 Exec::blocking jobs awaiting nested Exec::blocking jobs.
    let mut outer_jobs = Vec::with_capacity(3);
    for i in 0..3usize {
        let b = Arc::clone(&started);
        let ex_c = ex.clone();
        outer_jobs.push(ex.blocking("r3_b2_outer", move || {
            b.wait();
            let ex_a = ex_c.clone();
            ex_c.run(
                async move {
                    ex_a.blocking("r3_b2_nested", move || i + 1)
                        .await
                        .expect("nested blocking")
                },
                Duration::from_secs(3),
            )
            .expect("outer run")
        }));
    }

    started.wait();
    let t0 = Instant::now();

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut sum = 0usize;
        for j in outer_jobs {
            sum += j.wait().expect("outer wait");
        }
        let _sent = done_tx.send(sum);
    });

    let sum_res = done_rx.recv_timeout(Duration::from_millis(500));
    let elapsed = t0.elapsed();

    hold_tx.send(()).expect("release unwrapped");
    ex.run(
        async move {
            unwrapped_jh.await.expect("unwrapped join");
        },
        Duration::from_secs(2),
    )
    .expect("join unwrapped");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);

    let sum = sum_res.expect("3 nested Exec::blocking jobs deadlocked (> 500ms)");
    assert_eq!(sum, 6);
    assert!(
        elapsed < Duration::from_millis(100),
        "nested Exec::blocking under unwrapped spawn_blocking took {elapsed:?} (>= 100ms)"
    );
}
