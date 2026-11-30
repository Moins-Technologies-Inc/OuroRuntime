//! R4-B2 regression test: sweeping `990..=1_002 us` pre-wait delay with 3 unwrapped
//! `spawn_blocking` threads + 1 `Exec::blocking` calling `nested.wait_timeout(60ms)` and
//! `Exec::run(..., 60ms)` completes `Ok` in `< 20ms` without stalling across the 1ms boundary.

use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

fn spin_for(dur: Duration) {
    let start = Instant::now();
    while start.elapsed() < dur {
        core::hint::spin_loop();
    }
}

#[test]
fn boundary_1ms_pre_wait_delay_does_not_stall() {
    let rt = init(AppInfo {
        name: "r4-b2-boundary",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply blocking_max=4");

    let ex = exec().expect("exec");

    let started = Arc::new(Barrier::new(4));
    let mut hold_txs = Vec::with_capacity(3);
    let mut unwrapped_jhs = Vec::with_capacity(3);

    for _ in 0..3 {
        let b = Arc::clone(&started);
        let (tx, rx) = mpsc::channel::<()>();
        hold_txs.push(tx);
        unwrapped_jhs.push(ex.tokio().spawn_blocking(move || {
            b.wait();
            let _res = rx.recv();
        }));
    }

    started.wait();

    let ex_outer = ex.clone();
    let outer = ex.blocking("r4_b2_outer", move || {
        // Sweep 990..=1_002 us at 200ns resolution to hit the sub-microsecond window
        // between the two `is_saturated()` checks around POOL_CAP_STEAL_AGE (1 ms).
        for delay_ns in (990_000..=1_002_000u64).step_by(200) {
            let nested = ex_outer.blocking("r4_b2_nested_wt", || 7usize);
            spin_for(Duration::from_nanos(delay_ns));
            let t0 = Instant::now();
            let res = nested.wait_timeout(Duration::from_millis(60));
            let elapsed = t0.elapsed();
            assert_eq!(
                res.expect("wait_timeout should complete Ok without stalling"),
                7
            );
            assert!(
                elapsed < Duration::from_millis(20),
                "wait_timeout stalled at delay_ns={delay_ns}: {elapsed:?}"
            );
        }

        for delay_ns in (990_000..=1_002_000u64).step_by(200) {
            let nested = ex_outer.blocking("r4_b2_nested_run", || 11usize);
            spin_for(Duration::from_nanos(delay_ns));
            let t0 = Instant::now();
            let res = ex_outer.run(async move { nested.await }, Duration::from_millis(60));
            let elapsed = t0.elapsed();
            let val = res
                .expect("Exec::run should complete Ok without stalling")
                .expect("nested blocking ok");
            assert_eq!(val, 11);
            assert!(
                elapsed < Duration::from_millis(20),
                "Exec::run stalled at delay_ns={delay_ns}: {elapsed:?}"
            );
        }
    });

    outer.wait().expect("outer job completed");

    for tx in hold_txs {
        let _sent = tx.send(());
    }
    ex.run(
        async move {
            for jh in unwrapped_jhs {
                jh.await.expect("unwrapped join");
            }
        },
        Duration::from_secs(2),
    )
    .expect("join unwrapped");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
