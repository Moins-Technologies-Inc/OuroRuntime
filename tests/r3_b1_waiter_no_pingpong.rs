//! R3-B1 regression test: parked pool threads do not spin/ping-pong in `pool_waiters` after
//! a saturation spike and stolen task.

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

fn total_process_ctxt_switches() -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir("/proc/self/task") else {
        return 0;
    };
    for entry in entries.flatten() {
        let status_path = entry.path().join("status");
        let Ok(contents) = std::fs::read_to_string(status_path) else {
            continue;
        };
        for line in contents.lines() {
            if let Some(rest) = line
                .strip_prefix("voluntary_ctxt_switches:")
                .or_else(|| line.strip_prefix("nonvoluntary_ctxt_switches:"))
                && let Ok(val) = rest.trim().parse::<u64>()
            {
                total = total.saturating_add(val);
            }
        }
    }
    total
}

#[test]
fn parked_pool_waiters_do_not_pingpong_after_stolen_task() {
    let rt = init(AppInfo {
        name: "r3-b1-no-pingpong",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply blocking_max=4");

    let ex = exec().expect("exec");

    let parked_count = 3usize;
    let entered = Arc::new(Barrier::new(parked_count + 1));
    let mut release_txs = Vec::with_capacity(parked_count);
    let mut parked_jobs = Vec::with_capacity(parked_count);

    for _ in 0..parked_count {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        release_txs.push(tx);
        let b = Arc::clone(&entered);
        let ex_c = ex.clone();
        parked_jobs.push(ex.blocking("r3_b1_parked", move || {
            b.wait();
            ex_c.run(
                async move {
                    rx.await.expect("release parked waiter");
                },
                Duration::from_secs(10),
            )
            .expect("parked run");
        }));
    }

    entered.wait();
    thread::sleep(Duration::from_millis(30));

    // Occupy the 4th pool thread so the pool is saturated while the 3 waiters are parked.
    let (hold_ready_tx, hold_ready_rx) = mpsc::channel();
    let (hold_release_tx, hold_release_rx) = mpsc::channel::<()>();
    let holder = ex.blocking("r3_b1_holder_4", move || {
        hold_ready_tx.send(()).expect("holder ready");
        hold_release_rx.recv().expect("holder release");
    });
    hold_ready_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("4th pool thread started");

    // Run a saturation spike of fast blocking tasks so parked waiters steal and re-park.
    for i in 0..32usize {
        let j = ex.blocking("r3_b1_stolen", move || i + 1);
        assert_eq!(j.wait().expect("stolen task completed"), i + 1);
    }

    // Measure while holder is still held (after spike), then after releasing holder.
    thread::sleep(Duration::from_millis(30));
    let before = total_process_ctxt_switches();
    thread::sleep(Duration::from_millis(300));
    let after = total_process_ctxt_switches();
    let delta = after.saturating_sub(before);

    hold_release_tx.send(()).expect("release holder");
    holder.wait().expect("holder wait");

    for tx in release_txs {
        tx.send(()).expect("release parked");
    }
    for j in parked_jobs {
        j.wait().expect("parked job wait");
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);

    assert!(
        delta < 20,
        "idle parked pool waiters caused {delta} context switches over 300ms (expected < 20)"
    );
}
