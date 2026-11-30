//! R2-B1 regression test: RAII PoolWaiterGuard prevents stale waiter pollution and baton-passes
//! wakeups when 63 pool threads are parked and the 64th thread primes 130 async wakeups.

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn pool_waiter_guard_and_baton_pass_prevent_deadlock() {
    let rt = init(AppInfo {
        name: "r2-b1-waiters",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let parked_count = 63usize;
    let entered = Arc::new(Barrier::new(parked_count + 1));
    let mut release_txs = Vec::with_capacity(parked_count);
    let mut outer_jobs = Vec::with_capacity(parked_count);

    // Park 63 pool threads in `ex.run(async { rx.await; ex.blocking(..).await })`.
    for i in 0..parked_count {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        release_txs.push(tx);
        let b = Arc::clone(&entered);
        let ex_c = ex.clone();
        outer_jobs.push(ex.blocking("r2_b1_parked", move || {
            b.wait();
            let ex_a = ex_c.clone();
            ex_c.run(
                async move {
                    rx.await.expect("release signal");
                    ex_a.blocking("r2_b1_nested", move || i + 1)
                        .await
                        .expect("nested blocking")
                },
                Duration::from_secs(3),
            )
            .expect("outer run")
        }));
    }

    entered.wait();
    // Give the 63 threads a brief moment to enter `wait_future_with_stealing` and park.
    thread::sleep(Duration::from_millis(40));

    // On the 64th pool thread, prime 130 async wakeups before blocking on a channel.
    let (primed_tx, primed_rx) = mpsc::channel();
    let (hold_tx, hold_rx) = mpsc::channel::<()>();
    let ex_64 = ex.clone();
    let job_64 = ex.blocking("r2_b1_primer_64", move || {
        for _ in 0..130 {
            ex_64
                .run(
                    async {
                        tokio::task::yield_now().await;
                    },
                    Duration::from_secs(2),
                )
                .expect("prime wakeup");
        }
        primed_tx.send(()).expect("signal primed");
        hold_rx.recv().expect("hold release");
    });

    primed_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("64th thread primed 130 async wakeups");

    // Release all 63 parked threads so they submit 63 nested blocking jobs while slot 64 is held.
    let t0 = Instant::now();
    for tx in release_txs {
        tx.send(()).expect("send release");
    }

    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let mut sum = 0usize;
        for j in outer_jobs {
            sum += j.wait().expect("outer job wait");
        }
        done_tx.send(sum).expect("send sum");
    });

    let sum = done_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("all 63 nested blocking calls must complete in < 1s");
    let elapsed = t0.elapsed();
    let expected: usize = (1..=parked_count).sum();
    assert_eq!(sum, expected);
    assert!(
        elapsed < Duration::from_secs(1),
        "63 nested blocking calls took {elapsed:?} (>= 1s)"
    );

    hold_tx.send(()).expect("send hold release");
    job_64.wait().expect("64th thread wait");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
