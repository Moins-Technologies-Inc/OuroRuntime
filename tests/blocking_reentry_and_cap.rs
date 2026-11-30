//! B1 regression tests: blocking-pool re-entry deadlock and strict blocking_max thread cap.

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, exec, init};

fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .count()
}

#[test]
fn blocking_pool_reentry_and_max_threads_cap() {
    let rt = init(AppInfo {
        name: "b1-reentry",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let idle_threads = thread_count();
    let max_blocking = 64usize;

    // 1. Strict blocking_max cap: spawning 65 concurrent blocking jobs must never spawn > 64 pool threads.
    let started = Arc::new(Barrier::new(max_blocking + 1));
    let release = Arc::new(Barrier::new(max_blocking + 1));
    let mut cap_jobs = Vec::with_capacity(max_blocking + 1);
    for i in 0..=max_blocking {
        let s = Arc::clone(&started);
        let r = Arc::clone(&release);
        cap_jobs.push(ex.blocking("cap_probe", move || {
            if i < max_blocking {
                s.wait();
                r.wait();
            }
            i
        }));
    }
    started.wait();
    thread::sleep(Duration::from_millis(50));
    let peak_extra = thread_count().saturating_sub(idle_threads);
    release.wait();
    for j in cap_jobs {
        let _id = j.wait().expect("cap_probe job");
    }
    assert!(
        peak_extra <= max_blocking,
        "pool threads ({peak_extra}) exceeded blocking_max ({max_blocking})"
    );

    // 2. Nested re-entry: saturate all 64 slots with outer blocking jobs that call
    //    both `ex.blocking("inner", ..).wait()` and `ex.run(async { ex.blocking(..).await }, ..)`.
    let (done_tx, done_rx) = mpsc::channel();
    let ex_nest = ex.clone();
    thread::spawn(move || {
        let mut outer_jobs = Vec::with_capacity(max_blocking);
        for i in 0..max_blocking {
            let ex_c = ex_nest.clone();
            outer_jobs.push(ex_nest.blocking("outer_nested", move || {
                let a = ex_c
                    .blocking("inner_wait", move || i + 1)
                    .wait()
                    .expect("inner blocking wait");
                let ex_a = ex_c.clone();
                let b = ex_c
                    .run(
                        async move {
                            ex_a.blocking("inner_await", move || i + 2)
                                .await
                                .expect("inner blocking await")
                        },
                        Duration::from_secs(3),
                    )
                    .expect("inner run");
                a + b
            }));
        }
        let mut sum = 0usize;
        for j in outer_jobs {
            sum += j.wait().expect("outer_nested wait");
        }
        done_tx.send(sum).expect("send");
    });

    let t0 = Instant::now();
    let sum = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("nested blocking-pool re-entry deadlocked (> 5s)");
    let expected: usize = (0..max_blocking).map(|i| (i + 1) + (i + 2)).sum();
    assert_eq!(sum, expected);
    assert!(t0.elapsed() < Duration::from_secs(5));

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
