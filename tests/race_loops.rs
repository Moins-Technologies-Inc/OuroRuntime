//! Slice 1a test: 1000 spawns without thread growth + admission-vs-shutdown race under 5s watchdog.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, ExecError, exec, init};

fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .count()
}

#[test]
fn thousand_spawns_and_admission_vs_shutdown_race() {
    let rt = init(AppInfo {
        name: "race-loops",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let baseline_threads = thread_count();
    let mut jobs = Vec::with_capacity(1_000);
    for i in 0..1_000u32 {
        jobs.push(ex.async_spawn("burst", async move { i }));
    }
    let mut sum = 0u64;
    for j in jobs {
        sum += u64::from(j.wait().expect("burst job"));
    }
    assert_eq!(sum, (0..1_000u64).sum::<u64>());
    assert_eq!(
        thread_count(),
        baseline_threads,
        "1000 async spawns must not grow thread count"
    );

    // Race concurrent exec() + async_spawn + blocking + run against shutdown()
    let (done_tx, done_rx) = mpsc::channel();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let ex_c = ex.clone();
        workers.push(thread::spawn(move || {
            for _ in 0..50 {
                match exec() {
                    Ok(e) => {
                        drop(e.async_spawn("r", async { 1u8 }).wait());
                    }
                    Err(ExecError::ShuttingDown) => break,
                    Err(other) => panic!("unexpected exec error: {other}"),
                }
                drop(ex_c.blocking("rb", || 2u8).wait());
                drop(ex_c.run(async { 3u8 }, Duration::from_millis(20)));
            }
        }));
    }

    thread::spawn(move || {
        thread::sleep(Duration::from_millis(5));
        let report = rt.shutdown();
        done_tx.send(report).expect("done send");
    });

    let _report = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("shutdown completed within 5s watchdog");
    for w in workers {
        w.join().expect("worker joined");
    }
}
