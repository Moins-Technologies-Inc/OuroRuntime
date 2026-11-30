//! Slice 1a integration tests for runtime-thread shutdown, grace window, and mid-wait shutdown.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, JobError, exec, init};

#[test]
fn mid_wait_shutdown_wakes_job_waiter_without_deadlock() {
    let rt = init(AppInfo {
        name: "reentry-shut",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let job = ex.async_spawn("hang", std::future::pending::<()>());
    let (tx, rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        let res = job.wait();
        drop(tx.send(res));
    });

    thread::sleep(Duration::from_millis(25));
    let report = rt.shutdown();
    assert!(!report.timed_out);

    let job_res = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("waiter woke");
    assert!(matches!(job_res, Err(JobError::ShuttingDown)));
    waiter.join().expect("waiter join");
}
