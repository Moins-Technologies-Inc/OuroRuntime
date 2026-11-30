//! B2 regression test: queued unstarted blocking job wakes with ShuttingDown after rt.shutdown().

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, JobError, LogConfig, RuntimeConfig, exec, init};

#[test]
fn queued_unstarted_blocking_job_wakes_on_shutdown() {
    let rt = init(AppInfo {
        name: "b2-queued",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(50);
    rt.apply(&log_cfg, &rt_cfg).expect("apply");

    let ex = exec().expect("exec");
    let max_blocking = 64usize;
    let started = Arc::new(Barrier::new(max_blocking + 1));
    let release = Arc::new(Barrier::new(max_blocking + 1));

    let mut stuck = Vec::with_capacity(max_blocking);
    for _ in 0..max_blocking {
        let s = Arc::clone(&started);
        let r = Arc::clone(&release);
        stuck.push(ex.blocking("stuck", move || {
            s.wait();
            r.wait();
        }));
    }
    started.wait();

    let extra = ex.blocking("queued_extra", || 42u32);
    let (tx, rx) = mpsc::channel();
    let waiter = thread::spawn(move || {
        drop(tx.send(extra.wait()));
    });

    thread::sleep(Duration::from_millis(20));
    let report = rt.shutdown();
    assert!(report.timed_out);

    let res = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("queued unstarted blocking job hung past 1s after shutdown");
    assert!(
        matches!(res, Err(JobError::ShuttingDown)),
        "expected ShuttingDown, got {res:?}"
    );
    waiter.join().expect("waiter join");

    release.wait();
    for j in stuck {
        drop(j.wait());
    }
}
