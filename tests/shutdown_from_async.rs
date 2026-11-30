//! Slice 1a test: Runtime::shutdown called from an Exec::async_spawn task (E227 / CORE-010:473).

use std::sync::mpsc;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn runtime_shutdown_from_async_task_returns_timed_out_without_deadlock() {
    let rt = init(AppInfo {
        name: "shut-async",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let (tx, rx) = mpsc::channel();
    let _job = ex.async_spawn("call_shutdown_async", async move {
        let report = rt.shutdown();
        tx.send(report).expect("send report");
    });

    let report = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("async-task shutdown must not deadlock");
    assert!(report.timed_out);
    assert!(report.live_jobs >= 1);
}
