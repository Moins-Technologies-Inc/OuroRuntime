//! Slice 1a test: Runtime::shutdown called from inside Exec::block_on_local (incl. fut::drop via BOL_DEPTH).

use std::sync::mpsc;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn runtime_shutdown_from_block_on_local_returns_timed_out_without_deadlock() {
    let rt = init(AppInfo {
        name: "shut-bol",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let report = ex.block_on_local(async move { rt.shutdown() });
        tx.send(report).expect("send report");
    });

    let report = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("block_on_local shutdown must not deadlock");
    assert!(report.timed_out);
    assert!(report.live_jobs >= 1);
}
