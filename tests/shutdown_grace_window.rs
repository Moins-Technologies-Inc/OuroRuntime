//! Slice 1a test: active block_on_local completes within shutdown grace window -> clean report.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn block_on_local_grace_window_allows_clean_shutdown() {
    let rt = init(AppInfo {
        name: "shut-grace",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let (entered_tx, entered_rx) = mpsc::channel();
    let ex_bol = ex.clone();
    let bol_thread = thread::spawn(move || {
        ex_bol.block_on_local(async move {
            entered_tx.send(()).expect("entered send");
            tokio::time::sleep(Duration::from_millis(60)).await;
            42u32
        })
    });

    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("entered block_on_local");
    let report = rt.shutdown();
    assert!(
        !report.timed_out,
        "grace window should let block_on_local finish"
    );
    assert_eq!(report.live_jobs, 0);
    assert_eq!(bol_thread.join().expect("bol join"), 42);
}
