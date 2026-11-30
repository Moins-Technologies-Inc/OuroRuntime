//! M5 test: active block_on_local exceeding shutdown_timeout_ms reports timed_out = true & live_jobs >= 1.

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

#[test]
fn active_block_on_local_past_timeout_is_counted() {
    let rt = init(AppInfo {
        name: "m5-bol-timeout",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(40);
    rt.apply(&log_cfg, &rt_cfg).expect("apply");

    let ex = exec().expect("exec");
    let (entered_tx, entered_rx) = mpsc::channel();
    let release = Arc::new(Barrier::new(2));
    let r2 = Arc::clone(&release);
    let ex_bol = ex.clone();

    let bol_thread = thread::spawn(move || {
        ex_bol.block_on_local(async move {
            entered_tx.send(()).expect("entered");
            // Hold block_on_local active past the 40ms shutdown timeout.
            r2.wait();
        });
    });

    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("entered block_on_local");
    let report = rt.shutdown();
    assert!(
        report.timed_out,
        "active block_on_local past timeout must set timed_out = true"
    );
    assert!(
        report.live_jobs >= 1,
        "active block_on_local must be counted in live_jobs, got {}",
        report.live_jobs
    );

    release.wait();
    bol_thread.join().expect("bol thread join");
}
