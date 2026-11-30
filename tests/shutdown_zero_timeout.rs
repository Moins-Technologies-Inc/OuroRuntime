//! Slice 1a test: shutdown_timeout_ms = 0 with a live blocking job reports timed_out = true (B-F6).

use std::sync::{Arc, Barrier};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

#[test]
fn zero_shutdown_timeout_reports_live_jobs_and_timed_out() {
    let rt = init(AppInfo {
        name: "shut-zero",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(0);
    rt.apply(&log_cfg, &rt_cfg).expect("apply zero timeout");

    let ex = exec().expect("exec");
    let started = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));

    let s2 = Arc::clone(&started);
    let r2 = Arc::clone(&release);
    let _job = ex.blocking("stuck_job", move || {
        s2.wait();
        r2.wait();
    });

    started.wait();
    let report = rt.shutdown();
    assert!(
        report.timed_out,
        "live job with 0ms timeout must set timed_out"
    );
    assert!(report.live_jobs >= 1);

    // Release the detached blocking thread so process exit is clean.
    release.wait();
    std::thread::sleep(Duration::from_millis(10));
}
