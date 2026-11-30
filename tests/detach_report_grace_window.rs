//! B4 regression test (D12): detach_report reports Err during shutdown grace window.

use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

#[test]
fn detach_report_emits_err_during_shutdown_grace_window() {
    if std::env::var("OURO_B4_GRACE_CHILD").is_ok() {
        let rt = init(AppInfo {
            name: "b4-grace-child",
            version: "0.1.0",
            kind: AppKind::Cli,
        })
        .expect("init");
        let log_cfg = LogConfig::default();
        let mut rt_cfg = RuntimeConfig::default();
        rt_cfg.set_shutdown_timeout_ms(500);
        rt.apply(&log_cfg, &rt_cfg).expect("apply");

        let ex = exec().expect("exec");
        ex.blocking("grace_err_job", || {
            thread::sleep(Duration::from_millis(60));
            Err::<(), std::io::Error>(std::io::Error::other("grace-window-detach-err"))
        })
        .detach_report();

        let report = rt.shutdown();
        assert!(!report.timed_out);
        assert_eq!(report.live_jobs, 0);
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let out = std::process::Command::new(exe)
        .env("OURO_B4_GRACE_CHILD", "1")
        .env("OURO_LOG", "error")
        .arg("--exact")
        .arg("detach_report_emits_err_during_shutdown_grace_window")
        .output()
        .expect("spawn child");
    assert!(out.status.success(), "child failed: {:?}", out.status);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("grace-window-detach-err"),
        "expected grace-window detach_report error in stderr:\n{stderr}"
    );
}
