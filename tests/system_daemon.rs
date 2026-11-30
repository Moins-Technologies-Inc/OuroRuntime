//! Slice 1a integration test for AppKind::SystemDaemon rules.

use ouro_runtime::{AppInfo, AppKind, ApplyError, init};

#[test]
fn system_daemon_refuses_debug_filter() {
    let rt = init(AppInfo {
        name: "sys-daemon",
        version: "0.1.0",
        kind: AppKind::SystemDaemon,
    })
    .expect("init");

    let err = rt
        .set_debug_filter(Some("debug"))
        .expect_err("SystemDaemon must refuse debug filter");
    assert!(matches!(
        err,
        ApplyError::UnsupportedForKind {
            kind: AppKind::SystemDaemon,
            ..
        }
    ));

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
