//! Verify `AppKind::SystemDaemon` rejects `Debug1` filter overrides (CORE-010 section 1).

use ouro_runtime::{AppInfo, AppKind, ApplyError, init};

#[test]
fn system_daemon_refuses_debug_filter() {
    let rt = init(AppInfo {
        name: "sys_test",
        version: "0.1.0",
        kind: AppKind::SystemDaemon,
    })
    .expect("system daemon init");

    let err = rt.set_debug_filter(Some("trace"));
    assert!(
        matches!(err, Err(ApplyError::UnsupportedForKind { .. })),
        "expected UnsupportedForKind, got {err:?}"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
