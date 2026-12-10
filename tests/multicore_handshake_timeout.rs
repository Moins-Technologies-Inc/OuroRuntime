//! Integration test for F8 first-park handshake timeout (`worker_ready_ms` -> `ExecError::Build`).
#![cfg(feature = "multicore")]

use ouro_runtime::{AppInfo, AppKind, ExecError, LogConfig, RuntimeConfig, exec, init};

#[test]
fn delayed_worker_park_exceeds_worker_ready_ms_and_returns_build_error() {
    let rt = init(AppInfo {
        name: "multicore-timeout-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut cfg = RuntimeConfig::default();
    cfg.set_async_workers(2);
    cfg.set_worker_ready_ms(40);
    rt.apply(&LogConfig::default(), &cfg)
        .expect("apply async_workers=2 worker_ready_ms=40");

    ouro_runtime::__private::set_worker_park_delay_ms(250);
    let res = exec();
    ouro_runtime::__private::set_worker_park_delay_ms(0);

    assert!(
        matches!(res, Err(ExecError::Build { .. })),
        "expected ExecError::Build when worker first park exceeds worker_ready_ms"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
