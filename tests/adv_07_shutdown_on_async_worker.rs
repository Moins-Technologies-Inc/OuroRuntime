//! Regression reproducer for B-F8 (I4): calling `Runtime::shutdown` from an async worker
//! must not deadlock or panic with `EDEADLK` (`os error 35`), and must return a typed
//! `RunError::Reentrant` in `ShutdownReport.error`.

use ouro_runtime::{AppInfo, AppKind, RunError, exec, init};

#[test]
fn adv_07_shutdown_from_async_worker_does_not_deadlock_or_panic() {
    let rt = init(AppInfo {
        name: "adv_07",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let job = ex.async_spawn("sd_on_async", async move { rt.shutdown() });
    let report = job
        .wait()
        .expect("Runtime::shutdown on ouro-async must not panic with EDEADLK");
    assert!(
        matches!(report.error, Some(RunError::Reentrant { .. })),
        "expected typed RunError::Reentrant in ShutdownReport.error, got {report:?}"
    );
}
