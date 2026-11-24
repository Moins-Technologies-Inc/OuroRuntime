//! Regression reproducer for B-F8 / D1-F1 (I4, I11): calling `Runtime::shutdown` from an
//! async worker must not deadlock or panic with `EDEADLK` (`os error 35`), must emit a
//! structured `ERROR` log (`"reentrant wait on async worker"`), and must report
//! `ShutdownReport { timed_out: true, live_jobs >= 1 }` while completing driver teardown
//! once the task returns.

use std::process::Command;

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn adv_07_shutdown_from_async_worker_does_not_deadlock_or_panic() {
    if std::env::var_os("OURO_ADV07_CHILD").is_some() {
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
            report.timed_out && report.live_jobs >= 1,
            "expected timed_out=true and live_jobs>=1 on reentrant shutdown, got {report:?}"
        );
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let out = Command::new(exe)
        .arg("--exact")
        .arg("adv_07_shutdown_from_async_worker_does_not_deadlock_or_panic")
        .arg("--nocapture")
        .env("OURO_ADV07_CHILD", "1")
        .env("OURO_TEST_LOG", "1")
        .output()
        .expect("run child");

    assert!(
        out.status.success(),
        "adv_07 child failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("reentrant wait on async worker") && stderr.contains("runtime.shutdown"),
        "expected structured ERROR log for reentrant shutdown, got:\n{stderr}"
    );
}
