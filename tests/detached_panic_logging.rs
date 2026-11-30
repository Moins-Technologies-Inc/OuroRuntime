//! M4 regression test: detached panicking async_spawn and blocking jobs log job, kind, reason="panic".

use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn detached_panics_logged_with_job_kind_and_reason() {
    if std::env::var("OURO_M4_CHILD").is_ok() {
        let rt = init(AppInfo {
            name: "m4-child",
            version: "0.1.0",
            kind: AppKind::Cli,
        })
        .expect("init");
        let ex = exec().expect("exec");
        ex.async_spawn("detached_async_boom", async {
            panic!("async boom");
        })
        .detach();
        ex.blocking("detached_blk_boom", || {
            panic!("blocking boom");
        })
        .detach();
        thread::sleep(Duration::from_millis(100));
        let _report = rt.shutdown();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let out = std::process::Command::new(exe)
        .env("OURO_M4_CHILD", "1")
        .env("OURO_LOG", "error")
        .arg("--exact")
        .arg("detached_panics_logged_with_job_kind_and_reason")
        .arg("--nocapture")
        .output()
        .expect("spawn child");
    assert!(out.status.success(), "child failed: {:?}", out.status);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("detached_async_boom")
            && (stderr.contains("kind=\"async\"") || stderr.contains("kind=async")),
        "missing detached async panic log in stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("detached_blk_boom")
            && (stderr.contains("kind=\"blocking\"") || stderr.contains("kind=blocking")),
        "missing detached blocking panic log in stderr:\n{stderr}"
    );
    assert!(
        stderr.contains("reason=\"panic\"") || stderr.contains("reason=panic"),
        "missing reason=panic in stderr:\n{stderr}"
    );
}
