//! Subprocess integration test for `OURO_MULTICORE=1` env override vs `AppKind::SystemDaemon`.
#![cfg(feature = "multicore")]

use std::process::Command;

use ouro_runtime::{AppInfo, AppKind, exec, init};

#[test]
fn ouro_multicore_env_overrides_cli_but_ignored_by_system_daemon() {
    if let Ok(mode) = std::env::var("OURO_MC_ENV_CHILD") {
        let kind = match mode.as_str() {
            "cli" => AppKind::Cli,
            "sysdaemon" => AppKind::SystemDaemon,
            other => panic!("unexpected mode: {other}"),
        };
        let rt = init(AppInfo {
            name: "mc-env-child",
            version: "0.1.0",
            kind,
        })
        .expect("init");
        let ex = exec().expect("exec");
        let budget = ex.budget();
        let avail = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        if mode == "cli" {
            assert!(
                budget.parallel,
                "OURO_MULTICORE=1 must enable parallel for Cli"
            );
            assert_eq!(budget.cpu_ceiling.get(), avail.clamp(1, 8));
        } else {
            assert!(
                !budget.parallel,
                "SystemDaemon must ignore OURO_MULTICORE=1"
            );
            assert_eq!(budget.cpu_ceiling.get(), 1);
        }
        let report = rt.shutdown();
        assert!(!report.timed_out);
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    for mode in ["cli", "sysdaemon"] {
        let out = Command::new(&exe)
            .args([
                "--exact",
                "ouro_multicore_env_overrides_cli_but_ignored_by_system_daemon",
                "--nocapture",
            ])
            .env("OURO_MC_ENV_CHILD", mode)
            .env("OURO_MULTICORE", "1")
            .output()
            .expect("spawn child");
        assert!(
            out.status.success(),
            "child mode={mode} failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
