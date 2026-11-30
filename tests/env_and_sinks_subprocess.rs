//! M1 regression tests: malformed OURO_LOG/OURO_MULTICORE, unimplemented Slice 4 sinks fallback,
//! SystemDaemon ignored OURO_* debug log, sinks on "runtime initialised", and Tui zero-stderr.

use ouro_runtime::{AppInfo, AppKind, init};

#[test]
fn env_precedence_warnings_sinks_and_tui_zero_stderr() {
    if let Ok(mode) = std::env::var("OURO_M1_MODE") {
        let kind = match mode.as_str() {
            "cli_bad_env" => AppKind::Cli,
            "sinks_fallback" => AppKind::Cli,
            "sys_daemon" => AppKind::SystemDaemon,
            "tui_silent" => AppKind::Tui,
            other => panic!("unknown mode {other}"),
        };
        let rt = init(AppInfo {
            name: "m1-child",
            version: "0.1.0",
            kind,
        })
        .expect("init");
        tracing::info!("probe info event");
        let _report = rt.shutdown();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");

    // 1. CLI with malformed OURO_LOG and invalid OURO_MULTICORE
    let out = std::process::Command::new(&exe)
        .env("OURO_M1_MODE", "cli_bad_env")
        .env("OURO_LOG", "bad=filter[")
        .env("OURO_MULTICORE", "maybe")
        .arg("--exact")
        .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
        .output()
        .expect("spawn cli_bad_env");
    assert!(out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("OURO_LOG")
            && stderr.contains("bad=filter[")
            && stderr.contains("source=\"env\"")
            && stderr.contains("text=bad=filter["),
        "expected malformed OURO_LOG warning/notice with CORE-010 fields (source=\"env\", text=...):\n{stderr}"
    );
    assert!(
        stderr.contains("OURO_MULTICORE") && stderr.contains("maybe"),
        "expected invalid OURO_MULTICORE warning:\n{stderr}"
    );
    assert!(
        stderr.contains("runtime initialised") && stderr.contains("sinks="),
        "expected sinks field on runtime initialised:\n{stderr}"
    );

    // 2. Unimplemented Slice 4 sinks (journald,file) -> fallback to stderr + warn
    let out = std::process::Command::new(&exe)
        .env("OURO_M1_MODE", "sinks_fallback")
        .env("OURO_LOG_SINKS", "journald,file")
        .arg("--exact")
        .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
        .output()
        .expect("spawn sinks_fallback");
    assert!(out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("journald") && stderr.contains("runtime initialised"),
        "expected stderr fallback and unimplemented sink warning:\n{stderr}"
    );

    // 3. SystemDaemon ignores OURO_* and emits debug log of ignored names
    let out = std::process::Command::new(&exe)
        .env("OURO_M1_MODE", "sys_daemon")
        .env("OURO_LOG", "error")
        .env("OURO_MULTICORE", "1")
        .arg("--exact")
        .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
        .output()
        .expect("spawn sys_daemon");
    assert!(out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("probe info event") && stderr.contains("multicore=false"),
        "SystemDaemon must ignore OURO_LOG=error and OURO_MULTICORE=1:\n{stderr}"
    );
    #[cfg(debug_assertions)]
    assert!(
        stderr.contains("OURO_LOG") && stderr.contains("OURO_MULTICORE"),
        "expected SystemDaemon debug log of ignored OURO_* names in debug build:\n{stderr}"
    );

    // 4. Tui emits zero bytes to stderr even with OURO_LOG_SINKS=stderr
    let out = std::process::Command::new(&exe)
        .env("OURO_M1_MODE", "tui_silent")
        .env("OURO_LOG_SINKS", "stderr")
        .env("OURO_LOG", "trace")
        .arg("--exact")
        .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
        .output()
        .expect("spawn tui_silent");
    assert!(out.status.success());
    assert!(
        out.stderr.is_empty(),
        "Tui must write zero bytes to stderr, got:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
