//! Regression tests: malformed OURO_LOG/OURO_MULTICORE, Slice 4 sink resolution & feature-off
//! warnings, SystemDaemon ignored OURO_* rules, sinks on "runtime initialised", and Tui zero-stderr.

use ouro_runtime::{AppInfo, AppKind, init};

#[test]
fn env_precedence_warnings_sinks_and_tui_zero_stderr() {
    if let Ok(mode) = std::env::var("OURO_M1_MODE") {
        let kind = match mode.as_str() {
            "cli_bad_env" | "sinks_stderr_file" => AppKind::Cli,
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
        if kind == AppKind::SystemDaemon {
            let expected = match ouro_runtime::LogConfig::default().level() {
                ouro_runtime::Level::Error => log::LevelFilter::Error,
                ouro_runtime::Level::Warn => log::LevelFilter::Warn,
                ouro_runtime::Level::Info => log::LevelFilter::Info,
                ouro_runtime::Level::Debug => log::LevelFilter::Debug,
                ouro_runtime::Level::Trace => log::LevelFilter::Trace,
            };
            assert_eq!(
                log::max_level(),
                expected,
                "SystemDaemon must ignore OURO_LOG level override"
            );
        }
        tracing::error!("probe error event");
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

    // 2. CLI with explicit OURO_LOG_SINKS=stderr,file keeps stderr even if file-sink is off or unwritable
    let out = std::process::Command::new(&exe)
        .env("OURO_M1_MODE", "sinks_stderr_file")
        .env("OURO_LOG_SINKS", "stderr,file")
        .env("XDG_STATE_HOME", "/dev/null/cannot-create")
        .arg("--exact")
        .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
        .output()
        .expect("spawn sinks_stderr_file");
    assert!(out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("runtime initialised") && stderr.contains("probe info event"),
        "expected stderr sink preserved when file sink is unavailable:\n{stderr}"
    );

    // 3a. SystemDaemon ignores OURO_LOG=trace, OURO_LOG_SINKS=stderr, OURO_MULTICORE=1
    for level in ["trace", "error"] {
        let out = std::process::Command::new(&exe)
            .env("OURO_M1_MODE", "sys_daemon")
            .env("OURO_LOG", level)
            .env("OURO_LOG_SINKS", "stderr")
            .env("OURO_MULTICORE", "1")
            .arg("--exact")
            .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
            .output()
            .expect("spawn sys_daemon");
        assert!(
            out.status.success(),
            "sys_daemon failed for OURO_LOG={level}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.stderr.is_empty(),
            "SystemDaemon must ignore OURO_LOG_SINKS=stderr (OURO_LOG={level}), got:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // 3b. Malformed or empty OURO_LOG_SINKS warns and falls back to configured sinks
    for bad_sinks in ["", "bogus,nope"] {
        let out = std::process::Command::new(&exe)
            .env("OURO_M1_MODE", "cli_bad_env")
            .env("OURO_LOG_SINKS", bad_sinks)
            .arg("--exact")
            .arg("env_precedence_warnings_sinks_and_tui_zero_stderr")
            .output()
            .expect("spawn bad_sinks");
        assert!(out.status.success());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("OURO_LOG_SINKS")
                && stderr.contains("runtime initialised")
                && stderr.contains("probe info event"),
            "expected warning and fallback stderr for OURO_LOG_SINKS={bad_sinks:?}:\n{stderr}"
        );
    }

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
