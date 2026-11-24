//! Process-level integration tests for `init`, `Runtime::apply`, `set_debug_filter`,
//! `log` bridge, `log::max_level()`, and panic hook using only the planned public API
//! (CORE-010 acceptance 1, 2, 4, 6; I1).

use std::process::Command;

use ouro_config::__private::toml_edit;
use ouro_runtime::{AppInfo, AppKind, ApplyError, InitError, LogConfig, RuntimeConfig, init};

#[cfg(target_os = "linux")]
fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .count()
}

fn parse_log_cfg(toml: &str) -> LogConfig {
    toml_edit::de::from_str(toml).expect("parse LogConfig")
}

#[test]
fn init_apply_debug_filter_log_bridge_and_panic_hook() {
    if std::env::var_os("OURO_INIT_CHILD").is_none() {
        let exe = std::env::current_exe().expect("current_exe");
        let output = Command::new(exe)
            .arg("--exact")
            .arg("init_apply_debug_filter_log_bridge_and_panic_hook")
            .arg("--nocapture")
            .env("OURO_INIT_CHILD", "1")
            .env("OURO_TEST_LOG", "1")
            .env_remove("OURO_LOG")
            .env_remove("OURO_LOG_SINKS")
            .env_remove("OURO_MULTICORE")
            .output()
            .expect("spawn init child");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "child test failed ({:?})\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            stderr
        );
        assert!(
            !stderr.contains("filtered out info event"),
            "info event should be filtered at Error level:\n{stderr}"
        );
        assert!(
            !stderr.contains("filtered out warn event"),
            "warn event should be filtered at Error level:\n{stderr}"
        );
        assert!(
            stderr.contains("bridged log record"),
            "expected bridged log event on stderr:\n{stderr}"
        );
        assert!(
            stderr.contains("panic-probe")
                && stderr.contains("deliberate test panic payload")
                && stderr.contains("panic captured"),
            "expected structured panic ERROR event on stderr:\n{stderr}"
        );
        return;
    }

    let rt = init(AppInfo {
        name: "init_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("first init must succeed");

    // Second init must fail with AlreadyInitialised.
    let second = init(AppInfo {
        name: "init_test",
        version: "0.1.0",
        kind: AppKind::Test,
    });
    assert!(
        matches!(second, Err(InitError::AlreadyInitialised { .. })),
        "expected AlreadyInitialised, got {:?}",
        second.err()
    );

    // Apply Warn base + Trace target -> log::max_level() must reflect Trace.
    let log_cfg = parse_log_cfg("level = \"warn\"\n[filters]\nouro_ipc = \"trace\"\n");
    let applied = rt
        .apply(&log_cfg, &RuntimeConfig::default())
        .expect("apply must succeed");
    assert!(!applied.budget.parallel);
    assert_eq!(log::max_level(), log::LevelFilter::Trace);

    // Apply Error only -> log::max_level() drops to Error, and info/warn events are filtered out.
    let err_only = parse_log_cfg("level = \"error\"\n");
    rt.apply(&err_only, &RuntimeConfig::default())
        .expect("apply error only");
    assert_eq!(log::max_level(), log::LevelFilter::Error);

    tracing::info!("filtered out info event");
    log::warn!("filtered out warn event");

    // Debug1 override to Debug enables log::info! through the log bridge.
    rt.set_debug_filter(Some("debug"))
        .expect("set debug filter");
    assert_eq!(log::max_level(), log::LevelFilter::Debug);
    log::info!("bridged log record");

    // Malformed debug filter returns InvalidFilter preserving typed source() and keeps previous filter ("debug").
    let bad = rt.set_debug_filter(Some("ouro_ipc=notalevel"));
    let bad_err = bad.expect_err("expected InvalidFilter");
    assert!(
        matches!(bad_err, ApplyError::InvalidFilter { .. }),
        "expected InvalidFilter, got {bad_err:?}"
    );
    assert!(
        std::error::Error::source(&bad_err).is_some(),
        "InvalidFilter with syntax error must preserve Error::source()"
    );
    assert_eq!(log::max_level(), log::LevelFilter::Debug);

    // Empty debug filter returns InvalidFilter with source() == None.
    let empty_err = rt.set_debug_filter(Some("   ")).expect_err("empty filter");
    assert!(matches!(empty_err, ApplyError::InvalidFilter { .. }));
    assert!(std::error::Error::source(&empty_err).is_none());

    // Resetting debug filter restores the applied config (Error).
    rt.set_debug_filter(None).expect("clear debug filter");
    assert_eq!(log::max_level(), log::LevelFilter::Error);

    // Panic hook captures panics from any thread as an ERROR event with target "panic".
    let handle = std::thread::Builder::new()
        .name("panic-probe".to_owned())
        .spawn(|| {
            panic!("deliberate test panic payload");
        })
        .expect("spawn probe thread");
    assert!(handle.join().is_err());

    // Verify `init` itself spawned no runtime threads.
    #[cfg(target_os = "linux")]
    {
        let count = thread_count();
        assert!(count >= 1);
        let comms: Vec<String> = std::fs::read_dir("/proc/self/task")
            .expect("task dir")
            .filter_map(|e| e.ok())
            .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
            .map(|s| s.trim().to_owned())
            .collect();
        assert!(
            !comms.iter().any(|c| c.starts_with("ouro-")),
            "init must not start any ouro-* thread, found: {comms:?}"
        );
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
