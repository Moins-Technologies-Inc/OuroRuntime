//! Process-level integration tests for `init`, `Runtime::apply`, `set_debug_filter`,
//! `log` bridge, `log::max_level()`, and panic hook (CORE-010 acceptance 1, 2, 4, 6).

use ouro_runtime::{
    AppInfo, AppKind, ApplyError, InitError, Level, LogConfig, RuntimeConfig, TargetMap, init,
};

#[cfg(target_os = "linux")]
fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .count()
}

#[test]
fn init_apply_debug_filter_log_bridge_and_panic_hook() {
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
    let mut filters = TargetMap::EMPTY;
    filters.insert("ouro_ipc", Level::Trace);
    let log_cfg = LogConfig::default()
        .with_level(Level::Warn)
        .with_filters(filters);
    let applied = rt
        .apply(&log_cfg, &RuntimeConfig::default())
        .expect("apply must succeed");
    assert!(!applied.budget.parallel);
    assert_eq!(log::max_level(), log::LevelFilter::Trace);

    // Apply Error only -> log::max_level() drops to Error, and info events are filtered out.
    let err_only = LogConfig::default().with_level(Level::Error);
    rt.apply(&err_only, &RuntimeConfig::default())
        .expect("apply error only");
    assert_eq!(log::max_level(), log::LevelFilter::Error);

    rt.clear_captured_events();
    tracing::info!("filtered out");
    log::warn!("also filtered out");
    assert!(
        rt.captured_events().is_empty(),
        "info/warn should be filtered at Error level"
    );

    // Debug1 override to Debug enables log::info! through the log bridge.
    rt.set_debug_filter(Some("debug"))
        .expect("set debug filter");
    assert_eq!(log::max_level(), log::LevelFilter::Debug);
    rt.clear_captured_events();
    log::info!("bridged log record");
    let bridged = rt.captured_events();
    assert!(
        bridged.iter().any(|ev| ev
            .field("message")
            .is_some_and(|m| m.contains("bridged log record"))),
        "expected bridged log event, got {bridged:?}"
    );

    // Malformed debug filter returns InvalidFilter and keeps previous filter ("debug").
    let bad = rt.set_debug_filter(Some("ouro_ipc=notalevel"));
    assert!(
        matches!(bad, Err(ApplyError::InvalidFilter { .. })),
        "expected InvalidFilter, got {bad:?}"
    );
    assert_eq!(log::max_level(), log::LevelFilter::Debug);

    // Resetting debug filter restores the applied config (Error).
    rt.set_debug_filter(None).expect("clear debug filter");
    assert_eq!(log::max_level(), log::LevelFilter::Error);

    // Panic hook captures panics from any thread as an ERROR event with target "panic".
    rt.clear_captured_events();
    let handle = std::thread::Builder::new()
        .name("panic-probe".to_owned())
        .spawn(|| {
            panic!("deliberate test panic payload");
        })
        .expect("spawn probe thread");
    assert!(handle.join().is_err());

    let events = rt.captured_events();
    let panic_ev = events
        .iter()
        .find(|ev| ev.target == "panic" && ev.level == "ERROR")
        .unwrap_or_else(|| panic!("expected panic ERROR event, got {events:?}"));
    assert_eq!(panic_ev.field("thread"), Some("panic-probe"));
    assert!(
        panic_ev
            .field("payload")
            .is_some_and(|p| p.contains("deliberate test panic payload")),
        "missing payload in {panic_ev:?}"
    );
    assert!(
        panic_ev.field("location").is_some(),
        "missing location in {panic_ev:?}"
    );

    // Verify `init` itself spawned no runtime threads (only the test harness + current thread).
    #[cfg(target_os = "linux")]
    {
        // Note: cargo test runs tests on a worker thread, so 2 threads (harness + test thread) is normal;
        // verify no ouro-* threads exist after init alone.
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
