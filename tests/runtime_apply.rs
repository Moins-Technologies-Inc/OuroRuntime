//! Slice 1a integration tests for Runtime::apply, set_debug_filter, AlreadyInitialised, and reload concurrency.

use std::error::Error;
use std::sync::Arc;
use std::thread;

use ouro_runtime::{
    AnsiMode, AppInfo, AppKind, ApplyError, Format, InitError, Level, LogConfig, RuntimeConfig,
    SpanEvents, init,
};

#[test]
fn runtime_init_apply_filters_and_concurrency() {
    let rt = init(AppInfo {
        name: "runtime-apply",
        version: "0.1.0",
        kind: AppKind::Cli,
    })
    .expect("first init");

    assert!(matches!(
        init(AppInfo {
            name: "second",
            version: "0.1.0",
            kind: AppKind::Cli,
        }),
        Err(InitError::AlreadyInitialised { .. })
    ));

    let mut log_cfg = LogConfig::default();
    log_cfg.set_level(Level::Trace);
    log_cfg.set_format(Format::Full);
    log_cfg.set_ansi(AnsiMode::Never);
    log_cfg.set_span_events(SpanEvents::Close);

    let rt_cfg = RuntimeConfig::default();
    let applied = rt.apply(&log_cfg, &rt_cfg).expect("apply");
    assert!(!applied.changed.is_empty());
    assert_eq!(log::max_level(), log::LevelFilter::Trace);

    rt.set_debug_filter(Some("error"))
        .expect("set debug filter");
    assert_eq!(log::max_level(), log::LevelFilter::Error);
    rt.set_debug_filter(None).expect("reset debug filter");
    assert_eq!(log::max_level(), log::LevelFilter::Trace);

    let bad = rt
        .set_debug_filter(Some("not=a=valid=filter["))
        .expect_err("invalid filter");
    match &bad {
        ApplyError::InvalidFilter { source, .. } => {
            assert_eq!(source.text(), "not=a=valid=filter[");
            assert!(bad.source().is_some());
        }
        other => panic!("expected InvalidFilter, got {other:?}"),
    }

    let rt = Arc::new(rt);
    let mut handles = Vec::new();
    for i in 0..4 {
        let rt_c = Arc::clone(&rt);
        handles.push(thread::spawn(move || {
            for j in 0..20 {
                let mut lc = LogConfig::default();
                lc.set_level(if (i + j) % 2 == 0 {
                    Level::Debug
                } else {
                    Level::Info
                });
                let rc = RuntimeConfig::default();
                rt_c.apply(&lc, &rc).expect("concurrent apply");
                if j % 3 == 0 {
                    rt_c.set_debug_filter(Some("warn"))
                        .expect("concurrent debug filter");
                } else {
                    rt_c.set_debug_filter(None).expect("concurrent debug reset");
                }
            }
        }));
    }
    for h in handles {
        h.join().expect("thread join");
    }

    let rt = Arc::try_unwrap(rt).ok().expect("sole owner");
    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
