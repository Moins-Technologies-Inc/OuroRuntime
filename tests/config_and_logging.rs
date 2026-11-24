//! Unit tests for `LogConfig`, `RuntimeConfig`, `Targets` parsing, precedence,
//! `log::max_level`, and `ThreadBudget` derivation (CORE-010 acceptance 1, 2).

use std::io;
use std::num::NonZeroUsize;

use ouro_config::__private::toml_edit;
use ouro_config::{Registry, Section};
use ouro_runtime::log_setup::{
    build_targets, effective_targets, max_log_level, parse_env_overrides, parse_targets,
};
use ouro_runtime::{
    AppKind, BudgetWarning, Level, LogConfig, RuntimeConfig, TargetMap, derive_thread_budget,
};
use tracing_subscriber::filter::LevelFilter;

#[test]
fn config_sections_register_and_validate_defaults() {
    let registry = Registry::builder()
        .with::<LogConfig>()
        .with::<RuntimeConfig>()
        .build()
        .expect("log and runtime namespaces must register cleanly");

    assert!(registry.keys("log").is_some());
    assert!(registry.keys("runtime").is_some());

    let log_cfg = LogConfig::default();
    let rt_cfg = RuntimeConfig::default();

    let mut errs = Vec::new();
    log_cfg.validate(&mut errs);
    rt_cfg.validate(&mut errs);
    assert!(errs.is_empty(), "defaults must validate cleanly: {errs:?}");

    assert_eq!(*rt_cfg.blocking_max(), 64);
    assert_eq!(*rt_cfg.keepalive_ms(), 10_000);
    assert_eq!(*rt_cfg.serial_restarts(), 1);
    assert_eq!(*rt_cfg.slow_poll_warn_ms(), 5);
    assert_eq!(*rt_cfg.gpu_fault_limit(), 3);
    assert_eq!(*rt_cfg.gpu_fault_window_s(), 600);
}

#[test]
fn runtime_config_ranges_reject_out_of_bounds_values() {
    let bad: RuntimeConfig = toml_edit::de::from_str(
        "threads = 257\nasync_workers = 0\nblocking_max = 3\nkeepalive_ms = 99\nserial_restarts = 11\nslow_poll_warn_ms = 0\n",
    )
    .expect("toml parse");
    let mut errs = Vec::new();
    bad.validate(&mut errs);
    assert_eq!(errs.len(), 6, "expected 6 range violations: {errs:?}");
}

#[test]
fn targets_parsing_accepts_valid_and_rejects_malformed() {
    let parsed = parse_targets("warn,ouro_ipc=trace,wgpu_core=error").expect("valid directive");
    assert_eq!(parsed.default_level(), Some(LevelFilter::WARN));
    assert_eq!(max_log_level(&parsed), log::LevelFilter::Trace);

    for bad in ["", "   ", "ouro_ipc=notalevel", "===bad==="] {
        assert!(parse_targets(bad).is_err(), "must reject {bad:?}");
    }
}

#[test]
fn precedence_table_debug_gt_env_gt_config_gt_defaults() {
    let mut filters = TargetMap::EMPTY;
    filters.insert("ouro_ipc", Level::Debug);
    let cfg = LogConfig::default()
        .with_level(Level::Warn)
        .with_filters(filters);

    // Config only
    let from_cfg = effective_targets(None, None, &cfg);
    assert_eq!(from_cfg.default_level(), Some(LevelFilter::WARN));
    assert_eq!(max_log_level(&from_cfg), log::LevelFilter::Debug);

    // Env beats config
    let env_t = parse_targets("error,ouro_gpu=trace").expect("env");
    let from_env = effective_targets(None, Some(&env_t), &cfg);
    assert_eq!(from_env.default_level(), Some(LevelFilter::ERROR));
    assert_eq!(max_log_level(&from_env), log::LevelFilter::Trace);

    // Debug1 beats env and config
    let dbg_t = parse_targets("info").expect("debug");
    let from_dbg = effective_targets(Some(&dbg_t), Some(&env_t), &cfg);
    assert_eq!(from_dbg.default_level(), Some(LevelFilter::INFO));
    assert_eq!(max_log_level(&from_dbg), log::LevelFilter::Info);

    // Default LogConfig matches build profile
    let default_targets = build_targets(&LogConfig::default());
    assert_eq!(
        default_targets.default_level(),
        Some(Level::default_for_build().to_tracing_filter())
    );
}

#[test]
fn system_daemon_ignores_all_ouro_env_vars() {
    let lookup = |k: &str| match k {
        "OURO_LOG" => Some("trace".to_owned()),
        "OURO_LOG_SINKS" => Some("stderr".to_owned()),
        "OURO_MULTICORE" => Some("1".to_owned()),
        _ => None,
    };

    let sys = parse_env_overrides(AppKind::SystemDaemon, lookup);
    assert!(sys.log_filter.is_none());
    assert!(sys.log_sinks.is_none());
    assert!(sys.multicore.is_none());
    assert!(sys.applied_names.is_empty());
    assert_eq!(
        sys.ignored_for_system,
        vec!["OURO_LOG", "OURO_LOG_SINKS", "OURO_MULTICORE"]
    );

    let gui = parse_env_overrides(AppKind::Gui, lookup);
    assert!(gui.log_filter.is_some());
    assert_eq!(gui.log_sinks.as_deref(), Some("stderr"));
    assert_eq!(gui.multicore, Some(true));
    assert!(gui.ignored_for_system.is_empty());
    assert_eq!(gui.applied_names.len(), 3);
}

#[test]
fn thread_budget_derivation_handles_feature_off_cap_and_probe_failure() {
    let rt = RuntimeConfig::default()
        .with_multicore(true)
        .with_async_workers(4);

    // Feature off: warns and pins ceiling + async_workers to 1
    let (budget_off, warnings_off) =
        derive_thread_budget(&rt, false, None, Ok(NonZeroUsize::new(32).unwrap()));
    assert!(!budget_off.parallel);
    assert_eq!(budget_off.cpu_ceiling.get(), 1);
    assert_eq!(budget_off.async_workers.get(), 1);
    assert_eq!(
        warnings_off,
        vec![
            BudgetWarning::MulticoreFeatureOff,
            BudgetWarning::AsyncWorkersFeatureOff,
        ]
    );

    // Feature on, threads = 0: caps available_parallelism at 8
    let (budget_capped, warnings_on) =
        derive_thread_budget(&rt, true, None, Ok(NonZeroUsize::new(32).unwrap()));
    assert!(budget_capped.parallel);
    assert_eq!(budget_capped.cpu_ceiling.get(), 8);
    assert_eq!(budget_capped.async_workers.get(), 4);
    assert!(warnings_on.is_empty());

    // Feature on, threads = 0, available_parallelism fails: graceful fallback to 1
    let (budget_err, _) =
        derive_thread_budget(&rt, true, None, Err(io::Error::other("probe failed")));
    assert!(!budget_err.parallel);
    assert_eq!(budget_err.cpu_ceiling.get(), 1);

    // Feature on, explicit threads = 6, env OURO_MULTICORE=0 overrides config true
    let rt_explicit = RuntimeConfig::default()
        .with_multicore(true)
        .with_threads(6);
    let (budget_env_off, _) = derive_thread_budget(
        &rt_explicit,
        true,
        Some(false),
        Ok(NonZeroUsize::new(16).unwrap()),
    );
    assert!(!budget_env_off.parallel);
    assert_eq!(budget_env_off.cpu_ceiling.get(), 1);

    // Feature on, explicit threads = 6, multicore on
    let (budget_explicit, _) =
        derive_thread_budget(&rt_explicit, true, None, Ok(NonZeroUsize::new(16).unwrap()));
    assert!(budget_explicit.parallel);
    assert_eq!(budget_explicit.cpu_ceiling.get(), 6);
}
