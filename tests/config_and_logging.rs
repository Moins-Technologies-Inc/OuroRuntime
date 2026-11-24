//! Integration tests for public `LogConfig` and `RuntimeConfig` `ouro_config::Section`
//! registration and range validation (CORE-010).

use ouro_config::__private::toml_edit;
use ouro_config::{Registry, Section};
use ouro_runtime::{LogConfig, RuntimeConfig};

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
