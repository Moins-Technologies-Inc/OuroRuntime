//! Integration test for `runtime.keepalive_ms` pool thread scale-to-zero (kills R01; CORE-010 acc. 6).

use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

#[cfg(target_os = "linux")]
fn pool_thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .filter_map(|e| e.ok())
        .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
        .filter(|c| c.trim().starts_with("ouro-rt-"))
        .count()
}

#[test]
fn pool_threads_exit_after_configured_keepalive_ms() {
    let rt = init(AppInfo {
        name: "keepalive_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let cfg: RuntimeConfig = toml_edit::de::from_str("keepalive_ms = 100\n").expect("parse cfg");
    rt.apply(&LogConfig::default(), &cfg).expect("apply");

    let ex = exec().expect("exec");
    let name = ex
        .blocking("wake_pool", || {
            std::thread::current().name().unwrap_or("").to_owned()
        })
        .wait()
        .expect("blocking wait");
    assert!(
        name.starts_with("ouro-rt-"),
        "expected ouro-rt-<n> pool thread name, got {name:?}"
    );

    #[cfg(target_os = "linux")]
    {
        let deadline = Instant::now() + Duration::from_secs(2);
        while pool_thread_count() > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(15));
        }
        assert_eq!(
            pool_thread_count(),
            0,
            "ouro-rt-* pool threads must exit after keepalive_ms=100"
        );
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
