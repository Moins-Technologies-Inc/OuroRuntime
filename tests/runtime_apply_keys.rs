//! M2 regression tests: Runtime::apply diffs all 9 hot keys + all 5 restart keys, and warn-once
//! for "multicore requested but unavailable".

use std::sync::{Arc, Mutex};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, init};
use tracing_subscriber::layer::SubscriberExt;

struct CaptureLayer(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Visitor(String);
        impl tracing::field::Visit for Visitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, "{}={:?} ", field.name(), value).expect("write");
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                use std::fmt::Write;
                write!(self.0, "{}={} ", field.name(), value).expect("write");
            }
        }
        let mut v = Visitor(format!(
            "target={} level={} ",
            event.metadata().target(),
            event.metadata().level()
        ));
        event.record(&mut v);
        self.0.lock().unwrap().push(v.0);
    }
}

#[test]
fn apply_diffs_all_hot_and_restart_keys_and_warns_multicore_once() {
    let rt = init(AppInfo {
        name: "m2-apply",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();

    // Flip all 9 hot keys:
    rt_cfg.set_multicore(true);
    rt_cfg.set_parallel_min_items(128);
    rt_cfg.set_shutdown_timeout_ms(2_000);
    rt_cfg.set_serial_restarts(3);
    rt_cfg.set_exit_flush_ms(250);
    rt_cfg.set_gpu_fault_limit(5);
    rt_cfg.set_gpu_fault_window_s(300);
    rt_cfg.set_idle_poll_floor_ms(2_000);
    rt_cfg.set_slow_poll_warn_ms(10);

    // Flip all 5 restart keys:
    rt_cfg.set_threads(4);
    rt_cfg.set_async_workers(2);
    rt_cfg.set_blocking_max(32);
    rt_cfg.set_keepalive_ms(5_000);
    rt_cfg.set_worker_ready_ms(2_000);

    let buf = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(CaptureLayer(Arc::clone(&buf)));
    let applied = tracing::subscriber::with_default(subscriber, || {
        let a1 = rt.apply(&log_cfg, &rt_cfg).expect("first apply");
        // Second apply with multicore still true must NOT emit a second warn!
        let mut rt_cfg2 = rt_cfg.clone();
        rt_cfg2.set_slow_poll_warn_ms(15);
        let _a2 = rt.apply(&log_cfg, &rt_cfg2).expect("second apply");
        a1
    });

    let expected_changed = vec![
        "runtime.multicore",
        "runtime.parallel_min_items",
        "runtime.shutdown_timeout_ms",
        "runtime.serial_restarts",
        "runtime.exit_flush_ms",
        "runtime.gpu_fault_limit",
        "runtime.gpu_fault_window_s",
        "runtime.idle_poll_floor_ms",
        "runtime.slow_poll_warn_ms",
    ];
    let expected_restart = vec![
        "runtime.threads",
        "runtime.async_workers",
        "runtime.blocking_max",
        "runtime.keepalive_ms",
        "runtime.worker_ready_ms",
    ];
    assert_eq!(applied.changed, expected_changed);
    assert_eq!(applied.restart_required, expected_restart);

    let events = buf.lock().unwrap();
    let warn_count = events
        .iter()
        .filter(|e| e.contains("multicore requested but unavailable"))
        .count();
    let expected_warn = usize::from(!cfg!(feature = "multicore"));
    assert_eq!(
        warn_count, expected_warn,
        "multicore warning count mismatch; events: {events:?}"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
