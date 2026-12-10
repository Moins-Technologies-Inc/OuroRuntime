//! Integration tests for Slice 5 `timing` feature and `TimingLayer` (CORE-010 §7).
#![cfg(feature = "timing")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, TimingLayer, init, perf_span};
use tracing_subscriber::layer::SubscriberExt;

struct EventBuf(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EventBuf {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct V(String);
        impl tracing::field::Visit for V {
            fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(self.0, "{}={:?} ", f.name(), v).expect("write");
            }
            fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
                use std::fmt::Write;
                write!(self.0, "{}={} ", f.name(), v).expect("write");
            }
        }
        let mut v = V(format!("target={} ", event.metadata().target()));
        event.record(&mut v);
        self.0.lock().expect("lock").push(v.0);
    }
}

#[test]
fn timing_layer_records_perf_spans_only_when_enabled_and_emits_summary() {
    let rt = init(AppInfo {
        name: "timing-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    // 1. Default log.timing = false: perf_span! must not record anything.
    {
        let _s = perf_span!("disabled.op").entered();
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        rt.timing_snapshot().is_empty(),
        "timing must record nothing when log.timing = false"
    );

    // 2. Hot-enable log.timing = true via Runtime::apply.
    let mut log_cfg = LogConfig::default();
    log_cfg.set_timing(true);
    rt.apply(&log_cfg, &RuntimeConfig::default())
        .expect("enable timing");

    for _ in 0..5 {
        let _s = perf_span!("ipc.call", dest = "bus").entered();
        std::thread::sleep(Duration::from_micros(100));
    }
    for _ in 0..2 {
        let _s = perf_span!("render.frame").entered();
        std::thread::sleep(Duration::from_micros(50));
    }
    // Non-ouro_perf span must be ignored.
    {
        let _other = tracing::debug_span!(target: "other_target", "ignored.span").entered();
        std::thread::sleep(Duration::from_micros(50));
    }

    let snap = rt.timing_snapshot();
    assert_eq!(snap.len(), 2, "expected exactly 2 perf spans: {snap:?}");
    let ipc = snap
        .iter()
        .find(|s| s.name == "ipc.call")
        .expect("ipc.call");
    assert_eq!(ipc.count, 5);
    assert!(ipc.total_ns > 0);
    assert!(ipc.max_ns > 0 && ipc.max_ns <= ipc.total_ns);
    let render = snap
        .iter()
        .find(|s| s.name == "render.frame")
        .expect("render.frame");
    assert_eq!(render.count, 2);
    assert!(render.total_ns > 0);

    // 3. Hot-disable log.timing = false: subsequent spans must not increment counts.
    log_cfg.set_timing(false);
    rt.apply(&log_cfg, &RuntimeConfig::default())
        .expect("disable timing");
    {
        let _s = perf_span!("ipc.call").entered();
        std::thread::sleep(Duration::from_micros(100));
    }
    let snap2 = rt.timing_snapshot();
    let ipc2 = snap2
        .iter()
        .find(|s| s.name == "ipc.call")
        .expect("ipc.call");
    assert_eq!(ipc2.count, 5, "disabled timing must not record new entries");

    // 4. Standalone TimingLayer::emit_summary emits structured summary events.
    let standalone = TimingLayer::new(true);
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sub = tracing_subscriber::registry()
        .with(standalone.clone())
        .with(EventBuf(Arc::clone(&buf)));
    tracing::subscriber::with_default(sub, || {
        {
            let _s = perf_span!("summary.op").entered();
            std::thread::sleep(Duration::from_micros(100));
        }
        standalone.emit_summary();
    });
    let events = buf.lock().expect("lock");
    assert!(
        events.iter().any(|e| {
            e.contains("target=ouro_perf") && e.contains("span=summary.op") && e.contains("count=1")
        }),
        "expected timing summary event; got: {events:?}"
    );

    // 5. reset_timing clears snapshot; shutdown completes cleanly.
    rt.reset_timing();
    assert!(rt.timing_snapshot().is_empty());

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
