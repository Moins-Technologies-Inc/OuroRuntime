//! B5 regression test: Layer panicking on "shutdown timeout" must not deadlock concurrent waiters.

use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};
use tracing_subscriber::layer::SubscriberExt;

struct PanicOnTimeoutLayer;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PanicOnTimeoutLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Msg(String);
        impl tracing::field::Visit for Msg {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0.push_str(&format!("{value:?}"));
                }
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                if field.name() == "message" {
                    self.0.push_str(value);
                }
            }
        }
        let mut msg = Msg(String::new());
        event.record(&mut msg);
        if msg.0.contains("shutdown timeout") {
            panic!("layer panic on shutdown timeout");
        }
    }
}

#[test]
fn layer_panic_on_shutdown_timeout_does_not_deadlock() {
    let rt = init(AppInfo {
        name: "b5-panic",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(20);
    rt.apply(&log_cfg, &rt_cfg).expect("apply");

    let ex = exec().expect("exec");
    let started = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let s2 = Arc::clone(&started);
    let r2 = Arc::clone(&release);
    let _stuck = ex.blocking("b5_stuck", move || {
        s2.wait();
        r2.wait();
    });
    started.wait();

    let (tx, rx) = mpsc::channel();
    let sub = tracing_subscriber::registry().with(PanicOnTimeoutLayer);
    let t1 = thread::spawn(move || {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tracing::subscriber::with_default(sub, || rt.shutdown())
        }));
        tx.send(res.is_err()).expect("send");
    });

    let panicked = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("shutdown thread deadlocked");
    assert!(panicked, "expected Layer panic to unwind");
    t1.join().expect("join t1");

    // Subsequent exec() must immediately observe ShutDown (not hang on Building/ShuttingDown).
    assert!(exec().is_err());

    release.wait();
    thread::sleep(Duration::from_millis(20));
}
