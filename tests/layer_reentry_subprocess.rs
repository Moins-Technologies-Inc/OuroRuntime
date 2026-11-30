//! B3 regression test: global Layer (SCOPED_COUNT == 0) and scoped Layer calling runtime APIs
//! from on_event without stack overflow.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, Runtime, RuntimeConfig, error, exec, init};
use tracing_subscriber::layer::SubscriberExt;

struct GlobalEvilLayer;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for GlobalEvilLayer {
    fn on_event(
        &self,
        _event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let err = std::io::Error::other("reentrant-global-layer");
        error::report(&err);
        error::report_warn(&err);
        drop(exec());
    }
}

struct ScopedEvilLayer {
    rt: Arc<Mutex<Option<Runtime>>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ScopedEvilLayer {
    fn on_event(
        &self,
        _event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let err = std::io::Error::other("reentrant-scoped-layer");
        error::report(&err);
        if let Ok(ex) = exec() {
            drop(ex.run(async { 1u8 }, Duration::from_millis(20)));
            drop(
                ex.async_spawn("on_event_zero", async { 2u8 })
                    .wait_timeout(Duration::ZERO),
            );
        }
        if let Ok(mut guard) = self.rt.try_lock() {
            if let Some(rt) = guard.as_ref() {
                let mut lc = LogConfig::default();
                lc.set_level(ouro_runtime::Level::Debug);
                let rc = RuntimeConfig::default();
                drop(rt.apply(&lc, &rc));
            }
            if let Some(rt) = guard.take() {
                let _report = rt.shutdown();
            }
        }
    }
}

#[test]
fn global_layer_on_event_reentry_does_not_stack_overflow() {
    if let Ok(mode) = std::env::var("OURO_B3_MODE") {
        if mode == "global" {
            let sub = tracing_subscriber::registry().with(GlobalEvilLayer);
            tracing::subscriber::set_global_default(sub).expect("set_global_default");
            let err = std::io::Error::other("trigger-global");
            error::report(&err);
            return;
        }
        if mode == "scoped" {
            let rt = init(AppInfo {
                name: "b3-scoped",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            drop(exec().expect("exec"));
            let rt_slot = Arc::new(Mutex::new(Some(rt)));
            let sub = tracing_subscriber::registry().with(ScopedEvilLayer {
                rt: Arc::clone(&rt_slot),
            });
            tracing::subscriber::with_default(sub, || {
                let err = std::io::Error::other("trigger-scoped");
                error::report(&err);
            });
            if let Some(rt) = rt_slot.lock().unwrap().take() {
                let _report = rt.shutdown();
            }
            return;
        }
    }

    let exe = std::env::current_exe().expect("current_exe");
    for mode in ["global", "scoped"] {
        let out = std::process::Command::new(&exe)
            .env("OURO_B3_MODE", mode)
            .arg("--exact")
            .arg("global_layer_on_event_reentry_does_not_stack_overflow")
            .output()
            .expect("spawn b3 child");
        assert!(
            out.status.success(),
            "B3 child mode={mode} crashed (status={:?}):\nstderr:\n{}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
