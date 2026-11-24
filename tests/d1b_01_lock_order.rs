//! RED reproducer for D1B-F1 (I9, I10): `exec()` must never hold `EXEC_INSTANCE` across
//! `tracing::info!` / `tracing::error!` — both a tracing layer calling `exec()` (Probe A)
//! and an outer panic hook calling `exec()` when a layer panics (Probe B) must complete
//! cleanly within a hard deadline without self-deadlocking.

use std::process::Command;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, exec, init};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;

struct ReentrantExecLayer;

impl<S: tracing::Subscriber> Layer<S> for ReentrantExecLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() == "ouro_runtime::exec" {
            let ex = exec().expect("reentrant exec() from tracing layer must succeed");
            assert!(!ex.threads().is_empty());
        }
    }
}

struct PanickingExecLayer;

impl<S: tracing::Subscriber> Layer<S> for PanickingExecLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() == "ouro_runtime::exec" {
            panic!("deliberate layer panic on ouro_runtime::exec");
        }
    }
}

fn run_with_hard_deadline(case: &str, timeout: Duration) {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("d1b_01_exec_lock_order_tracing_and_panic_hook")
        .arg("--nocapture")
        .env("OURO_D1B01_CASE", case)
        .spawn()
        .expect("spawn child");

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            assert!(
                status.success(),
                "case `{case}` failed with status {status:?}"
            );
            return;
        }
        if Instant::now() >= deadline {
            drop(child.kill());
            drop(child.wait());
            panic!("DEADLOCK: case `{case}` exceeded hard deadline {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn d1b_01_exec_lock_order_tracing_and_panic_hook() {
    if let Ok(case) = std::env::var("OURO_D1B01_CASE") {
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
        let handle = std::thread::spawn(move || {
            match case.as_str() {
                "probe_a_tracing_layer" => {
                    let rt = init(AppInfo {
                        name: "d1b01_a",
                        version: "0.1.0",
                        kind: AppKind::Test,
                    })
                    .expect("init");
                    let sub = tracing_subscriber::registry().with(ReentrantExecLayer);
                    let ex = tracing::subscriber::with_default(sub, || exec().expect("exec"));
                    assert_eq!(ex.blocking("ok", || 7_u32).wait().unwrap(), 7);
                    assert!(!rt.shutdown().timed_out);
                }
                "probe_b_panic_hook" => {
                    let prev = std::panic::take_hook();
                    std::panic::set_hook(Box::new(move |info| {
                        drop(exec());
                        prev(info);
                    }));
                    let rt = init(AppInfo {
                        name: "d1b01_b",
                        version: "0.1.0",
                        kind: AppKind::Test,
                    })
                    .expect("init");
                    let sub = tracing_subscriber::registry().with(PanickingExecLayer);
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        tracing::subscriber::with_default(sub, || {
                            drop(exec());
                        });
                    }));
                    assert!(res.is_err(), "PanickingExecLayer must trigger panic");
                    assert!(!rt.shutdown().timed_out);
                }
                other => panic!("unknown case {other}"),
            }
            let _sent = done_tx.send(());
        });

        assert!(
            done_rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            "helper thread deadlocked inside EXEC_INSTANCE"
        );
        handle.join().expect("helper thread join");
        return;
    }

    run_with_hard_deadline("probe_a_tracing_layer", Duration::from_secs(3));
    run_with_hard_deadline("probe_b_panic_hook", Duration::from_secs(3));
}
