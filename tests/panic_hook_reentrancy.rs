//! Process-level test confirming a panic inside a tracing panic layer aborts cleanly
//! without recursing into tracing (B-F11, adv_06).

use std::process::Command;

use ouro_runtime::{AppInfo, AppKind, init};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;

struct PanickingPanicLayer;

impl<S: tracing::Subscriber> Layer<S> for PanickingPanicLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() == "panic" {
            eprintln!("REENT_TRACING_MARKER");
            panic!("tracing layer panicked inside panic hook");
        }
    }
}

#[test]
fn panic_in_panic_hook_skips_tracing_recursion_and_aborts_cleanly() {
    if std::env::var_os("OURO_PANIC_REENT_CHILD").is_some() {
        let _rt = init(AppInfo {
            name: "panic_reent",
            version: "0.1.0",
            kind: AppKind::Test,
        })
        .expect("init");

        let sub = tracing_subscriber::registry().with(PanickingPanicLayer);
        tracing::subscriber::with_default(sub, || {
            panic!("outer trigger panic");
        });
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let output = Command::new(exe)
        .arg("--exact")
        .arg("panic_in_panic_hook_skips_tracing_recursion_and_aborts_cleanly")
        .arg("--nocapture")
        .env("OURO_PANIC_REENT_CHILD", "1")
        .output()
        .expect("spawn child");

    assert!(
        !output.status.success(),
        "double panic child must terminate abnormally"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let marker_count = stderr.matches("REENT_TRACING_MARKER").count();
    assert_eq!(
        marker_count, 1,
        "panic-hook reentrancy guard must emit tracing panic event exactly once, saw {marker_count}:\n{stderr}"
    );
}
