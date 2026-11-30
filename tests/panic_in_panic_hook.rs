//! M5 test: panic inside the panic hook (via a panicking tracing Layer) does not infinitely recurse.

use std::thread;

use ouro_runtime::{AppInfo, AppKind, init};
use tracing_subscriber::layer::SubscriberExt;

struct PanicOnPanicLogLayer;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PanicOnPanicLogLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() == "panic" {
            panic!("nested panic inside panic hook layer");
        }
    }
}

#[test]
fn panic_in_panic_hook_does_not_recurse() {
    if std::env::var("OURO_M5_PANIC_HOOK_CHILD").is_ok() {
        let rt = init(AppInfo {
            name: "m5-panic-hook",
            version: "0.1.0",
            kind: AppKind::Test,
        })
        .expect("init");

        let handle = thread::spawn(|| {
            let sub = tracing_subscriber::registry().with(PanicOnPanicLogLayer);
            drop(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                || {
                    tracing::subscriber::with_default(sub, || {
                        panic!("outer panic triggering panic hook");
                    });
                },
            )));
        });
        drop(handle.join());
        let _report = rt.shutdown();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let out = std::process::Command::new(exe)
        .env("OURO_M5_PANIC_HOOK_CHILD", "1")
        .arg("--exact")
        .arg("panic_in_panic_hook_does_not_recurse")
        .output()
        .expect("spawn child");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "nested panic inside panic hook must abort cleanly, not exit 0"
    );
    assert!(
        !stderr.contains("stack overflow"),
        "panic-in-panic-hook must not stack overflow:\n{stderr}"
    );
    assert!(
        stderr.contains("thread panicked while processing panic. aborting."),
        "expected clean single-step Rust panic-in-panic abort:\n{stderr}"
    );
    assert_eq!(
        stderr
            .matches("nested panic inside panic hook layer")
            .count(),
        1,
        "PanicHookGuard must prevent re-entering panic log:\n{stderr}"
    );
}
