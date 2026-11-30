//! B4 regression test (D12): detach_report live_jobs == 1, grace-window Err, and post-shutdown Err.

use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};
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
fn detach_report_live_count_grace_window_and_post_shutdown() {
    let rt = init(AppInfo {
        name: "b4-d12",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let log_cfg = LogConfig::default();
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(0);
    rt.apply(&log_cfg, &rt_cfg).expect("apply");

    let ex = exec().expect("exec");

    let done_err_job = ex.blocking("post_shutdown_err", || {
        Err::<(), std::io::Error>(std::io::Error::other("post-shutdown-detach-err"))
    });
    thread::sleep(Duration::from_millis(40));

    let started = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let s2 = Arc::clone(&started);
    let r2 = Arc::clone(&release);
    ex.blocking("live_detach", move || {
        s2.wait();
        r2.wait();
        Ok::<(), std::io::Error>(())
    })
    .detach_report();

    started.wait();
    let report = rt.shutdown();
    assert!(report.timed_out);
    assert_eq!(
        report.live_jobs, 1,
        "1 live detach_report job must count as live_jobs == 1, not 2"
    );

    release.wait();
    thread::sleep(Duration::from_millis(20));

    let buf = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(CaptureLayer(Arc::clone(&buf)));
    tracing::subscriber::with_default(subscriber, || {
        done_err_job.detach_report();
    });
    let events = buf.lock().unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.contains("post-shutdown-detach-err")),
        "expected post-shutdown detach_report error event, got: {events:?}"
    );
}
