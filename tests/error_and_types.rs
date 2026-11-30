//! Slice 1a tests for error discipline, Trace, Redacted, perf_span!, configs, and pre-init errors.

use std::error::Error;
use std::sync::{Arc, Mutex};

use ouro_config::Section;
use ouro_runtime::error::{self, Trace};
use ouro_runtime::{
    AppInfo, AppKind, ApplyError, ExecError, FaultError, HookError, InitError, InvalidFilterError,
    JobError, LogConfig, RecvError, Redacted, RelaunchError, ReloadError, RunError, RuntimeConfig,
    SendError, ShutdownReport, SubscriberError, exec, perf_span, queue,
};
use tracing_subscriber::layer::SubscriberExt;

#[test]
fn trace_size_matches_build_profile() {
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    assert_eq!(std::mem::size_of::<Trace>(), 0);

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    assert!(std::mem::size_of::<Trace>() > 0);
}

#[test]
fn redacted_hides_inner_in_debug_and_display() {
    let secret = Redacted("super-secret-token-12345");
    assert_eq!(format!("{secret}"), "<redacted>");
    assert_eq!(format!("{secret:?}"), "<redacted>");
}

#[test]
fn exec_before_init_returns_not_initialised_and_converts_to_io_error() {
    let err = match exec() {
        Ok(_) => panic!("exec() must fail before init()"),
        Err(e) => e,
    };
    assert!(matches!(err, ExecError::NotInitialised { .. }));
    let io_err: std::io::Error = err.into();
    assert_eq!(io_err.kind(), std::io::ErrorKind::Other);
}

#[test]
fn shutdown_report_has_exact_two_fields() {
    let report = ShutdownReport {
        timed_out: false,
        live_jobs: 0,
    };
    let ShutdownReport {
        timed_out,
        live_jobs,
    } = report;
    assert!(!timed_out);
    assert_eq!(live_jobs, 0);
}

#[test]
fn config_sections_have_expected_namespaces_and_defaults() {
    assert_eq!(LogConfig::NAMESPACE, "log");
    assert_eq!(LogConfig::VERSION, 1);
    assert_eq!(RuntimeConfig::NAMESPACE, "runtime");
    assert_eq!(RuntimeConfig::VERSION, 1);

    let log_cfg = LogConfig::default();
    assert!(!log_cfg.timing());

    let rt_cfg = RuntimeConfig::default();
    assert!(!rt_cfg.multicore());
    assert_eq!(*rt_cfg.threads(), 0);
    assert_eq!(*rt_cfg.async_workers(), 1);
    assert_eq!(*rt_cfg.blocking_max(), 64);
    assert_eq!(*rt_cfg.keepalive_ms(), 10_000);
    assert_eq!(*rt_cfg.shutdown_timeout_ms(), 1_000);
    assert_eq!(*rt_cfg.slow_poll_warn_ms(), 5);
}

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
fn error_report_and_perf_span_capture_chain_and_dev_trace() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry()
        .with(tracing_error::ErrorLayer::default())
        .with(CaptureLayer(Arc::clone(&buf)));

    tracing::subscriber::with_default(subscriber, || {
        let sa = perf_span!("a");
        let _ea = sa.enter();
        let sb = perf_span!("b");
        let _eb = sb.enter();

        let err = exec().err().expect("not initialised");
        error::report(&err);
        error::report_warn(&err);
    });

    let events = buf.lock().unwrap();
    assert!(
        events.len() >= 2,
        "expected error and warn events: {:?}",
        *events
    );
    assert!(events[0].contains("level=ERROR"));
    assert!(events[1].contains("level=WARN"));

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    {
        assert!(
            events[0].contains("a") && events[0].contains("b"),
            "dev trace should contain span names a and b: {}",
            events[0]
        );
    }
}

#[test]
fn public_error_types_are_send_sync_error() {
    fn assert_err<T: Error + Send + Sync + 'static>() {}
    assert_err::<InitError>();
    assert_err::<ApplyError>();
    assert_err::<ExecError>();
    assert_err::<JobError>();
    assert_err::<RunError>();
    assert_err::<SubscriberError>();
    assert_err::<InvalidFilterError>();
    assert_err::<ReloadError>();
    assert_err::<RecvError>();
    assert_err::<SendError<u32>>();
    assert_err::<queue::Gone<u32>>();
    assert_err::<HookError>();
    assert_err::<RelaunchError>();
    assert_err::<FaultError>();

    let _info = AppInfo {
        name: "test",
        version: "0.1.0",
        kind: AppKind::Test,
    };
}
