//! Error discipline tests (CORE-010 acceptance 24): `error::Trace`, `error::report`,
//! `error::report_warn`, `perf_span!`, and `Redacted<T>`.

use std::fmt;
use std::sync::{Arc, Mutex};

use ouro_runtime::error::{Trace, report, report_warn};
use ouro_runtime::{ExecError, Redacted, perf_span};
use tracing::field::{Field, Visit};
use tracing_error::ErrorLayer;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Debug, Default, Clone)]
struct CapturedEvent {
    level: String,
    fields: Vec<(String, String)>,
}

#[derive(Clone, Default)]
struct CaptureLayer {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

struct FieldCollector(Vec<(String, String)>);

impl Visit for FieldCollector {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_owned(), value.to_owned()));
    }
}

impl<S: tracing::Subscriber> Layer<S> for CaptureLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut collector = FieldCollector(Vec::new());
        event.record(&mut collector);
        let entry = CapturedEvent {
            level: event.metadata().level().to_string(),
            fields: collector.0,
        };
        self.events.lock().unwrap().push(entry);
    }
}

#[derive(Debug)]
struct InnerErr(&'static str);

impl fmt::Display for InnerErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for InnerErr {}

#[derive(Debug)]
struct OuterErr {
    msg: &'static str,
    inner: InnerErr,
}

impl fmt::Display for OuterErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.msg)
    }
}

impl std::error::Error for OuterErr {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.inner)
    }
}

#[inline(never)]
fn capture_inside_named_caller() -> ExecError {
    ExecError::NotInitialised {
        trace: Trace::capture(),
    }
}

#[test]
fn redacted_never_leaks_inner_value() {
    let secret = Redacted("super-secret-token-42");
    assert_eq!(format!("{secret}"), "<redacted>");
    assert_eq!(format!("{secret:?}"), "<redacted>");
    assert_eq!(secret.0, "super-secret-token-42");
}

#[test]
fn trace_size_and_capture_depend_on_build_profile() {
    let trace = Trace::capture();
    let rendered = format!("{trace}");
    let debugged = format!("{trace:?}");
    #[cfg(any(debug_assertions, feature = "error-trace"))]
    {
        assert!(std::mem::size_of::<Trace>() > 0);
        assert!(rendered.contains("backtrace:"), "got {rendered:?}");
        assert!(debugged.contains("backtrace:"), "got {debugged:?}");
    }
    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    {
        assert_eq!(std::mem::size_of::<Trace>(), 0);
        assert!(rendered.is_empty(), "got {rendered:?}");
        assert_eq!(debugged, "<disabled>");
    }
}

#[test]
fn report_emits_chain_and_dev_trace_with_nested_perf_spans() {
    let capture = CaptureLayer::default();
    let events = Arc::clone(&capture.events);
    let subscriber = tracing_subscriber::registry()
        .with(ErrorLayer::default())
        .with(capture);

    tracing::subscriber::with_default(subscriber, || {
        let span_a = perf_span!("a", step = 1_u32);
        let _guard_a = span_a.enter();
        let span_b = perf_span!("b", step = 2_u32);
        let _guard_b = span_b.enter();

        let err = capture_inside_named_caller();
        report(&err);
    });

    let recorded = events.lock().unwrap();
    assert_eq!(recorded.len(), 1, "expected one error event: {recorded:?}");
    let ev = &recorded[0];
    assert_eq!(ev.level, "ERROR");

    let chain = ev
        .fields
        .iter()
        .find(|(k, _)| k == "chain")
        .map(|(_, v)| v.as_str())
        .expect("chain field missing");
    assert!(chain.contains("ouro-runtime not initialised"), "{chain}");

    #[cfg(any(debug_assertions, feature = "error-trace"))]
    {
        let trace_text = ev
            .fields
            .iter()
            .find(|(k, _)| k == "trace")
            .map(|(_, v)| v.as_str())
            .expect("trace field missing in dev build");
        let pos_b = trace_text
            .find("::b")
            .or_else(|| trace_text.find(" b "))
            .or_else(|| trace_text.find("b\n"))
            .or_else(|| trace_text.find("b with"))
            .expect("span b missing from trace");
        let pos_a = trace_text
            .find("::a")
            .or_else(|| trace_text.find(" a "))
            .or_else(|| trace_text.find("a\n"))
            .or_else(|| trace_text.find("a with"))
            .expect("span a missing from trace");
        assert!(
            pos_b < pos_a,
            "expected span b before span a in span trace:\n{trace_text}"
        );
        assert!(
            trace_text.contains("capture_inside_named_caller"),
            "expected caller frame in backtrace:\n{trace_text}"
        );
    }

    #[cfg(not(any(debug_assertions, feature = "error-trace")))]
    {
        assert!(
            ev.fields.iter().all(|(k, _)| k != "trace"),
            "release report must print the chain only, got: {:?}",
            ev.fields
        );
    }
}

#[test]
fn report_warn_walks_full_source_chain() {
    let capture = CaptureLayer::default();
    let events = Arc::clone(&capture.events);
    let subscriber = tracing_subscriber::registry()
        .with(ErrorLayer::default())
        .with(capture);

    let err = OuterErr {
        msg: "outer failure",
        inner: InnerErr("root cause"),
    };
    tracing::subscriber::with_default(subscriber, || {
        report_warn(&err);
    });

    let recorded = events.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].level, "WARN");
    let chain = recorded[0]
        .fields
        .iter()
        .find(|(k, _)| k == "chain")
        .map(|(_, v)| v.as_str())
        .expect("chain field missing");
    assert!(chain.contains("outer failure"), "{chain}");
    assert!(chain.contains("root cause"), "{chain}");
}
