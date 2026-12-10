//! Optional `TimingLayer` for `ouro_perf` spans (`feature = "timing"`, CORE-010 §7).
//!
//! Tracks per-span enter/exit count, cumulative active duration, and maximum single active
//! duration for spans targeting `"ouro_perf"` when enabled (`log.timing = true`).
//! Disabled callsites pay a single relaxed atomic load.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tracing::span::Id;
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::tls::RuntimeLogGuard;

/// Target name matched by [`TimingLayer`] (emitted by [`crate::perf_span!`]).
pub const PERF_TARGET: &str = "ouro_perf";

/// Aggregated timing statistics for one `ouro_perf` span name.
///
/// ```
/// use ouro_runtime::SpanTiming;
///
/// let stat = SpanTiming {
///     name: "ipc.call",
///     count: 3,
///     total_ns: 900,
///     max_ns: 400,
/// };
/// assert_eq!(stat.count, 3);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanTiming {
    /// Static span name.
    pub name: &'static str,
    /// Number of completed enter/exit intervals recorded.
    pub count: u64,
    /// Cumulative active duration in nanoseconds.
    pub total_ns: u64,
    /// Maximum single active duration in nanoseconds.
    pub max_ns: u64,
}

#[derive(Debug, Default, Clone, Copy)]
struct SpanStats {
    count: u64,
    total_ns: u64,
    max_ns: u64,
}

struct EnterStart {
    entered_at: Option<Instant>,
}

/// Tracing subscriber [`Layer`] that records active enter/exit durations for `ouro_perf` spans.
///
/// ```
/// use ouro_runtime::{TimingLayer, perf_span};
/// use tracing_subscriber::layer::SubscriberExt;
///
/// let layer = TimingLayer::new(true);
/// let sub = tracing_subscriber::registry().with(layer.clone());
/// tracing::subscriber::with_default(sub, || {
///     let _s = perf_span!("doc.op").entered();
/// });
/// let snap = layer.snapshot();
/// assert_eq!(snap.len(), 1);
/// assert_eq!(snap[0].name, "doc.op");
/// assert_eq!(snap[0].count, 1);
/// ```
#[derive(Debug, Clone)]
pub struct TimingLayer {
    enabled: Arc<AtomicBool>,
    stats: Arc<Mutex<BTreeMap<&'static str, SpanStats>>>,
}

impl Default for TimingLayer {
    fn default() -> Self {
        Self::new(false)
    }
}

impl TimingLayer {
    /// Construct a new [`TimingLayer`] with the given initial enabled state.
    #[must_use]
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled: Arc::new(AtomicBool::new(enabled)),
            stats: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Return whether timing capture is currently enabled.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Hot-toggle timing capture without rebuilding the subscriber.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }

    /// Return a sorted snapshot of recorded `ouro_perf` span timings (for `ouro debug timing`).
    #[must_use]
    pub fn snapshot(&self) -> Vec<SpanTiming> {
        let guard = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .iter()
            .map(|(&name, s)| SpanTiming {
                name,
                count: s.count,
                total_ns: s.total_ns,
                max_ns: s.max_ns,
            })
            .collect()
    }

    /// Clear all accumulated timing statistics.
    pub fn reset(&self) {
        let mut guard = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.clear();
    }

    /// Emit one structured `info` summary event per recorded `ouro_perf` span.
    ///
    /// Takes a snapshot under the leaf lock and releases it before emitting any tracing events.
    pub fn emit_summary(&self) {
        let entries = self.snapshot();
        if entries.is_empty() {
            return;
        }
        if let Some(_log_guard) = RuntimeLogGuard::try_enter() {
            for entry in entries {
                tracing::info!(
                    target: "ouro_perf",
                    span = entry.name,
                    count = entry.count,
                    total_us = entry.total_ns / 1_000,
                    max_us = entry.max_ns / 1_000,
                    "timing summary"
                );
            }
        }
    }

    fn record(&self, name: &'static str, elapsed_ns: u64) {
        let mut guard = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard.entry(name).or_default();
        entry.count = entry.count.saturating_add(1);
        entry.total_ns = entry.total_ns.saturating_add(elapsed_ns);
        if elapsed_ns > entry.max_ns {
            entry.max_ns = elapsed_ns;
        }
    }
}

impl<S> Layer<S> for TimingLayer
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, _attrs: &tracing::span::Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id)
            && span.metadata().target() == PERF_TARGET
        {
            span.extensions_mut()
                .insert(EnterStart { entered_at: None });
        }
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        if let Some(span) = ctx.span(id)
            && span.metadata().target() == PERF_TARGET
            && let Some(ext) = span.extensions_mut().get_mut::<EnterStart>()
        {
            ext.entered_at = Some(Instant::now());
        }
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if span.metadata().target() != PERF_TARGET {
            return;
        }
        let started = {
            let mut exts = span.extensions_mut();
            exts.get_mut::<EnterStart>()
                .and_then(|ext| ext.entered_at.take())
        };
        if let Some(start) = started
            && self.enabled.load(Ordering::Relaxed)
        {
            let elapsed_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.record(span.metadata().name(), elapsed_ns);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt;

    #[test]
    fn disabled_layer_ignores_perf_spans_and_toggle_works() {
        let layer = TimingLayer::new(false);
        assert!(!layer.is_enabled());
        let sub = tracing_subscriber::registry().with(layer.clone());
        tracing::subscriber::with_default(sub, || {
            {
                let _s = crate::perf_span!("off.span").entered();
            }
            assert!(layer.snapshot().is_empty());

            layer.set_enabled(true);
            assert!(layer.is_enabled());
            {
                let _s = crate::perf_span!("on.span").entered();
            }
            {
                let _other = tracing::debug_span!(target: "non_perf", "ignored").entered();
            }
        });
        let snap = layer.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].name, "on.span");
        assert_eq!(snap[0].count, 1);
        layer.reset();
        assert!(layer.snapshot().is_empty());
    }
}
