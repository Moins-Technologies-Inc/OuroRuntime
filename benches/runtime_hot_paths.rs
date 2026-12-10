//! Criterion benchmarks for `ouro-runtime` hot paths (CORE-010 §7 / issue #6).
//!
//! Covers:
//! - disabled `perf_span!` (< 5 ns)
//! - disabled `log::trace!` (< 5 ns)
//! - `TimingLayer` disabled vs enabled overhead (`--features timing`)
//! - `Exec::run` round trip
//! - `Exec::async_spawn` cost
//! - `Exec::cpu_map` crossover (calibrates `runtime.parallel_min_items`)
//! - cold `tokio::runtime::Builder::new_current_thread()` build time (< 2 ms target)

use core::hint::black_box;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use ouro_runtime::{AppInfo, AppKind, Level, LogConfig, RuntimeConfig, exec, init, perf_span};

fn heavy_mix(mut x: u64) -> u64 {
    for _ in 0..256 {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        x ^= x >> 33;
    }
    x
}

fn bench_runtime_hot_paths(c: &mut Criterion) {
    let Ok(rt) = init(AppInfo {
        name: "ouro-runtime-bench",
        version: "0.1.0",
        kind: AppKind::Test,
    }) else {
        return;
    };

    // Set base level to Info so `perf_span!` (debug) and `log::trace!` are disabled on fast-path.
    let mut log_cfg = LogConfig::default();
    log_cfg.set_level(Level::Info);
    log_cfg.set_timing(false);
    #[cfg(feature = "multicore")]
    let rt_cfg = {
        let mut cfg = RuntimeConfig::default();
        cfg.set_multicore(true);
        cfg.set_threads(0);
        cfg
    };
    #[cfg(not(feature = "multicore"))]
    let rt_cfg = RuntimeConfig::default();
    if rt.apply(&log_cfg, &rt_cfg).is_err() {
        let _ = rt.shutdown();
        return;
    }

    // 1. Disabled perf_span! fast path (< 5 ns target)
    c.bench_function("perf_span_disabled", |b| {
        b.iter(|| {
            let span = perf_span!("bench.disabled", val = black_box(42u64));
            let _enter = span.enter();
            black_box(());
        });
    });

    // 2. Disabled log::trace! fast path (< 5 ns target)
    c.bench_function("log_trace_disabled", |b| {
        b.iter(|| {
            log::trace!("bench disabled trace {}", black_box(42u64));
        });
    });

    // 3. TimingLayer overhead when `--features timing` is enabled
    #[cfg(feature = "timing")]
    {
        use ouro_runtime::TimingLayer;
        use tracing_subscriber::layer::SubscriberExt;

        let disabled_layer = TimingLayer::new(false);
        let sub_off = tracing_subscriber::registry().with(disabled_layer);
        tracing::subscriber::with_default(sub_off, || {
            c.bench_function("timing_layer_perf_span_disabled", |b| {
                b.iter(|| {
                    let _s = perf_span!("bench.timing.off").entered();
                    black_box(());
                });
            });
        });

        let enabled_layer = TimingLayer::new(true);
        let sub_on = tracing_subscriber::registry().with(enabled_layer.clone());
        tracing::subscriber::with_default(sub_on, || {
            c.bench_function("timing_layer_perf_span_enabled", |b| {
                b.iter(|| {
                    let _s = perf_span!("bench.timing.on").entered();
                    black_box(());
                });
            });
        });
        enabled_layer.reset();
    }

    // 4. Cold current_thread tokio runtime build (< 2 ms target)
    c.bench_function("cold_current_thread_runtime_build", |b| {
        b.iter(|| {
            if let Ok(built) = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()
            {
                black_box(&built);
            }
        });
    });

    let Ok(ex) = exec() else {
        let _ = rt.shutdown();
        return;
    };

    // 5. Exec::run round trip
    c.bench_function("exec_run_round_trip", |b| {
        b.iter(|| {
            if let Ok(v) = ex.run(async { black_box(42u64) }, Duration::from_secs(1)) {
                black_box(v);
            }
        });
    });

    // 6. Exec::async_spawn + wait cost
    c.bench_function("async_spawn_and_wait", |b| {
        b.iter(|| {
            if let Ok(v) = ex
                .async_spawn("bench.spawn", async { black_box(42u64) })
                .wait()
            {
                black_box(v);
            }
        });
    });

    // 7. cpu_map crossover across input sizes (calibrates parallel_min_items)
    let mut group = c.benchmark_group("cpu_map_crossover");
    for size in [32usize, 64, 128, 256, 1_024] {
        let input: Vec<u64> = (0..size as u64).collect();
        group.bench_with_input(BenchmarkId::new("seq", size), &input, |b, data| {
            b.iter(|| {
                let out: Vec<u64> = data.iter().copied().map(heavy_mix).collect();
                black_box(out);
            });
        });
        group.bench_with_input(BenchmarkId::new("cpu_map", size), &input, |b, data| {
            b.iter(|| {
                if let Ok(out) = ex.cpu_map("bench.cpumap", data.clone(), heavy_mix).wait() {
                    black_box(out);
                }
            });
        });
    }
    group.finish();

    let _ = rt.shutdown();
}

criterion_group!(benches, bench_runtime_hot_paths);
criterion_main!(benches);
