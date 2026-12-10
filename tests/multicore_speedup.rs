//! Integration test verifying `threads = 0` (`min(available_parallelism, 8)`) and >= 3x
//! parallel `cpu_map` speedup on a multi-core build host (CORE-010 acceptance 9).
#![cfg(feature = "multicore")]

use std::time::Instant;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

fn heavy_mix(mut x: u64) -> u64 {
    for _ in 0..16_000 {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        x ^= x >> 33;
    }
    x
}

#[test]
fn default_threads_zero_resolves_ceiling_and_achieves_parallel_speedup() {
    let rt = init(AppInfo {
        name: "multicore-speedup-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut cfg = RuntimeConfig::default();
    cfg.set_threads(0);
    cfg.set_multicore(true);
    cfg.set_parallel_min_items(64);
    rt.apply(&LogConfig::default(), &cfg).expect("apply");

    let ex = exec().expect("exec");
    let avail = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    let expected_ceiling = avail.clamp(1, 8);
    assert_eq!(ex.budget().cpu_ceiling.get(), expected_ceiling);

    // Warm up the blocking pool once so cold OS thread creation does not skew the ratio.
    let _ = ex
        .cpu_map("speedup-warmup", (0..512u64).collect(), |x| {
            x.wrapping_mul(3)
        })
        .wait()
        .expect("warmup");

    let items: Vec<u64> = (0..4_096u64).collect();

    // Sequential baseline
    let t_seq = Instant::now();
    let seq_out: Vec<u64> = items.iter().copied().map(heavy_mix).collect();
    let seq_elapsed = t_seq.elapsed();

    // Parallel cpu_map
    let t_par = Instant::now();
    let par_out = ex
        .cpu_map("speedup-bench", items, heavy_mix)
        .wait()
        .expect("parallel cpu_map");
    let par_elapsed = t_par.elapsed();

    assert_eq!(par_out, seq_out);

    if expected_ceiling >= 4 {
        let speedup = seq_elapsed.as_secs_f64() / par_elapsed.as_secs_f64().max(1e-9);
        assert!(
            speedup >= 3.0,
            "expected >= 3.0x parallel speedup with ceiling={expected_ceiling}; got {speedup:.2}x (seq={seq_elapsed:?}, par={par_elapsed:?})"
        );
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
