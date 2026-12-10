//! Integration & property tests for Slice 5 `multicore` CPU ceiling and hot-reload (CORE-010 acceptance 9).
#![cfg(feature = "multicore")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};
use proptest::prelude::*;

#[test]
fn multicore_honours_exact_cpu_ceiling_and_hot_flips() {
    let rt = init(AppInfo {
        name: "multicore-cpu-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut cfg = RuntimeConfig::default();
    cfg.set_threads(4);
    cfg.set_multicore(true);
    rt.apply(&LogConfig::default(), &cfg)
        .expect("apply threads=4 multicore=true");

    let ex = exec().expect("exec");
    let expected_ceiling = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .min(4);

    let budget = ex.budget();
    assert!(budget.parallel, "parallel must be true when multicore=true");
    assert_eq!(budget.cpu_ceiling.get(), expected_ceiling);
    assert_eq!(budget.async_workers.get(), 1);

    // 1. Exact concurrency == expected_ceiling (barrier proves simultaneous execution).
    let barrier = Arc::new(Barrier::new(expected_ceiling));
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let mut barrier_jobs = Vec::with_capacity(expected_ceiling);
    for _ in 0..expected_ceiling {
        let b = Arc::clone(&barrier);
        let a = Arc::clone(&active);
        let m = Arc::clone(&max_active);
        barrier_jobs.push(ex.cpu("mc-barrier", move || {
            let cur = a.fetch_add(1, Ordering::AcqRel) + 1;
            m.fetch_max(cur, Ordering::AcqRel);
            b.wait();
            a.fetch_sub(1, Ordering::AcqRel);
            cur
        }));
    }
    for j in barrier_jobs {
        let cur = j.wait_timeout(Duration::from_secs(5)).expect("barrier job");
        assert!(cur <= expected_ceiling);
    }
    assert_eq!(max_active.load(Ordering::Acquire), expected_ceiling);

    // 2. Submitting 16 jobs must never exceed expected_ceiling.
    max_active.store(0, Ordering::Release);
    let mut burst = Vec::with_capacity(16);
    for _ in 0..16 {
        let a = Arc::clone(&active);
        let m = Arc::clone(&max_active);
        burst.push(ex.cpu("mc-burst", move || {
            let cur = a.fetch_add(1, Ordering::AcqRel) + 1;
            m.fetch_max(cur, Ordering::AcqRel);
            std::thread::sleep(Duration::from_millis(5));
            a.fetch_sub(1, Ordering::AcqRel);
        }));
    }
    for j in burst {
        j.wait_timeout(Duration::from_secs(5)).expect("burst job");
    }
    assert!(
        max_active.load(Ordering::Acquire) <= expected_ceiling,
        "concurrency exceeded ceiling"
    );

    // 3. Hot-flip multicore = false without restart -> ceiling drops to 1.
    cfg.set_multicore(false);
    rt.apply(&LogConfig::default(), &cfg)
        .expect("hot-flip multicore=false");
    let b_off = ex.budget();
    assert!(!b_off.parallel);
    assert_eq!(b_off.cpu_ceiling.get(), 1);

    max_active.store(0, Ordering::Release);
    let mut seq_jobs = Vec::with_capacity(8);
    for _ in 0..8 {
        let a = Arc::clone(&active);
        let m = Arc::clone(&max_active);
        seq_jobs.push(ex.cpu("mc-seq-after-off", move || {
            let cur = a.fetch_add(1, Ordering::AcqRel) + 1;
            m.fetch_max(cur, Ordering::AcqRel);
            std::thread::sleep(Duration::from_millis(5));
            a.fetch_sub(1, Ordering::AcqRel);
        }));
    }
    for j in seq_jobs {
        j.wait_timeout(Duration::from_secs(5)).expect("seq job");
    }
    assert_eq!(
        max_active.load(Ordering::Acquire),
        1,
        "concurrency must be 1 after hot-flipping multicore=false"
    );

    // 4. Hot-flip multicore = true again without restart -> ceiling returns to expected_ceiling.
    cfg.set_multicore(true);
    rt.apply(&LogConfig::default(), &cfg)
        .expect("hot-flip multicore=true again");
    let b_on = ex.budget();
    assert!(b_on.parallel);
    assert_eq!(b_on.cpu_ceiling.get(), expected_ceiling);

    let barrier2 = Arc::new(Barrier::new(expected_ceiling));
    let mut jobs2 = Vec::with_capacity(expected_ceiling);
    for _ in 0..expected_ceiling {
        let b = Arc::clone(&barrier2);
        jobs2.push(ex.cpu("mc-barrier-2", move || {
            b.wait();
        }));
    }
    for j in jobs2 {
        j.wait_timeout(Duration::from_secs(5))
            .expect("barrier2 job");
    }

    // 5. proptest: parallel cpu_map == sequential map across random sizes and min_items.
    let mut runner = proptest::test_runner::TestRunner::new(proptest::test_runner::Config {
        cases: 64,
        ..proptest::test_runner::Config::default()
    });
    let strategy = (proptest::collection::vec(any::<i32>(), 0..500), 1u32..64u32);
    runner
        .run(&strategy, |(items, min_items)| {
            let mut c = cfg.clone();
            c.set_parallel_min_items(min_items);
            rt.apply(&LogConfig::default(), &c).expect("apply");

            let expected: Vec<i64> = items
                .iter()
                .map(|&x| i64::from(x).wrapping_mul(5).wrapping_add(11))
                .collect();
            let got = ex
                .cpu_map("mc-proptest", items, |x| {
                    i64::from(x).wrapping_mul(5).wrapping_add(11)
                })
                .wait()
                .expect("cpu_map ok");
            prop_assert_eq!(got, expected);
            Ok(())
        })
        .expect("proptest parallel cpu_map");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
