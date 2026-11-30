//! Integration and property tests for Slice 2 `Exec::cpu` and `Exec::cpu_map`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, JobError, LogConfig, RuntimeConfig, exec, init};
use proptest::prelude::*;

#[test]
fn cpu_ceiling_enforced_and_not_async_worker() {
    let rt = init(AppInfo {
        name: "cpu-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. Concurrency <= 1 with multicore off; on_async_worker() == false at start of every job.
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let mut jobs = Vec::new();
    for _ in 0..8 {
        let active = Arc::clone(&active);
        let max_active = Arc::clone(&max_active);
        jobs.push(ex.cpu("cpu-ceiling-check", move || {
            assert!(
                !ouro_runtime::on_async_worker(),
                "Exec::cpu must not run with on_async_worker() == true"
            );
            let cur = active.fetch_add(1, Ordering::AcqRel) + 1;
            max_active.fetch_max(cur, Ordering::AcqRel);
            std::thread::sleep(Duration::from_millis(8));
            active.fetch_sub(1, Ordering::AcqRel);
            cur
        }));
    }
    for j in jobs {
        let cur = j.wait().expect("cpu job ok");
        assert!(cur <= 1, "cpu concurrency exceeded ceiling: {cur}");
    }
    assert_eq!(max_active.load(Ordering::Acquire), 1);

    // 2. Panicking cpu job yields JobError::Panicked and runtime stays usable.
    let panicking = ex.cpu("cpu-panic", || -> usize {
        panic!("intentional cpu panic");
    });
    assert!(matches!(
        panicking.wait(),
        Err(JobError::Panicked {
            name: "cpu-panic",
            ..
        })
    ));
    assert_eq!(
        ex.cpu("cpu-after-panic", || 42usize).wait().expect("ok"),
        42
    );

    // 3. proptest: cpu_map matches sequential map across random sizes & parallel_min_items thresholds.
    let mut runner = proptest::test_runner::TestRunner::new(proptest::test_runner::Config {
        cases: 64,
        ..proptest::test_runner::Config::default()
    });
    let strategy = (
        proptest::collection::vec(any::<i32>(), 0..300),
        1u32..128u32,
    );
    runner
        .run(&strategy, |(items, min_items)| {
            let mut rt_cfg = RuntimeConfig::default();
            rt_cfg.set_parallel_min_items(min_items);
            rt.apply(&LogConfig::default(), &rt_cfg).expect("apply");

            let expected: Vec<i64> = items
                .iter()
                .map(|&x| i64::from(x).wrapping_mul(3).wrapping_add(7))
                .collect();
            let got = ex
                .cpu_map("cpu-map-prop", items, |x| {
                    i64::from(x).wrapping_mul(3).wrapping_add(7)
                })
                .wait()
                .expect("cpu_map ok");
            prop_assert_eq!(got, expected);
            Ok(())
        })
        .expect("proptest cpu_map");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
