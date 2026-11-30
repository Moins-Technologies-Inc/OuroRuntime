//! Integration and property tests for Slice 2 `Exec::cpu` and `Exec::cpu_map`.

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant};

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
    let mut init_cfg = RuntimeConfig::default();
    init_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &init_cfg)
        .expect("apply blocking_max=4");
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

    // 4. B2 regression: nested ex.cpu -> Job::wait, Job::wait_timeout, Exec::run, and
    //    chan::recv_blocking under cpu_ceiling = 1 must not self-deadlock.
    {
        let (done_tx, done_rx) = mpsc::channel();
        let ex_b2 = ex.clone();
        std::thread::spawn(move || {
            let ex_inner = ex_b2.clone();
            let res = ex_b2
                .cpu("b2-outer", move || {
                    let v1 = ex_inner
                        .cpu("b2-inner-wait", || 10usize)
                        .wait()
                        .expect("nested cpu wait");
                    let v2 = ex_inner
                        .cpu("b2-inner-wait-timeout", || 20usize)
                        .wait_timeout(Duration::from_secs(1))
                        .expect("nested cpu wait_timeout");
                    let ex_run = ex_inner.clone();
                    let v3 = ex_inner
                        .run(
                            async move {
                                ex_run
                                    .cpu("b2-inner-run", || 30usize)
                                    .await
                                    .expect("nested cpu await")
                            },
                            Duration::from_secs(1),
                        )
                        .expect("nested cpu run");
                    let (tx, mut rx) = ouro_runtime::chan::bounded::<usize>(NonZeroUsize::MIN);
                    let prod = ex_inner.cpu("b2-inner-chan", move || {
                        tx.try_send(40usize).expect("send");
                    });
                    let v4 = rx
                        .recv_blocking()
                        .expect("nested cpu recv_blocking")
                        .expect("some");
                    prod.wait().expect("prod");
                    v1 + v2 + v3 + v4
                })
                .wait()
                .expect("b2-outer");
            let _sent = done_tx.send(res);
        });
        let total = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("B2: nested Exec::cpu deadlocked under ceiling = 1 (> 2s)");
        assert_eq!(total, 100);
    }

    // 5. M1 regression: Exec::cpu must run even while all blocking_max = 4 non-CPU
    //    Exec::blocking jobs are blocked in syscalls/barriers.
    {
        let entered = Arc::new(Barrier::new(5));
        let release = Arc::new(Barrier::new(5));
        let mut blk_jobs = Vec::with_capacity(4);
        for _ in 0..4 {
            let e = Arc::clone(&entered);
            let r = Arc::clone(&release);
            blk_jobs.push(ex.blocking("m1-blk-hold", move || {
                e.wait();
                r.wait();
            }));
        }
        entered.wait();
        let t0 = Instant::now();
        let cpu_res = ex
            .cpu("m1-cpu-under-blk-sat", || 77usize)
            .wait_timeout(Duration::from_secs(1));
        let elapsed = t0.elapsed();
        release.wait();
        for j in blk_jobs {
            j.wait().expect("blk hold");
        }
        assert_eq!(
            cpu_res.expect("M1: Exec::cpu starved by blocking_max Exec::blocking jobs"),
            77
        );
        assert!(elapsed < Duration::from_secs(1));
    }

    // 6. M1 regression: Job::abort() immediately cancels unstarted cpu and cpu_map jobs.
    {
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let e = Arc::clone(&entered);
        let r = Arc::clone(&release);
        let holder = ex.cpu("m1-abort-holder", move || {
            e.wait();
            r.wait();
        });
        entered.wait();

        let cpu_ran = Arc::new(AtomicBool::new(false));
        let cpu_ran_c = Arc::clone(&cpu_ran);
        let cancelled_cpu = ex.cpu("m1-abort-cpu", move || {
            cpu_ran_c.store(true, Ordering::Release);
            1usize
        });
        cancelled_cpu.abort();

        let map_ran = Arc::new(AtomicBool::new(false));
        let map_ran_c = Arc::clone(&map_ran);
        let cancelled_map = ex.cpu_map("m1-abort-map", vec![1u32, 2, 3, 4], move |x| {
            map_ran_c.store(true, Ordering::Release);
            x * 2
        });
        cancelled_map.abort();

        release.wait();
        holder.wait().expect("holder");

        assert!(
            matches!(cancelled_cpu.wait(), Err(JobError::Cancelled)),
            "aborted unstarted cpu job must return JobError::Cancelled"
        );
        assert!(
            !cpu_ran.load(Ordering::Acquire),
            "aborted unstarted cpu job must never run"
        );
        assert!(
            matches!(cancelled_map.wait(), Err(JobError::Cancelled)),
            "aborted unstarted cpu_map job must return JobError::Cancelled"
        );
        assert!(
            !map_ran.load(Ordering::Acquire),
            "aborted unstarted cpu_map job must never run"
        );
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
