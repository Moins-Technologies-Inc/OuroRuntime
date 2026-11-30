//! Slice 1a integration tests for Exec, Job, R10 reentrancy, block_on_local, and clean shutdown.

use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, ExecError, JobError, RunError, exec, init, on_async_worker};

fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .count()
}

#[test]
fn exec_core_lifecycle_r10_and_jobs() {
    let before = thread_count();
    let rt = init(AppInfo {
        name: "exec-core",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    assert_eq!(thread_count(), before, "init() must start no threads");
    assert!(!on_async_worker());

    let ex = exec().expect("exec");
    let threads = ex.threads();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0].name, "ouro-async");
    let budget = ex.budget();
    assert!(!budget.parallel);
    assert_eq!(budget.cpu_ceiling.get(), 1);
    assert_eq!(budget.async_workers.get(), 1);

    let v = ex
        .async_spawn("add", async { 21 + 21 })
        .wait()
        .expect("wait");
    assert_eq!(v, 42);

    let fut_val = ex
        .run(
            {
                let ex2 = ex.clone();
                async move {
                    ex2.async_spawn("inner", async { 99u32 })
                        .await
                        .expect("await job")
                }
            },
            Duration::from_secs(2),
        )
        .expect("run");
    assert_eq!(fut_val, 99);

    let ready_job = ex.async_spawn("ready", async { 7u32 });
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(ready_job.wait_timeout(Duration::ZERO).expect("ready"), 7);

    let pend_job = ex.async_spawn("pend", std::future::pending::<()>());
    assert!(matches!(
        pend_job.wait_timeout(Duration::ZERO),
        Err(JobError::Timeout)
    ));

    let max_job = ex.async_spawn("max", async { 11u32 });
    assert_eq!(max_job.wait_timeout(Duration::MAX).expect("max"), 11);

    let abort_job = ex.async_spawn("abort", std::future::pending::<()>());
    abort_job.abort();
    assert!(matches!(abort_job.wait(), Err(JobError::Cancelled)));

    let detached_flag = Arc::new(AtomicBool::new(false));
    let f2 = Arc::clone(&detached_flag);
    ex.async_spawn("detach", async move {
        f2.store(true, Ordering::Release);
    })
    .detach();
    let start = Instant::now();
    while !detached_flag.load(Ordering::Acquire) && start.elapsed() < Duration::from_secs(2) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(detached_flag.load(Ordering::Acquire));

    ex.async_spawn("detach_err", async {
        Err::<(), std::io::Error>(std::io::Error::other("expected detach_report error"))
    })
    .detach_report();

    let dropped = Arc::new(AtomicBool::new(false));
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let d2 = Arc::clone(&dropped);
    let t0 = Instant::now();
    let res = ex.run(
        async move {
            let _g = DropFlag(d2);
            std::future::pending::<()>().await;
        },
        Duration::from_millis(30),
    );
    assert!(matches!(res, Err(RunError::Timeout)));
    assert!(t0.elapsed() < Duration::from_millis(500));
    assert!(
        dropped.load(Ordering::Acquire),
        "future must be dropped on timeout"
    );

    let run_max = ex.run(async { 123u32 }, Duration::MAX).expect("run max");
    assert_eq!(run_max, 123);

    let run_panic = ex.run(
        async {
            panic!("intentional run panic");
        },
        Duration::from_secs(2),
    );
    assert!(matches!(run_panic, Err(RunError::Panicked { .. })));

    let ex_b = ex.clone();
    let blocking_res = ex
        .blocking("blk", move || {
            assert!(!on_async_worker());
            ex_b.async_spawn("from_blk", async { 5u32 })
                .wait()
                .expect("sync wait in blocking")
        })
        .wait()
        .expect("blocking wait");
    assert_eq!(blocking_res, 5);

    let ex_r10 = ex.clone();
    ex.run(
        async move {
            assert!(on_async_worker());
            let j = ex_r10.async_spawn("r10_ready", async { 1u32 });
            assert!(matches!(j.wait(), Err(JobError::Reentrant { .. })));
            assert!(matches!(
                ex_r10.run(async { 1u32 }, Duration::from_secs(1)),
                Err(RunError::Reentrant { .. })
            ));
        },
        Duration::from_secs(2),
    )
    .expect("r10 async");

    let caller_tid = std::thread::current().id();
    let local_rc = Rc::new(55u32);
    let ex_bol = ex.clone();
    let bol_val = ex.block_on_local(async move {
        assert_eq!(std::thread::current().id(), caller_tid);
        assert!(on_async_worker());
        let j = ex_bol.async_spawn("r10_bol", async { 2u32 });
        assert!(matches!(j.wait(), Err(JobError::Reentrant { .. })));
        *local_rc
    });
    assert_eq!(bol_val, 55);
    assert!(!on_async_worker());

    let entered = ex.enter(|| {
        assert!(!on_async_worker());
        assert!(tokio::runtime::Handle::try_current().is_ok());
        ex.async_spawn("entered", async { 8u32 })
            .wait()
            .expect("wait in enter")
    });
    assert_eq!(entered, 8);

    let panic_job = ex.async_spawn("panic_task", async {
        panic!("boom");
    });
    assert!(matches!(
        panic_job.wait(),
        Err(JobError::Panicked {
            name: "panic_task",
            ..
        })
    ));
    assert_eq!(
        ex.async_spawn("after_panic", async { 1u32 })
            .wait()
            .unwrap(),
        1
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);

    assert!(matches!(exec(), Err(ExecError::ShuttingDown)));
    assert!(matches!(
        ex.async_spawn("post", async { 1u32 }).wait(),
        Err(JobError::ShuttingDown)
    ));
    assert!(matches!(
        ex.blocking("post_blk", || 1u32).wait(),
        Err(JobError::ShuttingDown)
    ));
    assert!(matches!(
        ex.run(async { 1u32 }, Duration::from_secs(1)),
        Err(RunError::ShuttingDown)
    ));

    let pan = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ex.block_on_local(async { 1u32 });
    }));
    assert!(pan.is_err());
}
