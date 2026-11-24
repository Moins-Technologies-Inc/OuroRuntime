//! Integration tests for core `Exec`, `Job`, R10 reentrancy matrix,
//! debug slow-poll watchdog, and Spike S1 runtime-local checks
//! (`current_thread` + `block_on_local` with `!Send`, cross-thread wakeups, thread census).

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::{
    AppInfo, AppKind, ExecError, JobError, LogConfig, RunError, RuntimeConfig, exec, init,
    on_async_worker,
};

#[cfg(target_os = "linux")]
fn proc_thread_comms() -> Vec<String> {
    std::fs::read_dir("/proc/self/task")
        .expect("read /proc/self/task")
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| std::fs::read_to_string(entry.path().join("comm")).ok())
        .map(|s| s.trim().to_owned())
        .collect()
}

struct DropProbe {
    dropped: Arc<AtomicBool>,
    dropped_on_async: Arc<AtomicBool>,
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.dropped_on_async
            .store(on_async_worker(), Ordering::SeqCst);
        self.dropped.store(true, Ordering::SeqCst);
    }
}

struct SlowPollOnce {
    polled: bool,
    sleep: Duration,
}

impl Future for SlowPollOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        if !self.polled {
            self.polled = true;
            std::thread::sleep(self.sleep);
        }
        Poll::Ready(())
    }
}

#[test]
fn exec_core_r10_matrix_and_spike_s1_runtime_local_checks() {
    if std::env::var_os("OURO_EXEC_CORE_CHILD").is_none() {
        let exe = std::env::current_exe().expect("current_exe");
        let output = std::process::Command::new(exe)
            .arg("--exact")
            .arg("exec_core_r10_matrix_and_spike_s1_runtime_local_checks")
            .arg("--nocapture")
            .env("OURO_EXEC_CORE_CHILD", "1")
            .env("OURO_TEST_LOG", "1")
            .output()
            .expect("spawn exec_core child");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "exec_core child failed ({:?})\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            stderr
        );
        assert!(
            stderr.contains("detached boom") && stderr.contains("error reported"),
            "detach_report must emit ERROR event on stderr:\n{stderr}"
        );
        #[cfg(debug_assertions)]
        assert!(
            stderr.contains("slow_poll_probe") && stderr.contains("slow future poll"),
            "expected slow future poll warning on stderr:\n{stderr}"
        );
        return;
    }

    let rt = init(AppInfo {
        name: "exec_core_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init must succeed");

    // Configure debug slow-poll threshold explicitly.
    let rt_cfg: RuntimeConfig =
        toml_edit::de::from_str("slow_poll_warn_ms = 5\n").expect("parse rt cfg");
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply config");

    // 1. Lazy start: before exec(), no ouro-async thread exists.
    #[cfg(target_os = "linux")]
    {
        let before = proc_thread_comms();
        assert!(
            !before.iter().any(|c| c == "ouro-async"),
            "ouro-async must not exist before exec(): {before:?}"
        );
    }

    // 2. First exec() builds current_thread runtime on ouro-async.
    let ex = exec().expect("exec() after init() must succeed");
    assert_eq!(ex.budget().async_workers.get(), 1);
    assert!(!ex.budget().parallel);

    let registered = ex.threads();
    assert!(
        registered.iter().any(|t| t.name == "ouro-async"),
        "ouro-async missing from Exec::threads(): {registered:?}"
    );

    #[cfg(target_os = "linux")]
    {
        let after = proc_thread_comms();
        let async_count = after.iter().filter(|c| c.as_str() == "ouro-async").count();
        assert_eq!(
            async_count, 1,
            "expected exactly one ouro-async thread, got {after:?}"
        );
        assert!(
            !after.iter().any(|c| c.starts_with("tokio-runtime-w")),
            "unexpected tokio-runtime-w* thread: {after:?}"
        );
    }

    // 3. Spike S1: block_on_local stays on calling thread and accepts !Send future
    //    while ouro-async drives tokio timers and cross-thread wakeups.
    let caller_tid = std::thread::current().id();
    let local_rc = Rc::new(Cell::new(10_u32));
    let local_clone = Rc::clone(&local_rc);
    let (wake_tx, wake_rx) = tokio::sync::oneshot::channel::<u32>();

    let waker = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(10));
        wake_tx.send(32).expect("oneshot receiver alive");
    });

    let block_result = ex.block_on_local(async move {
        assert_eq!(std::thread::current().id(), caller_tid);
        assert!(
            on_async_worker(),
            "on_async_worker() must be true inside block_on_local poll"
        );
        assert!(
            ouro_runtime::time::timeout(Duration::from_millis(5), std::future::pending::<()>(),)
                .await
                .is_err(),
            "timeout must elapse on pending future"
        );
        let received = wake_rx.await.expect("oneshot wakeup");
        assert_eq!(std::thread::current().id(), caller_tid);
        local_clone.set(local_clone.get() + received);
        local_clone.get()
    });
    waker.join().expect("waker thread");
    assert_eq!(block_result, 42);
    assert_eq!(local_rc.get(), 42);
    assert!(
        !on_async_worker(),
        "on_async_worker() must be restored to false after block_on_local"
    );

    // 4. Spike S1: cross-thread async_spawn wakeup after ouro-async parks.
    std::thread::sleep(Duration::from_millis(20));
    let ex_cross = ex.clone();
    let cross_elapsed = std::thread::spawn(move || {
        let start = Instant::now();
        let val = ex_cross
            .async_spawn("cross_thread_wakeup", async { 77_u32 })
            .wait()
            .expect("cross-thread async_spawn wait");
        assert_eq!(val, 77);
        start.elapsed()
    })
    .join()
    .expect("cross-thread join");
    assert!(
        cross_elapsed < Duration::from_millis(200),
        "cross-thread async_spawn wakeup stalled: {cross_elapsed:?}"
    );

    // 5. Exec::run deadline + runtime-side drop guard (acceptance 10).
    let dropped = Arc::new(AtomicBool::new(false));
    let dropped_on_async = Arc::new(AtomicBool::new(false));
    let probe = DropProbe {
        dropped: Arc::clone(&dropped),
        dropped_on_async: Arc::clone(&dropped_on_async),
    };
    let start = Instant::now();
    let timed_out = ex.run(
        async move {
            let _keep = probe;
            std::future::pending::<()>().await;
        },
        Duration::from_millis(30),
    );
    let elapsed = start.elapsed();
    assert!(
        matches!(timed_out, Err(RunError::Timeout)),
        "expected Timeout, got {timed_out:?}"
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "run timeout took too long: {elapsed:?}"
    );
    assert!(dropped.load(Ordering::SeqCst), "future must be dropped");
    assert!(
        dropped_on_async.load(Ordering::SeqCst),
        "future must be dropped on the runtime"
    );
    assert_eq!(
        ex.run(async { 99_u32 }, Duration::from_secs(1)).unwrap(),
        99
    );

    // 6. R10 reentrancy matrix:
    // 6a. Inside async_spawn: on_async_worker() == true; Job::wait, Job::wait_timeout, Exec::run -> Reentrant.
    let ex_a = ex.clone();
    let (re_wait, re_wait_to, re_run, flag_in_async) = ex
        .async_spawn("r10_async", async move {
            let flag = on_async_worker();
            let w = ex_a.blocking("inner_w", || 1_u32).wait();
            let wt = ex_a
                .blocking("inner_wt", || 1_u32)
                .wait_timeout(Duration::from_millis(50));
            let r = ex_a.run(async { 1_u32 }, Duration::from_millis(50));
            (w, wt, r, flag)
        })
        .wait()
        .expect("outer r10_async wait");
    assert!(flag_in_async);
    assert!(matches!(re_wait, Err(JobError::Reentrant { .. })));
    assert!(matches!(re_wait_to, Err(JobError::Reentrant { .. })));
    assert!(matches!(re_run, Err(RunError::Reentrant { .. })));

    // 6b. Inside block_on_local: Job::wait and Exec::run -> Reentrant; nested block_on_local panics.
    let ex_b = ex.clone();
    let (b_wait, b_run, b_panic) = ex.block_on_local(async move {
        let w = ex_b.blocking("b_w", || 1_u32).wait();
        let r = ex_b.run(async { 1_u32 }, Duration::from_millis(50));
        let p = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ex_b.block_on_local(async { 1_u32 })
        }));
        (w, r, p)
    });
    assert!(matches!(b_wait, Err(JobError::Reentrant { .. })));
    assert!(matches!(b_run, Err(RunError::Reentrant { .. })));
    let panic_payload = b_panic.expect_err("nested block_on_local must panic");
    let panic_msg = panic_payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic_payload.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        panic_msg.contains("ouro_runtime::Exec::block_on_local called from an async worker"),
        "expected Ouro reentrancy panic message, got: {panic_msg:?}"
    );

    // 6c. Inside Exec::blocking: on_async_worker() == false; Job::wait and Exec::run succeed.
    let ex_blk = ex.clone();
    let (blk_flag, blk_wait, blk_run) = ex
        .blocking("r10_blocking", move || {
            let flag = on_async_worker();
            let w = ex_blk.async_spawn("from_blk", async { 11_u32 }).wait();
            let r = ex_blk.run(async { 22_u32 }, Duration::from_secs(1));
            (flag, w, r)
        })
        .wait()
        .expect("blocking wait");
    assert!(!blk_flag, "on_async_worker must be false on blocking pool");
    assert_eq!(blk_wait.expect("wait from blocking"), 11);
    assert_eq!(blk_run.expect("run from blocking"), 22);

    // 6d. Inside Exec::enter: on_async_worker() == false; Job::wait and Exec::run succeed.
    let (enter_flag, enter_wait, enter_run) = ex.enter(|| {
        let flag = on_async_worker();
        let w = ex.async_spawn("from_enter", async { 33_u32 }).wait();
        let r = ex.run(async { 44_u32 }, Duration::from_secs(1));
        (flag, w, r)
    });
    assert!(!enter_flag, "Exec::enter must not set async-worker flag");
    assert_eq!(enter_wait.expect("wait inside enter"), 33);
    assert_eq!(enter_run.expect("run inside enter"), 44);

    // 7. Job::abort, Job::wait_timeout, Job::detach_report, task/job panic survival.
    let aborted = ex.async_spawn("abort_me", std::future::pending::<()>());
    aborted.abort();
    assert!(matches!(aborted.wait(), Err(JobError::Cancelled)));

    let slow_job = ex.blocking("slow_timeout", || {
        std::thread::sleep(Duration::from_millis(80));
        1_u32
    });
    assert!(matches!(
        slow_job.wait_timeout(Duration::from_millis(10)),
        Err(JobError::Timeout)
    ));

    let panic_async = ex.async_spawn("boom_async", async {
        panic!("async task boom");
    });
    assert!(matches!(
        panic_async.wait(),
        Err(JobError::Panicked {
            name: "boom_async",
            ..
        })
    ));

    let panic_blk = ex.blocking("boom_blocking", || -> u32 {
        panic!("blocking job boom");
    });
    assert!(matches!(
        panic_blk.wait(),
        Err(JobError::Panicked {
            name: "boom_blocking",
            ..
        })
    ));

    // detach_report logs an ERROR event for a returned Err (verified on child stderr).
    let report_ran = Arc::new(AtomicBool::new(false));
    let rr = Arc::clone(&report_ran);
    ex.blocking("detach_err", move || {
        rr.store(true, Ordering::SeqCst);
        Err::<(), std::io::Error>(std::io::Error::other("detached boom"))
    })
    .detach_report();
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while !report_ran.load(Ordering::SeqCst) && Instant::now() < wait_deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(report_ran.load(Ordering::SeqCst));

    // 8. Debug slow-poll watchdog warning (verified on child stderr).
    #[cfg(debug_assertions)]
    {
        ex.async_spawn(
            "slow_poll_probe",
            SlowPollOnce {
                polled: false,
                sleep: Duration::from_millis(25),
            },
        )
        .wait()
        .expect("slow poll probe");
    }

    // 9. 10 000 async spawns without thread growth.
    let counter = Arc::new(AtomicUsize::new(0));
    let mut jobs = Vec::with_capacity(10_000);
    for _ in 0..10_000 {
        let c = Arc::clone(&counter);
        jobs.push(ex.async_spawn("burst", async move {
            c.fetch_add(1, Ordering::Relaxed);
        }));
    }
    for job in jobs {
        job.wait().expect("burst task");
    }
    assert_eq!(counter.load(Ordering::Relaxed), 10_000);
    #[cfg(target_os = "linux")]
    {
        let after_burst = proc_thread_comms();
        let async_count = after_burst
            .iter()
            .filter(|c| c.as_str() == "ouro-async")
            .count();
        assert_eq!(
            async_count, 1,
            "thread growth on async_spawn: {after_burst:?}"
        );
    }

    // 10. Shutdown transitions exec() to ShuttingDown.
    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert!(matches!(exec().err(), Some(ExecError::ShuttingDown)));
}
