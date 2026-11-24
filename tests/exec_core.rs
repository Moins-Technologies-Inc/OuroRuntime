//! Integration tests for core `Exec`, `Job`, R10 reentrancy matrix,
//! debug slow-poll watchdog, and Spike S1 runtime-local checks
//! (`current_thread` + `block_on_local` with `!Send`, cross-thread wakeups, thread census).

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::{
    AppInfo, AppKind, ExecError, JobError, LogConfig, RunError, RuntimeConfig, exec, init,
    on_async_worker,
};

struct Gate {
    open: Mutex<bool>,
    cv: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn wait(&self, timeout: Duration) -> bool {
        let mut g = self.open.lock().unwrap();
        let deadline = Instant::now() + timeout;
        while !*g {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (next, res) = self.cv.wait_timeout(g, rem).unwrap();
            g = next;
            if res.timed_out() {
                return *g;
            }
        }
        true
    }
}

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
        assert!(
            stderr.contains("boom_async") && stderr.contains("task panicked"),
            "async task panic must emit structured ERROR log:\n{stderr}"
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

    // 2. First exec() builds current_thread runtime on ouro-async; full forbidden-prefix census.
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
        for forbidden in ["tokio-runtime-w", "zbus", "zruntime", "blocking-", "async-"] {
            assert!(
                !after.iter().any(|c| c.starts_with(forbidden)),
                "unexpected {forbidden}* thread: {after:?}"
            );
        }
    }

    // 3. Spike S1: block_on_local stays on calling thread and accepts !Send future
    //    while ouro-async drives tokio timers and cross-thread wakeups.
    let caller_tid = std::thread::current().id();
    let local_rc = Rc::new(Cell::new(10_u32));
    let local_clone = Rc::clone(&local_rc);
    let (wake_tx, wake_rx) = tokio::sync::oneshot::channel::<u32>();
    let block_entered = Gate::new();
    let be = Arc::clone(&block_entered);

    let waker = std::thread::spawn(move || {
        assert!(be.wait(Duration::from_secs(2)));
        wake_tx.send(32).expect("oneshot receiver alive");
    });

    let block_result = ex.block_on_local(async move {
        assert_eq!(std::thread::current().id(), caller_tid);
        assert!(
            on_async_worker(),
            "on_async_worker() must be true inside block_on_local poll"
        );
        assert!(
            ouro_runtime::time::timeout(Duration::from_millis(5), std::future::pending::<()>())
                .await
                .is_err(),
            "timeout must elapse on pending future"
        );
        block_entered.open();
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
        cross_elapsed < Duration::from_secs(1),
        "cross-thread async_spawn wakeup stalled: {cross_elapsed:?}"
    );

    // 5. Exec::run deadline + runtime-side drop guard + Panicked path (acceptance 10, A-F8).
    //    Run under a 2s helper-thread watchdog so any regression dropping `timeout` fails fast (R07).
    let dropped = Arc::new(AtomicBool::new(false));
    let dropped_on_async = Arc::new(AtomicBool::new(false));
    let probe = DropProbe {
        dropped: Arc::clone(&dropped),
        dropped_on_async: Arc::clone(&dropped_on_async),
    };
    let start = Instant::now();
    let ex_to = ex.clone();
    let (to_tx, to_rx) = std::sync::mpsc::sync_channel(1);
    let to_handle = std::thread::spawn(move || {
        let res = ex_to.run(
            async move {
                let _keep = probe;
                std::future::pending::<()>().await;
            },
            Duration::from_millis(30),
        );
        let _sent = to_tx.send(res);
    });
    let timed_out = to_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("Exec::run(pending(), 30ms) hung past 2s watchdog");
    to_handle.join().expect("run timeout helper join");
    let elapsed = start.elapsed();
    assert!(
        matches!(timed_out, Err(RunError::Timeout)),
        "expected Timeout, got {timed_out:?}"
    );
    assert!(
        elapsed < Duration::from_secs(1),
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
    let run_panicked = ex.run(
        async {
            panic!("exec.run deliberate panic");
        },
        Duration::from_secs(1),
    );
    assert!(
        matches!(run_panicked, Err(RunError::Panicked { .. })),
        "expected RunError::Panicked, got {run_panicked:?}"
    );

    // 6. R10 reentrancy matrix:
    // 6a (first!): Inside block_on_local on main thread — runs before async_spawn so any
    //     regression in Exec::run R10 fails fast (< 1ms) instead of deadlocking ouro-async (M13).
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

    // 6b. Inside async_spawn: on_async_worker() == true; Job::wait, Job::wait_timeout, Exec::run,
    //     and ex.enter(|| job.wait()) -> Reentrant.
    let ex_a = ex.clone();
    let (re_wait, re_wait_to, re_run, re_enter, flag_in_async) = ex
        .async_spawn("r10_async", async move {
            let flag = on_async_worker();
            let w = ex_a.blocking("inner_w", || 1_u32).wait();
            let wt = ex_a
                .blocking("inner_wt", || 1_u32)
                .wait_timeout(Duration::from_millis(50));
            let r = ex_a.run(async { 1_u32 }, Duration::from_millis(50));
            let ent = ex_a.enter(|| ex_a.blocking("inner_ent", || 1_u32).wait());
            (w, wt, r, ent, flag)
        })
        .wait()
        .expect("outer r10_async wait");
    assert!(flag_in_async);
    assert!(matches!(re_wait, Err(JobError::Reentrant { .. })));
    assert!(matches!(re_wait_to, Err(JobError::Reentrant { .. })));
    assert!(matches!(re_run, Err(RunError::Reentrant { .. })));
    assert!(matches!(re_enter, Err(JobError::Reentrant { .. })));

    // 6c. Fast-path R10 on already-completed Job::wait & Job::wait_timeout (kills R09).
    let done_gate = Gate::new();
    let dg = Arc::clone(&done_gate);
    let fast_job = ex.blocking("fast_done_wait", move || {
        dg.open();
        7_u32
    });
    assert!(done_gate.wait(Duration::from_secs(2)));
    // Run one extra quick blocking job to ensure `guard.complete(7)` has published into the slot.
    assert_eq!(ex.blocking("slot_sync", || 1_u32).wait().unwrap(), 1);
    let fast_res = ex
        .async_spawn("r10_fast_wait", async move { fast_job.wait() })
        .wait()
        .expect("outer fast_wait");
    assert!(
        matches!(fast_res, Err(JobError::Reentrant { .. })),
        "Job::wait on already-completed job must still return Reentrant on async worker"
    );

    // 6d. Unwrapped ex.tokio().spawn(...) on ouro-async enforces R10 (kills R05, tests Exec::tokio).
    let (raw_tx, raw_rx) = std::sync::mpsc::sync_channel(1);
    let ex_raw = ex.clone();
    drop(ex.tokio().spawn(async move {
        let flag = on_async_worker();
        let w = ex_raw.blocking("raw_spawn_blk", || 1_u32).wait();
        raw_tx.send((flag, w)).expect("send raw probe");
    }));
    let (raw_flag, raw_wait) = raw_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("raw tokio spawn probe");
    assert!(
        raw_flag,
        "unwrapped task on ouro-async must observe on_async_worker() == true"
    );
    assert!(matches!(raw_wait, Err(JobError::Reentrant { .. })));

    // 6e. Inside Exec::blocking: pool thread named ouro-rt-<n> (kills R03), on_async_worker() == false,
    //     Job::wait and Exec::run succeed.
    let ex_blk = ex.clone();
    let (blk_name, blk_flag, blk_wait, blk_run) = ex
        .blocking("r10_blocking", move || {
            let name = std::thread::current().name().unwrap_or("").to_owned();
            let flag = on_async_worker();
            let w = ex_blk.async_spawn("from_blk", async { 11_u32 }).wait();
            let r = ex_blk.run(async { 22_u32 }, Duration::from_secs(1));
            (name, flag, w, r)
        })
        .wait()
        .expect("blocking wait");
    assert!(
        blk_name.starts_with("ouro-rt-"),
        "expected ouro-rt-<n> thread name, got {blk_name:?}"
    );
    assert!(!blk_flag, "on_async_worker must be false on blocking pool");
    assert_eq!(blk_wait.expect("wait from blocking"), 11);
    assert_eq!(blk_run.expect("run from blocking"), 22);

    // 6f. Inside Exec::enter: on_async_worker() == false; Job::wait and Exec::run succeed.
    let (enter_flag, enter_wait, enter_run) = ex.enter(|| {
        let flag = on_async_worker();
        let w = ex.async_spawn("from_enter", async { 33_u32 }).wait();
        let r = ex.run(async { 44_u32 }, Duration::from_secs(1));
        (flag, w, r)
    });
    assert!(!enter_flag, "Exec::enter must not set async-worker flag");
    assert_eq!(enter_wait.expect("wait inside enter"), 33);
    assert_eq!(enter_run.expect("run inside enter"), 44);

    // 7. Job::IntoFuture (.await for Ok/Panicked/Cancelled), Job::detach, Job::wait_timeout (Ok & Timeout),
    //    Job::abort, Job::detach_report, task/job panic survival (A-F8 + zero-flake Gate).
    let ex_fut = ex.clone();
    let (await_ok, await_panic, await_cancel) = ex
        .async_spawn("job_into_future", async move {
            let ok = ex_fut.blocking("await_ok", || 55_u32).await;
            let pan = ex_fut
                .async_spawn("await_panic", async {
                    panic!("awaited boom");
                })
                .await;
            let can_job = ex_fut.async_spawn("await_cancel", std::future::pending::<u32>());
            can_job.abort();
            let can = ouro_runtime::time::timeout(Duration::from_secs(2), can_job)
                .await
                .expect("aborted job await hung past 2s watchdog");
            (ok, pan, can)
        })
        .wait()
        .expect("job_into_future outer");
    assert_eq!(await_ok.expect("awaited ok"), 55);
    assert!(matches!(
        await_panic,
        Err(JobError::Panicked {
            name: "await_panic",
            ..
        })
    ));
    assert!(matches!(await_cancel, Err(JobError::Cancelled)));

    let detached_done = Gate::new();
    let dd = Arc::clone(&detached_done);
    ex.async_spawn("detached_unit", async move {
        dd.open();
    })
    .detach();
    assert!(
        detached_done.wait(Duration::from_secs(2)),
        "Job::detach task must execute"
    );

    assert_eq!(
        ex.blocking("wait_timeout_ok", || 88_u32)
            .wait_timeout(Duration::from_secs(1))
            .expect("wait_timeout Ok"),
        88
    );

    let aborted = ex.async_spawn("abort_me", std::future::pending::<()>());
    aborted.abort();
    assert!(matches!(
        aborted.wait_timeout(Duration::from_secs(2)),
        Err(JobError::Cancelled)
    ));

    // Flake-free wait_timeout(Timeout): job blocks on a Gate until after wait_timeout returns!
    let slow_release = Gate::new();
    let sr = Arc::clone(&slow_release);
    let slow_job = ex.blocking("slow_timeout", move || {
        let _ = sr.wait(Duration::from_secs(5));
        1_u32
    });
    let slow_res = slow_job.wait_timeout(Duration::from_millis(10));
    slow_release.open();
    assert!(matches!(slow_res, Err(JobError::Timeout)));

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
    let report_ran = Gate::new();
    let rr = Arc::clone(&report_ran);
    ex.blocking("detach_err", move || {
        rr.open();
        Err::<(), std::io::Error>(std::io::Error::other("detached boom"))
    })
    .detach_report();
    assert!(report_ran.wait(Duration::from_secs(2)));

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

    // 9. 10 000 async spawns without thread growth (neither ouro-async nor ouro-rt-*).
    #[cfg(target_os = "linux")]
    let pool_before_burst = proc_thread_comms()
        .iter()
        .filter(|c| c.starts_with("ouro-rt-"))
        .count();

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
        let pool_after_burst = after_burst
            .iter()
            .filter(|c| c.starts_with("ouro-rt-"))
            .count();
        assert!(
            pool_after_burst <= pool_before_burst,
            "async_spawn burst must not grow pool threads ({pool_before_burst} -> {pool_after_burst})"
        );
    }

    // 10. Shutdown transitions exec() and Exec::run() to ShuttingDown without polling future (R06, A-F8).
    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert!(matches!(exec().err(), Some(ExecError::ShuttingDown)));

    let polled_after_sd = Arc::new(AtomicBool::new(false));
    let p_sd = Arc::clone(&polled_after_sd);
    let run_after_sd = ex.run(
        async move {
            p_sd.store(true, Ordering::SeqCst);
        },
        Duration::from_secs(1),
    );
    assert!(matches!(run_after_sd, Err(RunError::ShuttingDown)));
    assert!(!polled_after_sd.load(Ordering::SeqCst));
}
