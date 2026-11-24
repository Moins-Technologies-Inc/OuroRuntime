use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use super::{Exec, ExecInner, join_driver};
use crate::reentrancy::{AsyncWorkerGuard, on_async_worker};

/// White-box test killing reviewer mutants R04 and R15 (I7):
/// poison the single blocking pool thread's TLS flag to `true`, then prove both
/// `Exec::blocking` and `Exec::serial` explicitly clear `on_async_worker()` to `false`.
#[test]
fn blocking_and_serial_clear_dirty_r10_flag_on_reused_pool_thread() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .thread_keep_alive(Duration::from_secs(30))
        .build()
        .expect("build isolated test runtime");

    let ex = Exec {
        inner: Arc::new(ExecInner {
            handle: rt.handle().clone(),
            tasks_live: Arc::new(AtomicUsize::new(0)),
            threads: Arc::new(Mutex::new(Vec::new())),
            driver: Mutex::new(None),
            driver_exited: Arc::new((Mutex::new(false), Condvar::new())),
        }),
    };

    // Poison the single pool thread's R10 TLS flag directly on the tokio blocking pool
    // (bypassing `Exec::blocking`'s own guard) and leak the guard.
    let tid1 = rt
        .block_on(rt.handle().spawn_blocking(|| {
            std::mem::forget(AsyncWorkerGuard::enter(true));
            assert!(on_async_worker());
            std::thread::current().id()
        }))
        .expect("poison blocking pool thread");

    // Subsequent Exec::blocking on the same reused pool thread must clear the flag (R04).
    let (tid2, flag_in_blocking) = ex
        .blocking("check_blocking_clear", || {
            (std::thread::current().id(), on_async_worker())
        })
        .wait()
        .expect("check blocking job");
    assert_eq!(tid1, tid2, "1-thread blocking pool must reuse the thread");
    assert!(
        !flag_in_blocking,
        "Exec::blocking must clear dirty R10 flag on reused pool thread"
    );

    // Poison again directly on the tokio blocking pool, then verify Exec::serial clears it (R15).
    let tid3 = rt
        .block_on(rt.handle().spawn_blocking(|| {
            std::mem::forget(AsyncWorkerGuard::enter(true));
            assert!(on_async_worker());
            std::thread::current().id()
        }))
        .expect("poison pool thread for serial");
    assert_eq!(tid1, tid3);

    let done = Arc::new((
        Mutex::new(None::<(std::thread::ThreadId, bool)>),
        Condvar::new(),
    ));
    let done_c = Arc::clone(&done);
    let serial = ex.serial(
        "check_serial_clear",
        NonZeroUsize::new(2).unwrap(),
        (),
        move |_, batch| {
            for _ in batch.drain() {
                let mut g = done_c.0.lock().unwrap();
                *g = Some((std::thread::current().id(), on_async_worker()));
                done_c.1.notify_all();
            }
        },
    );
    serial.try_send(()).expect("send to serial");

    let mut g = done.0.lock().unwrap();
    while g.is_none() {
        let (next, res) = done.1.wait_timeout(g, Duration::from_secs(2)).unwrap();
        g = next;
        assert!(!res.timed_out(), "serial batch did not run");
    }
    let (tid4, flag_in_serial) = g.unwrap();
    assert_eq!(
        tid1, tid4,
        "serial must reuse the same 1-thread pool thread"
    );
    assert!(
        !flag_in_serial,
        "Exec::serial must clear dirty R10 flag on reused pool thread"
    );

    // Ensure blocking pool thread's flag is clean before shutting down the local runtime.
    let clean = Arc::new(AtomicBool::new(false));
    let clean_c = Arc::clone(&clean);
    ex.blocking("restore_clean", move || {
        let _ = AsyncWorkerGuard::enter(false);
        clean_c.store(!on_async_worker(), Ordering::SeqCst);
    })
    .wait()
    .expect("restore");
    assert!(clean.load(Ordering::SeqCst));
    rt.shutdown_timeout(Duration::from_secs(1));
}

/// White-box test killing Track B mutant D25: a panicking `ouro-async` driver join must
/// return `timed_out = true` and mark `driver_exited = true` so waiters unblock.
#[test]
fn panicking_driver_join_sets_timed_out_true() {
    let join = std::thread::spawn(|| -> bool {
        panic!("simulated ouro-async driver panic");
    });
    let driver_exited = (Mutex::new(false), Condvar::new());

    let timed_out = join_driver(join, &driver_exited);
    assert!(
        timed_out,
        "driver thread panic during shutdown must set timed_out = true"
    );
    assert!(
        *driver_exited.0.lock().unwrap(),
        "driver_exited must be set to true even when driver panics"
    );
}

/// White-box test killing Track B mutant D11 (I5): `Exec::run` must increment `tasks_live`
/// *before* the spawned future is polled for the first time.
#[test]
fn exec_run_increments_tasks_live_before_first_poll() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("build isolated runtime");

    let tasks_live = Arc::new(AtomicUsize::new(0));
    let ex = Exec {
        inner: Arc::new(ExecInner {
            handle: rt.handle().clone(),
            tasks_live: Arc::clone(&tasks_live),
            threads: Arc::new(Mutex::new(Vec::new())),
            driver: Mutex::new(None),
            driver_exited: Arc::new((Mutex::new(false), Condvar::new())),
        }),
    };

    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let helper = std::thread::spawn(move || {
        let _sent = ready_tx.send(());
        ex.run(async { 42_u32 }, Duration::from_secs(2))
    });
    ready_rx.recv().expect("helper started");

    // Do NOT drive `rt` yet: poll `tasks_live` until the helper spawns the future.
    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    while tasks_live.load(Ordering::Acquire) == 0 && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        tasks_live.load(Ordering::Acquire),
        1,
        "Exec::run must increment tasks_live BEFORE first poll of the spawned future"
    );

    // Now drive the runtime once so the queued task completes and the helper joins cleanly.
    rt.block_on(async {
        tokio::task::yield_now().await;
    });
    assert_eq!(helper.join().expect("helper join").expect("run ok"), 42);
    assert_eq!(tasks_live.load(Ordering::Acquire), 0);
    rt.shutdown_timeout(Duration::from_secs(1));
}
