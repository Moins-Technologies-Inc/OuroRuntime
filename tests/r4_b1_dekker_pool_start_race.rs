//! R4-B1 regression test: barrier-free race between 3 parked `Exec::blocking` threads
//! (`blocking_max = 4`), an immediate unwrapped `ex.tokio().spawn_blocking(..)`, and
//! `ex.blocking(..).wait()` across 15 subprocess iterations (< 200ms each, 0 deadlocks).

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

#[derive(Clone, Default)]
struct ReleaseFlag {
    inner: Arc<(AtomicBool, Mutex<Vec<Waker>>)>,
}

impl ReleaseFlag {
    fn release(&self) {
        self.inner.0.store(true, Ordering::Release);
        let wakers: Vec<Waker> = {
            let mut guard = self
                .inner
                .1
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            core::mem::take(&mut *guard)
        };
        for w in wakers {
            w.wake();
        }
    }
}

impl Future for ReleaseFlag {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.0.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        self.inner
            .1
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(cx.waker().clone());
        if self.inner.0.load(Ordering::Acquire) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

fn run_child() {
    let rt = init(AppInfo {
        name: "r4-b1-child",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply blocking_max=4");

    let ex = exec().expect("exec");

    let (ready_tx, ready_rx) = mpsc::channel::<()>();
    let release_flag = ReleaseFlag::default();
    let mut parked_jobs = Vec::with_capacity(3);
    for _ in 0..3 {
        let tx = ready_tx.clone();
        let flag = release_flag.clone();
        let ex_c = ex.clone();
        parked_jobs.push(ex.blocking("r4_b1_parked", move || {
            let _sent = tx.send(());
            ex_c.run(flag, Duration::from_secs(5))
                .expect("parked wait released");
        }));
    }

    for _ in 0..3 {
        ready_rx.recv().expect("parked thread started");
    }
    // Give the 3 Exec::blocking threads a moment to park in wait_future_with_stealing.
    thread::sleep(Duration::from_millis(5));

    let (hold_tx, hold_rx) = mpsc::channel::<()>();

    // Barrier-free: immediately launch unwrapped spawn_blocking + Exec::blocking(..).wait().
    let unwrapped_jh = ex.tokio().spawn_blocking(move || {
        let _res = hold_rx.recv();
    });

    let t0 = Instant::now();
    let val = ex
        .blocking("r4_b1_probe", || 42usize)
        .wait()
        .expect("probe wait");
    let elapsed = t0.elapsed();

    release_flag.release();
    let _sent = hold_tx.send(());

    for j in parked_jobs {
        j.wait().expect("parked job join");
    }
    ex.run(
        async move {
            unwrapped_jh.await.expect("unwrapped join");
        },
        Duration::from_secs(2),
    )
    .expect("join unwrapped");

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);

    assert_eq!(val, 42);
    assert!(
        elapsed < Duration::from_millis(200),
        "R4-B1 probe took {elapsed:?} (>= 200ms)"
    );
}

#[test]
fn dekker_pool_start_race_no_deadlock() {
    if std::env::var_os("OURO_R4_B1_CHILD").is_some() {
        run_child();
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    for iter in 0..15usize {
        let mut child = Command::new(&exe)
            .env("OURO_R4_B1_CHILD", iter.to_string())
            .arg("--exact")
            .arg("dekker_pool_start_race_no_deadlock")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn r4_b1 child");

        let deadline = Instant::now() + Duration::from_millis(1500);
        let status = loop {
            if let Some(st) = child.try_wait().expect("try_wait") {
                break st;
            }
            if Instant::now() >= deadline {
                let _kill = child.kill();
                let _wait = child.wait();
                panic!("R4-B1 iteration {iter} deadlocked (> 1500ms)");
            }
            thread::sleep(Duration::from_millis(5));
        };

        assert!(
            status.success(),
            "R4-B1 iteration {iter} failed with status {status}"
        );
    }
}
