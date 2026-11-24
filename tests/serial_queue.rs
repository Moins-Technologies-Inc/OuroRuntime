//! Tests for bounded FIFO `Serial` and `Batch` (CORE-010 acceptance 14, F26, R10; flake-free).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::queue::{Coalescing, Item};
use ouro_runtime::{
    AppInfo, AppKind, LogConfig, RuntimeConfig, SendError, exec, init, on_async_worker,
};

struct Gate {
    flag: Mutex<bool>,
    cv: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            flag: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn open(&self) {
        *self.flag.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn wait(&self, timeout: Duration) -> bool {
        let mut guard = self.flag.lock().unwrap();
        let deadline = Instant::now() + timeout;
        while !*guard {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return false;
            }
            let (g, res) = self.cv.wait_timeout(guard, rem).unwrap();
            guard = g;
            if res.timed_out() {
                return *guard;
            }
        }
        true
    }
}

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(pred(), "condition not satisfied within {timeout:?}");
}

#[test]
fn serial_fifo_capacity_leftovers_restarts_drop_and_r10() {
    let rt = init(AppInfo {
        name: "serial_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. Creating an idle Serial spawns no pool thread.
    #[cfg(target_os = "linux")]
    let pool_before = std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|e| e.ok())
        .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
        .filter(|c| c.trim().starts_with("ouro-rt-"))
        .count();
    let _idle: ouro_runtime::Serial<u32> =
        ex.serial("idle_serial", NonZeroUsize::new(4).unwrap(), (), |_, _| {});
    #[cfg(target_os = "linux")]
    {
        let pool_after = std::fs::read_dir("/proc/self/task")
            .unwrap()
            .filter_map(|e| e.ok())
            .filter_map(|e| std::fs::read_to_string(e.path().join("comm")).ok())
            .filter(|c| c.trim().starts_with("ouro-rt-"))
            .count();
        assert_eq!(pool_after, pool_before, "idle Serial must spawn no thread");
    }

    // 2. FIFO batching + Full at capacity without blocking + Batch::is_empty().
    let batch1_started = Gate::new();
    let batch1_release = Gate::new();
    let batches: Arc<Mutex<Vec<Vec<u32>>>> = Arc::new(Mutex::new(Vec::new()));
    let b1_s = Arc::clone(&batch1_started);
    let b1_r = Arc::clone(&batch1_release);
    let batches_c = Arc::clone(&batches);
    let serial = ex.serial(
        "fifo_cap",
        NonZeroUsize::new(4).unwrap(),
        0_usize,
        move |call_no, batch| {
            *call_no += 1;
            assert!(!batch.is_empty(), "batch must not be empty before drain");
            let got: Vec<u32> = batch.drain().collect();
            assert!(batch.is_empty(), "batch must be empty after full drain");
            batches_c.lock().unwrap().push(got);
            if *call_no == 1 {
                b1_s.open();
                assert!(b1_r.wait(Duration::from_secs(5)));
            }
        },
    );

    serial.try_send(1).expect("send 1");
    assert!(batch1_started.wait(Duration::from_secs(2)));

    // While batch 1 is blocked on a 5s Gate, enqueue capacity (4) items;
    // 5th (and 6th, rate-limited warn) must return Full without blocking.
    for v in 2..=5 {
        serial.try_send(v).expect("within capacity");
    }
    assert_eq!(serial.len(), 4);
    assert_eq!(serial.try_send(99), Err(SendError::Full(99)));
    let t0 = Instant::now();
    let overflow2 = serial.try_send(100);
    let send_elapsed = t0.elapsed();
    assert_eq!(overflow2, Err(SendError::Full(100)));
    assert!(
        send_elapsed < Duration::from_millis(50),
        "try_send must never block while batch 1 is held: {send_elapsed:?}"
    );

    batch1_release.open();
    wait_until(Duration::from_secs(2), || {
        batches.lock().unwrap().len() == 2
    });
    let recorded = batches.lock().unwrap().clone();
    assert_eq!(recorded, vec![vec![1], vec![2, 3, 4, 5]]);
    assert!(serial.is_empty());

    // 3. Multi-item partial drain (F26) + Full during leftover overflow + 0-drain non-spin (A-F8).
    let g1_s = Gate::new();
    let g1_r = Gate::new();
    let g2_s = Gate::new();
    let g2_r = Gate::new();
    let f26_batches: Arc<Mutex<Vec<Vec<u32>>>> = Arc::new(Mutex::new(Vec::new()));
    let (g1s, g1r, g2s, g2r, f26b) = (
        Arc::clone(&g1_s),
        Arc::clone(&g1_r),
        Arc::clone(&g2_s),
        Arc::clone(&g2_r),
        Arc::clone(&f26_batches),
    );
    let f26 = ex.serial(
        "f26_leftovers",
        NonZeroUsize::new(3).unwrap(),
        0_usize,
        move |call, batch| {
            *call += 1;
            match *call {
                1 => {
                    f26b.lock().unwrap().push(batch.drain().collect());
                    g1s.open();
                    assert!(g1r.wait(Duration::from_secs(5)));
                }
                2 => {
                    assert_eq!(batch.len(), 3);
                    let first = batch.drain().next().unwrap();
                    assert_eq!(batch.len(), 2, "two leftovers must remain undrained");
                    f26b.lock().unwrap().push(vec![first]);
                    g2s.open();
                    assert!(g2r.wait(Duration::from_secs(5)));
                }
                _ => {
                    f26b.lock().unwrap().push(batch.drain().collect());
                }
            }
        },
    );
    f26.try_send(1).unwrap();
    assert!(g1_s.wait(Duration::from_secs(2)));
    f26.try_send(2).unwrap();
    f26.try_send(3).unwrap();
    f26.try_send(4).unwrap();
    g1_r.open();
    assert!(g2_s.wait(Duration::from_secs(2)));
    f26.try_send(5).unwrap();
    f26.try_send(6).unwrap();
    f26.try_send(7).unwrap();
    assert_eq!(f26.try_send(8), Err(SendError::Full(8)));
    g2_r.open();
    wait_until(Duration::from_secs(2), || {
        f26_batches.lock().unwrap().len() == 3
    });
    assert_eq!(
        f26_batches.lock().unwrap().as_slice(),
        &[vec![1], vec![2], vec![3, 4, 5, 6, 7]]
    );

    // 3b. 0-drain handler does not spin; a subsequent send wakes it and delivers leftover first (A-F8).
    let zero_calls = Arc::new(AtomicUsize::new(0));
    let zero_first_done = Gate::new();
    let zero_out = Arc::new(Mutex::new(Vec::<u32>::new()));
    let (zc, zfd, zo) = (
        Arc::clone(&zero_calls),
        Arc::clone(&zero_first_done),
        Arc::clone(&zero_out),
    );
    let zero_q = ex.serial(
        "zero_drain",
        NonZeroUsize::new(4).unwrap(),
        (),
        move |_, batch| {
            let n = zc.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                // Drain zero items on call 1; must stop spinning until new message arrives.
                zfd.open();
            } else {
                zo.lock().unwrap().extend(batch.drain());
            }
        },
    );
    zero_q.try_send(10).unwrap();
    assert!(zero_first_done.wait(Duration::from_secs(2)));
    assert_eq!(zero_calls.load(Ordering::SeqCst), 1);
    zero_q.try_send(20).unwrap();
    wait_until(Duration::from_secs(2), || {
        zero_out.lock().unwrap().as_slice() == [10, 20]
    });

    // 4. Panic restarts tested for runtime.serial_restarts = 0, 1, and 3 (flake-free counter).
    for restarts in [0_u8, 1_u8, 3_u8] {
        let rt_cfg: RuntimeConfig =
            toml_edit::de::from_str(&format!("serial_restarts = {restarts}\n"))
                .expect("parse serial_restarts");
        rt.apply(&LogConfig::default(), &rt_cfg)
            .expect("apply serial_restarts");

        let ok_count = Arc::new(AtomicUsize::new(0));
        let panic_count = Arc::new(AtomicUsize::new(0));
        let ok_c = Arc::clone(&ok_count);
        let pan_c = Arc::clone(&panic_count);
        let q = ex.serial(
            "restart_probe",
            NonZeroUsize::new(4).unwrap(),
            (),
            move |_, batch| {
                for msg in batch.drain() {
                    if msg == 0 {
                        pan_c.fetch_add(1, Ordering::SeqCst);
                        panic!("poison serial message");
                    }
                    ok_c.fetch_add(1, Ordering::SeqCst);
                }
            },
        );

        // First `restarts` panics must restart and allow a subsequent good message to succeed.
        for expected_ok in 1..=usize::from(restarts) {
            q.try_send(0).expect("send poison within restart budget");
            wait_until(Duration::from_secs(2), || {
                panic_count.load(Ordering::SeqCst) == expected_ok
            });
            q.try_send(1)
                .unwrap_or_else(|e| panic!("restarts={restarts}, round={expected_ok}: {e:?}"));
            wait_until(Duration::from_secs(2), || {
                ok_count.load(Ordering::SeqCst) == expected_ok
            });
        }

        // One more panic exceeds `serial_restarts` and transitions queue to Gone.
        q.try_send(0).expect("final poison");
        wait_until(Duration::from_secs(2), || {
            matches!(q.try_send(77), Err(SendError::Gone(77)))
        });
    }

    // 5. R10 inside Serial batch: pool thread named ouro-rt-*, on_async_worker() == false;
    //    Exec::run, Job::wait, and Coalescing::recv all succeed (A-F8, R03).
    let ex_r10 = ex.clone();
    let r10_ok = Arc::new(AtomicBool::new(false));
    let r10_c = Arc::clone(&r10_ok);
    let r10_q = ex.serial(
        "r10_serial",
        NonZeroUsize::new(2).unwrap(),
        (),
        move |_, batch| {
            for _ in batch.drain() {
                let name = std::thread::current().name().unwrap_or("").to_owned();
                assert!(
                    name.starts_with("ouro-rt-"),
                    "Serial batch must run on ouro-rt-<n>, got {name:?}"
                );
                assert!(!on_async_worker(), "Serial batch must not be async worker");
                let a = ex_r10
                    .async_spawn("from_serial", async { 5_u32 })
                    .wait()
                    .expect("Job::wait from serial");
                let b = ex_r10
                    .run(async { 6_u32 }, Duration::from_secs(1))
                    .expect("Exec::run from serial");
                let (qtx, qrx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(2).unwrap());
                qtx.push(1, 9).unwrap();
                assert_eq!(qrx.recv().unwrap(), Item::Value(1, 9));
                assert_eq!(a + b, 11);
                r10_c.store(true, Ordering::SeqCst);
            }
        },
    );
    r10_q.try_send(()).unwrap();
    wait_until(Duration::from_secs(2), || r10_ok.load(Ordering::SeqCst));

    // 6. Drop of last handle drops state S cleanly.
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let state_dropped = Arc::new(AtomicBool::new(false));
    let s1 = ex.serial(
        "drop_check",
        NonZeroUsize::new(2).unwrap(),
        DropFlag(Arc::clone(&state_dropped)),
        |_, batch| {
            for _ in batch.drain() {}
        },
    );
    let s2 = s1.clone();
    drop(s1);
    assert!(!state_dropped.load(Ordering::SeqCst));
    s2.try_send(1_u32).unwrap();
    wait_until(Duration::from_secs(2), || s2.is_empty());
    drop(s2);
    wait_until(Duration::from_secs(2), || {
        state_dropped.load(Ordering::SeqCst)
    });

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
