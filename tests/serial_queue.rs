//! Integration tests for `Exec::serial`, `Serial<M>`, `SendError<M>`, and `Batch<M>` (CORE-010 Slice 1b).

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{
    AppInfo, AppKind, Batch, LogConfig, RuntimeConfig, SendError, Serial, exec, init,
    on_async_worker,
};

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

#[test]
fn serial_fifo_batching_full_leftovers_restarts_reentry_and_idle() {
    let rt = init(AppInfo {
        name: "serial-queue-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. FIFO batching: N <= capacity messages sent during a running batch are delivered
    // as exactly one next batch, in send order; (capacity + 1)-th returns Full(msg) without blocking.
    {
        let entered = Arc::new((Mutex::new(false), Condvar::new()));
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let batches: Arc<Mutex<Vec<Vec<u32>>>> = Arc::new(Mutex::new(Vec::new()));
        let entered_c = Arc::clone(&entered);
        let release_c = Arc::clone(&release);
        let batches_c = Arc::clone(&batches);

        let serial: Serial<u32> = ex.serial("fifo-test", nz(4), 0usize, move |calls, batch| {
            *calls += 1;
            let items: Vec<u32> = batch.drain().collect();
            if *calls == 1 {
                let mut e = entered_c.0.lock().unwrap();
                *e = true;
                entered_c.1.notify_all();
                drop(e);

                let mut r = release_c.0.lock().unwrap();
                while !*r {
                    r = release_c.1.wait(r).unwrap();
                }
            }
            batches_c.lock().unwrap().push(items);
        });

        assert!(serial.is_empty());
        assert_eq!(serial.len(), 0);

        serial.try_send(0).expect("send 0");
        {
            let mut e = entered.0.lock().unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while !*e {
                let rem = deadline.saturating_duration_since(Instant::now());
                assert!(!rem.is_zero(), "timed out waiting for batch 1 start");
                let (g, _) = entered.1.wait_timeout(e, rem).unwrap();
                e = g;
            }
        }

        // Send 4 messages while batch 1 is running (fills capacity 4).
        for i in 1..=4 {
            serial.try_send(i).expect("within capacity");
        }
        assert_eq!(serial.len(), 4);
        assert!(!serial.is_empty());

        // 5th message must return Full(5) without blocking.
        let t0 = Instant::now();
        assert_eq!(serial.try_send(5), Err(SendError::Full(5)));
        assert!(t0.elapsed() < Duration::from_millis(50));

        // Release batch 1.
        {
            let mut r = release.0.lock().unwrap();
            *r = true;
            release.1.notify_all();
        }

        // Wait for batch 2 to complete.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let b = batches.lock().unwrap();
            if b.len() >= 2 {
                assert_eq!(b[0], vec![0]);
                assert_eq!(b[1], vec![1, 2, 3, 4]);
                break;
            }
            drop(b);
            assert!(Instant::now() < deadline, "timed out waiting for batch 2");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(serial.len(), 0);
        assert!(serial.is_empty());
    }

    // 2. Undrained leftovers stay FIRST in the next batch across normal completion (F26).
    {
        let (done_tx, done_rx) = mpsc::channel::<Vec<u32>>();
        let batch_num = Arc::new(AtomicUsize::new(0));
        let batch_num_c = Arc::clone(&batch_num);
        let gate = Arc::new(Barrier::new(2));
        let gate_c = Arc::clone(&gate);

        let serial: Serial<u32> = ex.serial("leftover-normal", nz(4), (), move |(), batch| {
            let n = batch_num_c.fetch_add(1, Ordering::AcqRel);
            if n == 0 {
                let items: Vec<u32> = batch.drain().collect();
                done_tx.send(items).unwrap();
                gate_c.wait();
            } else if n == 1 {
                // Drain ONLY the first item and drop the iterator early!
                assert_eq!(batch.len(), 2);
                assert!(!batch.is_empty());
                let first = {
                    let mut it = batch.drain();
                    it.next().unwrap()
                };
                assert_eq!(batch.len(), 1);
                done_tx.send(vec![first]).unwrap();
            } else {
                // Batch 2 must see the leftover (12) FIRST, then new send (13)!
                let items: Vec<u32> = batch.drain().collect();
                done_tx.send(items).unwrap();
            }
        });

        serial.try_send(10).unwrap();
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            vec![10]
        );
        serial.try_send(11).unwrap();
        serial.try_send(12).unwrap();
        gate.wait();

        // Batch 1 drained only 11; 12 remains as leftover.
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            vec![11]
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while serial.len() != 1 {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }

        // Send 13; batch 2 must deliver [12, 13] in order!
        serial.try_send(13).unwrap();
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            vec![12, 13]
        );
    }

    // 3. serial_restarts (0, 1, 3) via live hot reload, then Gone(msg).
    for restarts in [0u8, 1u8, 3u8] {
        let mut rt_cfg = RuntimeConfig::default();
        rt_cfg.set_serial_restarts(restarts);
        rt.apply(&LogConfig::default(), &rt_cfg)
            .expect("apply serial_restarts");

        let panic_count = Arc::new(AtomicUsize::new(0));
        let panic_count_c = Arc::clone(&panic_count);
        let (tx, rx) = mpsc::channel::<Vec<u32>>();

        let serial: Serial<u32> = ex.serial(
            "restart-test",
            nz(4),
            (),
            move |(), batch: &mut Batch<'_, u32>| {
                let p = panic_count_c.fetch_add(1, Ordering::AcqRel);
                if p <= usize::from(restarts) {
                    let first = batch.drain().next();
                    tx.send(first.into_iter().collect()).unwrap();
                    panic!("intentional serial panic #{p}");
                }
                tx.send(batch.drain().collect()).unwrap();
            },
        );

        for i in 0..=u32::from(restarts) {
            serial.try_send(i).expect("should accept before exhaustion");
            let got = rx
                .recv_timeout(Duration::from_secs(5))
                .expect("panic batch ran");
            assert_eq!(got, vec![i]);
        }

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match serial.try_send(999) {
                Err(SendError::Gone(v)) => {
                    assert_eq!(v, 999);
                    break;
                }
                Ok(()) => {
                    assert!(Instant::now() < deadline, "queue did not become Gone");
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(SendError::Full(_)) => panic!("unexpected Full"),
            }
        }
    }

    // 4. Panicking mid-batch preserves undrained leftovers first in the restarted batch (B-F1).
    {
        let mut rt_cfg = RuntimeConfig::default();
        rt_cfg.set_serial_restarts(1);
        rt.apply(&LogConfig::default(), &rt_cfg)
            .expect("apply serial_restarts=1");

        let enter_gate = Arc::new(Barrier::new(2));
        let enter_gate_c = Arc::clone(&enter_gate);
        let exit_gate = Arc::new(Barrier::new(2));
        let exit_gate_c = Arc::clone(&exit_gate);
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let (tx, rx) = mpsc::channel::<Vec<u32>>();

        let serial: Serial<u32> = ex.serial("leftover-panic", nz(4), (), move |(), batch| {
            let s = step_c.fetch_add(1, Ordering::AcqRel);
            if s == 0 {
                let _drained = batch.drain().count();
                enter_gate_c.wait();
                exit_gate_c.wait();
            } else if s == 1 {
                let first = batch.drain().next().unwrap();
                assert_eq!(first, 1);
                panic!("panic after draining 1");
            } else {
                tx.send(batch.drain().collect()).unwrap();
            }
        });

        serial.try_send(0).unwrap();
        enter_gate.wait();
        serial.try_send(1).unwrap();
        serial.try_send(2).unwrap();
        serial.try_send(3).unwrap();
        exit_gate.wait();

        let survived = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("restarted batch");
        assert_eq!(survived, vec![2, 3]);
    }

    // 5. R10 inside Serial handler + Drop of last handle drops state outside locks.
    {
        struct DropProbe {
            dropped: Arc<AtomicBool>,
        }
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::Release);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<bool>();
        let ex_c = ex.clone();
        let serial = ex.serial(
            "r10-and-drop",
            nz(2),
            DropProbe {
                dropped: Arc::clone(&dropped),
            },
            move |_state, batch: &mut Batch<'_, ()>| {
                let _ = batch.drain().count();
                let is_async = on_async_worker();
                let v = ex_c
                    .run(async { 42u32 }, Duration::from_secs(2))
                    .expect("Exec::run inside serial");
                assert_eq!(v, 42);
                tx.send(is_async).unwrap();
            },
        );

        serial.try_send(()).unwrap();
        assert!(!rx.recv_timeout(Duration::from_secs(5)).unwrap());
        drop(serial);

        let deadline = Instant::now() + Duration::from_secs(5);
        while !dropped.load(Ordering::Acquire) {
            assert!(Instant::now() < deadline, "state S was not dropped");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // 6. Idle Serial queue creates no dedicated/extra registered thread.
    {
        let before = ex.threads().len();
        let _idle: Serial<u32> = ex.serial("idle-queue", nz(2), (), |(), b| {
            let _ = b.drain().count();
        });
        assert_eq!(ex.threads().len(), before);
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
