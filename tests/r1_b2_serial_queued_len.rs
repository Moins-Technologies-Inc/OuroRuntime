//! Regression tests for Round 1 B2: Serial queued_len accounting during streaming drain,
//! F26 2*capacity leftover + concurrent sends, and serial.len() == 0 when Gone.

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, SendError, Serial, exec, init};

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

#[test]
fn b2_streaming_drain_capacity_f26_leftover_bound_and_gone_zero_len() {
    let rt = init(AppInfo {
        name: "r1-b2-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. capacity = 2 streaming `for m in batch.drain()` accepts N = 2 new sends
    // while paused on item 1 and rejects the 3rd with Full.
    {
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let b0_enter = Arc::new(Barrier::new(2));
        let b0_enter_c = Arc::clone(&b0_enter);
        let b0_exit = Arc::new(Barrier::new(2));
        let b0_exit_c = Arc::clone(&b0_exit);
        let paused_on_1 = Arc::new(Barrier::new(2));
        let paused_on_1_c = Arc::clone(&paused_on_1);
        let resume_1 = Arc::new(Barrier::new(2));
        let resume_1_c = Arc::clone(&resume_1);
        let (done_tx, done_rx) = mpsc::channel::<Vec<u32>>();

        let serial = ex.serial("b2-stream", nz(2), (), move |(), batch| {
            let s = step_c.fetch_add(1, Ordering::AcqRel);
            if s == 0 {
                let _ = batch.drain().count();
                b0_enter_c.wait();
                b0_exit_c.wait();
            } else if s == 1 {
                let mut seen = Vec::new();
                for m in batch.drain() {
                    seen.push(m);
                    if m == 1 {
                        paused_on_1_c.wait();
                        resume_1_c.wait();
                    }
                }
                done_tx.send(seen).unwrap();
            } else {
                done_tx.send(batch.drain().collect()).unwrap();
            }
        });

        serial.try_send(0).unwrap();
        b0_enter.wait();
        serial.try_send(1).unwrap();
        serial.try_send(2).unwrap();
        b0_exit.wait();

        // Now batch 1 is paused on item 1 (with item 2 still inside batch.drain()).
        paused_on_1.wait();
        assert_eq!(serial.len(), 0);
        assert_eq!(serial.try_send(3), Ok(()));
        assert_eq!(serial.try_send(4), Ok(()));
        assert_eq!(serial.len(), 2);
        assert_eq!(serial.try_send(5), Err(SendError::Full(5)));
        resume_1.wait();

        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            vec![1, 2]
        );
        assert_eq!(
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            vec![3, 4]
        );
        assert_eq!(serial.len(), 0);
    }

    // 2. F26: leftover (1) + 2 concurrent sends yields serial.len() == 3 > capacity and Full until drained.
    {
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let b0_enter = Arc::new(Barrier::new(2));
        let b0_enter_c = Arc::clone(&b0_enter);
        let b0_exit = Arc::new(Barrier::new(2));
        let b0_exit_c = Arc::clone(&b0_exit);
        let b1_enter = Arc::new(Barrier::new(2));
        let b1_enter_c = Arc::clone(&b1_enter);
        let b1_exit = Arc::new(Barrier::new(2));
        let b1_exit_c = Arc::clone(&b1_exit);
        let (b2_tx, b2_rx) = mpsc::channel::<usize>();

        let serial = ex.serial("b2-f26", nz(2), (), move |(), batch| {
            let s = step_c.fetch_add(1, Ordering::AcqRel);
            if s == 0 {
                let _ = batch.drain().count();
                b0_enter_c.wait();
                b0_exit_c.wait();
            } else if s == 1 {
                // Drain only 1 (leaving 2 as leftover) while 2 concurrent sends arrive.
                let first = batch.drain().next().unwrap();
                assert_eq!(first, 1);
                b1_enter_c.wait();
                b1_exit_c.wait();
            } else if s == 2 {
                // Leave all 3 ([2, 3, 4]) undrained so the queue parks with len == 3 > capacity (2).
                b2_tx.send(batch.len()).unwrap();
            }
        });

        serial.try_send(0).unwrap();
        b0_enter.wait();
        serial.try_send(1).unwrap();
        serial.try_send(2).unwrap();
        b0_exit.wait();

        b1_enter.wait();
        serial.try_send(3).unwrap();
        serial.try_send(4).unwrap();
        b1_exit.wait();

        assert_eq!(b2_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 3);
        let deadline = Instant::now() + Duration::from_secs(5);
        while serial.len() != 3 {
            assert!(Instant::now() < deadline, "expected serial.len() == 3");
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(serial.len(), 3);
        assert_eq!(serial.try_send(5), Err(SendError::Full(5)));
    }

    // 3. Panic-exhausted Gone queue reports serial.len() == 0.
    {
        let mut rt_cfg = RuntimeConfig::default();
        rt_cfg.set_serial_restarts(0);
        rt.apply(&LogConfig::default(), &rt_cfg)
            .expect("apply serial_restarts=0");

        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let b0_enter = Arc::new(Barrier::new(2));
        let b0_enter_c = Arc::clone(&b0_enter);
        let b0_exit = Arc::new(Barrier::new(2));
        let b0_exit_c = Arc::clone(&b0_exit);
        let b1_enter = Arc::new(Barrier::new(2));
        let b1_enter_c = Arc::clone(&b1_enter);
        let b1_exit = Arc::new(Barrier::new(2));
        let b1_exit_c = Arc::clone(&b1_exit);

        let serial = ex.serial("b2-gone-zero", nz(4), (), move |(), batch| {
            let s = step_c.fetch_add(1, Ordering::AcqRel);
            if s == 0 {
                let _ = batch.drain().count();
                b0_enter_c.wait();
                b0_exit_c.wait();
            } else {
                // Leave items in batch AND let another item sit in rx, then panic.
                b1_enter_c.wait();
                b1_exit_c.wait();
                panic!("exhaust restarts with leftovers and rx items");
            }
        });

        serial.try_send(0).unwrap();
        b0_enter.wait();
        serial.try_send(1).unwrap();
        serial.try_send(2).unwrap();
        b0_exit.wait();

        b1_enter.wait();
        serial.try_send(3).unwrap();
        b1_exit.wait();

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match serial.try_send(99) {
                Err(SendError::Gone(v)) => {
                    assert_eq!(v, 99);
                    break;
                }
                Ok(()) | Err(SendError::Full(_)) => {
                    assert!(Instant::now() < deadline, "queue did not become Gone");
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while !serial.is_empty() {
            assert!(
                Instant::now() < deadline,
                "Gone queue still reported len={}",
                serial.len()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(serial.len(), 0);
        assert!(serial.is_empty());
    }

    // 4. R2-B1 (iii): M::drop observes serial.len() == 0 during Gone cleanup.
    {
        struct DropObserveMsg {
            _id: u32,
            serial: Weak<Serial<DropObserveMsg>>,
            observed_lens: Arc<Mutex<Vec<usize>>>,
        }
        impl Drop for DropObserveMsg {
            fn drop(&mut self) {
                if let Some(s) = self.serial.upgrade() {
                    self.observed_lens.lock().unwrap().push(s.len());
                }
            }
        }

        let observed_lens = Arc::new(Mutex::new(Vec::<usize>::new()));
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let b0_enter = Arc::new(Barrier::new(2));
        let b0_enter_c = Arc::clone(&b0_enter);
        let b0_exit = Arc::new(Barrier::new(2));
        let b0_exit_c = Arc::clone(&b0_exit);
        let b1_enter = Arc::new(Barrier::new(2));
        let b1_enter_c = Arc::clone(&b1_enter);
        let b1_exit = Arc::new(Barrier::new(2));
        let b1_exit_c = Arc::clone(&b1_exit);

        let serial: Arc<Serial<DropObserveMsg>> =
            Arc::new(
                ex.serial("r2-b1-drop-observe", nz(4), (), move |(), batch| {
                    let s = step_c.fetch_add(1, Ordering::AcqRel);
                    if s == 0 {
                        let _ = batch.drain().count();
                        b0_enter_c.wait();
                        b0_exit_c.wait();
                    } else {
                        b1_enter_c.wait();
                        b1_exit_c.wait();
                        panic!("exhaust restarts for M::drop len observation");
                    }
                }),
            );

        // Item 0 uses Weak::new() so normal consumption does not record.
        assert!(
            serial
                .try_send(DropObserveMsg {
                    _id: 0,
                    serial: Weak::new(),
                    observed_lens: Arc::clone(&observed_lens),
                })
                .is_ok()
        );
        b0_enter.wait();
        for id in [1u32, 2] {
            assert!(
                serial
                    .try_send(DropObserveMsg {
                        _id: id,
                        serial: Arc::downgrade(&serial),
                        observed_lens: Arc::clone(&observed_lens),
                    })
                    .is_ok()
            );
        }
        b0_exit.wait();

        b1_enter.wait();
        // Item 3 sits in rx while items 1 & 2 are leftovers when batch 1 panics.
        assert!(
            serial
                .try_send(DropObserveMsg {
                    _id: 3,
                    serial: Arc::downgrade(&serial),
                    observed_lens: Arc::clone(&observed_lens),
                })
                .is_ok()
        );
        b1_exit.wait();

        let deadline = Instant::now() + Duration::from_secs(5);
        while observed_lens.lock().unwrap().len() < 3 {
            assert!(
                Instant::now() < deadline,
                "expected 3 M::drop observations, got {}",
                observed_lens.lock().unwrap().len()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(matches!(
            serial.try_send(DropObserveMsg {
                _id: 99,
                serial: Weak::new(),
                observed_lens: Arc::clone(&observed_lens),
            }),
            Err(SendError::Gone(_))
        ));
        let recorded = observed_lens.lock().unwrap().clone();
        assert_eq!(
            recorded,
            vec![0, 0, 0],
            "M::drop must observe serial.len() == 0 during Gone cleanup"
        );
        assert_eq!(serial.len(), 0);
    }

    // 5. R2-B1 (ii): Prepare Idle Serial with F26 leftovers before rt.shutdown().
    let serial_idle_f26 = {
        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let b0_enter = Arc::new(Barrier::new(2));
        let b0_enter_c = Arc::clone(&b0_enter);
        let b0_exit = Arc::new(Barrier::new(2));
        let b0_exit_c = Arc::clone(&b0_exit);
        let b1_enter = Arc::new(Barrier::new(2));
        let b1_enter_c = Arc::clone(&b1_enter);
        let b1_exit = Arc::new(Barrier::new(2));
        let b1_exit_c = Arc::clone(&b1_exit);
        let (b2_tx, b2_rx) = mpsc::channel::<usize>();

        let serial = ex.serial("r2-b1-idle-f26", nz(2), (), move |(), batch| {
            let s = step_c.fetch_add(1, Ordering::AcqRel);
            if s == 0 {
                let _ = batch.drain().count();
                b0_enter_c.wait();
                b0_exit_c.wait();
            } else if s == 1 {
                let _ = batch.drain().next().unwrap();
                b1_enter_c.wait();
                b1_exit_c.wait();
            } else if s == 2 {
                b2_tx.send(batch.len()).unwrap();
            }
        });

        serial.try_send(0).unwrap();
        b0_enter.wait();
        serial.try_send(1).unwrap();
        serial.try_send(2).unwrap();
        b0_exit.wait();

        b1_enter.wait();
        serial.try_send(3).unwrap();
        serial.try_send(4).unwrap();
        b1_exit.wait();

        assert_eq!(b2_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 3);
        let deadline = Instant::now() + Duration::from_secs(5);
        while serial.len() != 3 {
            assert!(
                Instant::now() < deadline,
                "expected serial_idle_f26.len() == 3"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        // Allow runner to park in RunnerSlot::Idle after returning from batch 2.
        std::thread::sleep(Duration::from_millis(25));
        assert_eq!(serial.len(), 3);
        serial
    };

    // 6. R2-B1 (i): Saturate blocking pool, queue an unstarted SerialRunner with items, then shutdown.
    let max_blocking = 64usize;
    let started = Arc::new(Barrier::new(max_blocking + 1));
    let release = Arc::new(Barrier::new(max_blocking + 1));
    let mut stuck = Vec::with_capacity(max_blocking);
    for _ in 0..max_blocking {
        let s = Arc::clone(&started);
        let r = Arc::clone(&release);
        stuck.push(ex.blocking("r2-b1-stuck", move || {
            s.wait();
            r.wait();
        }));
    }
    started.wait();

    let serial_unstarted = ex.serial("r2-b1-unstarted", nz(4), (), |(), batch| {
        let _ = batch.drain().count();
    });
    serial_unstarted.try_send(10).unwrap();
    serial_unstarted.try_send(20).unwrap();
    assert_eq!(serial_unstarted.len(), 2);

    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_shutdown_timeout_ms(50);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply shutdown_timeout_ms=50");

    let report = rt.shutdown();
    assert!(report.timed_out);

    // Verify (i): unstarted SerialRunner cancelled by shutdown reports Gone and len == 0.
    assert_eq!(serial_unstarted.try_send(30), Err(SendError::Gone(30)));
    assert_eq!(serial_unstarted.len(), 0);
    assert!(serial_unstarted.is_empty());

    // Verify (ii): Idle Serial with F26 leftovers across shutdown reports Gone and len == 0.
    assert_eq!(serial_idle_f26.try_send(99), Err(SendError::Gone(99)));
    assert_eq!(serial_idle_f26.len(), 0);
    assert!(serial_idle_f26.is_empty());

    release.wait();
    for j in stuck {
        drop(j.wait());
    }
}
