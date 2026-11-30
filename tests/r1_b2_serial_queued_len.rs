//! Regression tests for Round 1 B2: Serial queued_len accounting during streaming drain,
//! F26 2*capacity leftover + concurrent sends, and serial.len() == 0 when Gone.

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, SendError, exec, init};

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

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
