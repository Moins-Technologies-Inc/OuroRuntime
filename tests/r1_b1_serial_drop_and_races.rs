//! Regression tests for Round 1 B1: Serial drop drains accepted messages before S::drop,
//! and try_send vs panic-exhaustion / Runtime::shutdown races never return Ok(()) after Stopped/closed.

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, SendError, exec, init};

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

#[test]
fn b1_serial_drop_drains_accepted_and_races_never_false_ok() {
    let rt = init(AppInfo {
        name: "r1-b1-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1a. Deterministic B1: try_send(1..=4)?; drop(serial); while batch 1 is running
    // must process all 4 items BEFORE S::drop runs.
    {
        struct OrderState {
            events: Arc<Mutex<Vec<&'static str>>>,
            items: Arc<Mutex<Vec<u32>>>,
            dropped_tx: Option<mpsc::Sender<()>>,
        }
        impl Drop for OrderState {
            fn drop(&mut self) {
                self.events.lock().unwrap().push("drop");
                if let Some(tx) = self.dropped_tx.take() {
                    let _sent = tx.send(());
                }
            }
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let items = Arc::new(Mutex::new(Vec::new()));
        let (dropped_tx, dropped_rx) = mpsc::channel();
        let entered = Arc::new(Barrier::new(2));
        let entered_c = Arc::clone(&entered);
        let release = Arc::new(Barrier::new(2));
        let release_c = Arc::clone(&release);
        let first_batch = Arc::new(AtomicBool::new(true));
        let first_batch_c = Arc::clone(&first_batch);

        let serial = ex.serial(
            "b1-drop-drain",
            nz(4),
            OrderState {
                events: Arc::clone(&events),
                items: Arc::clone(&items),
                dropped_tx: Some(dropped_tx),
            },
            move |state, batch| {
                let got: Vec<u32> = batch.drain().collect();
                state.items.lock().unwrap().extend_from_slice(&got);
                state.events.lock().unwrap().push("batch");
                if first_batch_c.swap(false, Ordering::AcqRel) {
                    entered_c.wait();
                    release_c.wait();
                }
            },
        );

        serial.try_send(1).expect("send 1");
        entered.wait();
        serial.try_send(2).expect("send 2");
        serial.try_send(3).expect("send 3");
        serial.try_send(4).expect("send 4");
        drop(serial);
        release.wait();

        dropped_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("S::drop must run after draining accepted messages");

        assert_eq!(*items.lock().unwrap(), vec![1, 2, 3, 4]);
        let ev = events.lock().unwrap();
        assert_eq!(ev.last().copied(), Some("drop"));
    }

    // 1b. Direct try_send(1..=4)?; drop(serial); without barriers also runs all 4 items before S::drop.
    for _ in 0..20 {
        struct DropSignal(Option<mpsc::Sender<()>>, Arc<Mutex<Vec<u32>>>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                assert_eq!(*self.1.lock().unwrap(), vec![1, 2, 3, 4]);
                if let Some(tx) = self.0.take() {
                    let _sent = tx.send(());
                }
            }
        }

        let items = Arc::new(Mutex::new(Vec::new()));
        let (done_tx, done_rx) = mpsc::channel();
        let serial = ex.serial(
            "b1-drop-direct",
            nz(4),
            DropSignal(Some(done_tx), Arc::clone(&items)),
            move |state, batch| {
                state.1.lock().unwrap().extend(batch.drain());
            },
        );
        for i in 1..=4u32 {
            serial.try_send(i).expect("send 1..=4");
        }
        drop(serial);
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("S::drop must complete within 5s");
    }

    // 2. Multi-threaded race: try_send vs panic-exhaustion.
    // Once S::drop runs (Stopped), no subsequent try_send may ever return Ok(()).
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_serial_restarts(0);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply serial_restarts=0");

    for _ in 0..30 {
        struct StopMarker(Arc<AtomicBool>);
        impl Drop for StopMarker {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let stopped = Arc::new(AtomicBool::new(false));
        let serial = Arc::new(ex.serial(
            "b1-panic-race",
            nz(8),
            StopMarker(Arc::clone(&stopped)),
            |_s, batch| {
                let _ = batch.drain().next();
                panic!("exhaust serial restarts");
            },
        ));

        let start = Arc::new(Barrier::new(5));
        let false_ok = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for tid in 0..4u32 {
            let s = Arc::clone(&serial);
            let b = Arc::clone(&start);
            let st = Arc::clone(&stopped);
            let bad = Arc::clone(&false_ok);
            threads.push(std::thread::spawn(move || {
                b.wait();
                let mut saw_gone = false;
                let deadline = Instant::now() + Duration::from_secs(2);
                for i in 0..2000u32 {
                    let was_stopped = st.load(Ordering::Acquire);
                    match s.try_send(tid * 10_000 + i) {
                        Ok(()) => {
                            if was_stopped || saw_gone {
                                bad.fetch_add(1, Ordering::AcqRel);
                            }
                        }
                        Err(SendError::Gone(_)) => {
                            saw_gone = true;
                        }
                        Err(SendError::Full(_)) => {}
                    }
                    if was_stopped && saw_gone {
                        break;
                    }
                    if Instant::now() > deadline {
                        break;
                    }
                }
            }));
        }
        start.wait();
        for h in threads {
            h.join().expect("sender thread");
        }
        assert_eq!(
            false_ok.load(Ordering::Acquire),
            0,
            "try_send must never return Ok(()) after Stopped/Gone"
        );
    }

    // 3. Multi-threaded race: try_send vs Runtime::shutdown().
    // Once admission is closed (shutdown started/finished), try_send must never return Ok(()).
    let serial = Arc::new(ex.serial("b1-shutdown-race", nz(8), (), |(), batch| {
        let _ = batch.drain().count();
    }));
    let start = Arc::new(Barrier::new(5));
    let shutdown_done = Arc::new(AtomicBool::new(false));
    let false_ok = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();
    for tid in 0..4u32 {
        let s = Arc::clone(&serial);
        let b = Arc::clone(&start);
        let sd = Arc::clone(&shutdown_done);
        let bad = Arc::clone(&false_ok);
        threads.push(std::thread::spawn(move || {
            b.wait();
            let mut saw_gone = false;
            for i in 0..5000u32 {
                let after_sd = sd.load(Ordering::Acquire);
                match s.try_send(tid * 100_000 + i) {
                    Ok(()) => {
                        if after_sd || saw_gone {
                            bad.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                    Err(SendError::Gone(_)) => {
                        saw_gone = true;
                    }
                    Err(SendError::Full(_)) => {}
                }
                if after_sd && saw_gone {
                    break;
                }
            }
        }));
    }
    start.wait();
    let report = rt.shutdown();
    shutdown_done.store(true, Ordering::Release);
    assert!(!report.timed_out);
    for h in threads {
        h.join().expect("shutdown race sender thread");
    }
    assert_eq!(
        false_ok.load(Ordering::Acquire),
        0,
        "try_send must never return Ok(()) after Runtime::shutdown / Gone"
    );
    assert_eq!(serial.try_send(42), Err(SendError::Gone(42)));
}
