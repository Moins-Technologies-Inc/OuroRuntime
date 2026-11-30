//! Round 1 m3 watchdog test: re-entrant Serial::try_send and Serial::len from a panic hook
//! completes within <= 5 s without deadlocking.

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, Serial, exec, init};

#[test]
fn m3_serial_reentry_from_panic_hook_within_5s() {
    let rt = init(AppInfo {
        name: "r1-m3-panic-hook",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_serial_restarts(1);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply serial_restarts=1");
    let ex = exec().expect("exec");

    let (done_tx, done_rx) = mpsc::channel::<u32>();
    let first = Arc::new(AtomicBool::new(true));
    let first_c = Arc::clone(&first);
    let serial = Arc::new(ex.serial(
        "m3-panic-hook",
        NonZeroUsize::new(4).expect("non-zero"),
        (),
        move |(), batch| {
            let items: Vec<u32> = batch.drain().collect();
            if first_c.swap(false, Ordering::AcqRel) {
                panic!("trigger panic hook reentry");
            }
            for v in items {
                let _sent = done_tx.send(v);
            }
        },
    ));

    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_c = Arc::clone(&hook_ran);
    let serial_slot: Arc<Mutex<Option<Arc<Serial<u32>>>>> =
        Arc::new(Mutex::new(Some(Arc::clone(&serial))));
    let prev_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if let Some(s) = serial_slot.lock().unwrap().as_ref() {
            let _len = s.len();
            let _res = s.try_send(55);
            hook_ran_c.store(true, Ordering::Release);
        }
        prev_hook(info);
    }));

    let t0 = Instant::now();
    serial.try_send(1).expect("send trigger");
    let got = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("re-entrant try_send from panic hook must be delivered within 5s");
    assert_eq!(got, 55);
    assert!(hook_ran.load(Ordering::Acquire));
    assert!(t0.elapsed() <= Duration::from_secs(5));

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
