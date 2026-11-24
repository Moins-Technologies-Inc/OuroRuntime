//! Regression reproducer for B-F1 (I3): `Serial` must preserve undrained leftovers at the
//! front of the queue in FIFO order when a panicking batch restarts.

use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::{AppInfo, AppKind, LogConfig, RuntimeConfig, exec, init};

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

#[test]
fn adv_03_serial_panic_restart_preserves_undrained_leftovers() {
    let rt = init(AppInfo {
        name: "adv_03",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let cfg: RuntimeConfig =
        toml_edit::de::from_str("serial_restarts = 2\n").expect("parse config");
    rt.apply(&LogConfig::default(), &cfg).expect("apply");
    let ex = exec().expect("exec");

    let b1_started = Gate::new();
    let b1_release = Gate::new();
    let panic_happened = Gate::new();
    let done = Gate::new();
    let seen = Arc::new(Mutex::new(Vec::<u32>::new()));

    let (s1, r1, ph, dn, seen_c) = (
        Arc::clone(&b1_started),
        Arc::clone(&b1_release),
        Arc::clone(&panic_happened),
        Arc::clone(&done),
        Arc::clone(&seen),
    );

    let serial = ex.serial(
        "adv03_serial",
        NonZeroUsize::new(8).unwrap(),
        0_usize,
        move |call_no, batch| {
            *call_no += 1;
            for msg in batch.drain() {
                if msg == 0 {
                    ph.open();
                    panic!("deliberate poison item");
                }
                seen_c.lock().unwrap().push(msg);
                if msg == 1 {
                    s1.open();
                    assert!(r1.wait(Duration::from_secs(5)));
                }
                if msg == 104 {
                    dn.open();
                }
            }
        },
    );

    // Hold batch 1 on item 1 while queuing [0(poison), 101, 102, 103] for batch 2.
    serial.try_send(1).expect("send 1");
    assert!(b1_started.wait(Duration::from_secs(2)));
    for item in [0_u32, 101, 102, 103] {
        serial.try_send(item).expect("queue item");
    }
    b1_release.open();

    // Wait for the panic on 0, then enqueue sentinel 104.
    assert!(panic_happened.wait(Duration::from_secs(2)));
    serial.try_send(104).expect("send sentinel 104");
    assert!(done.wait(Duration::from_secs(2)), "sentinel 104 never ran");

    assert_eq!(
        *seen.lock().unwrap(),
        vec![1, 101, 102, 103, 104],
        "undrained leftovers after panic must be preserved at front in FIFO order"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
