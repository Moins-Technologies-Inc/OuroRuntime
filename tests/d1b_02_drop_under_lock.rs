//! RED reproducer for D1B-F2 (I9, I10): dropping user values (`M`, `K`, `V`, `S`) while
//! holding `SerialInner::queue`, `SerialInner::runner`, or `queue::Inner::state` must
//! never self-deadlock when `Drop` re-enters `Serial` or `Coalescing`.

use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::queue::{Coalescing, Producer};
use ouro_runtime::{
    AppInfo, AppKind, Batch, LogConfig, RuntimeConfig, SendError, Serial, exec, init,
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

fn run_with_hard_deadline(case: &str, timeout: Duration) {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("d1b_02_drop_user_values_outside_internal_locks")
        .arg("--nocapture")
        .env("OURO_D1B02_CASE", case)
        .spawn()
        .expect("spawn child");

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            assert!(
                status.success(),
                "case `{case}` failed with status {status:?}"
            );
            return;
        }
        if Instant::now() >= deadline {
            drop(child.kill());
            drop(child.wait());
            panic!("DEADLOCK: case `{case}` exceeded hard deadline {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

struct SerialHoldingMsg {
    panic_now: bool,
    _held: Option<Serial<Self>>,
}

struct ReenterSerialOnDrop {
    serial: Mutex<Option<Serial<Self>>>,
}

impl Drop for ReenterSerialOnDrop {
    fn drop(&mut self) {
        if let Some(s) = self.serial.get_mut().unwrap().take() {
            let _len = s.len();
            let _empty = s.is_empty();
            drop(s);
        }
    }
}

struct ValWithProducer {
    _prod: Producer<u32, Self>,
}

#[test]
fn d1b_02_drop_user_values_outside_internal_locks() {
    if let Ok(case) = std::env::var("OURO_D1B02_CASE") {
        match case.as_str() {
            "probe_a_serial_gone_clear_self_handle" => {
                let rt = init(AppInfo {
                    name: "d1b02_a",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("serial_restarts = 0\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let entered = Gate::new();
                let release = Gate::new();
                let (e, r) = (Arc::clone(&entered), Arc::clone(&release));
                let serial: Serial<SerialHoldingMsg> = ex.serial(
                    "d1b02_a_serial",
                    NonZeroUsize::new(4).unwrap(),
                    (),
                    move |_, batch: &mut Batch<'_, SerialHoldingMsg>| {
                        for msg in batch.drain() {
                            if msg.panic_now {
                                e.open();
                                assert!(r.wait(Duration::from_secs(2)));
                                panic!("exhaust serial restarts");
                            }
                        }
                    },
                );
                assert!(
                    serial
                        .try_send(SerialHoldingMsg {
                            panic_now: true,
                            _held: None,
                        })
                        .is_ok()
                );
                assert!(entered.wait(Duration::from_secs(2)));
                // Move the SOLE remaining Serial handle into a queued message; when batch 1 panics
                // and exhausts restarts, clearing queued messages drops the handle!
                let last_handle = serial.clone();
                assert!(
                    serial
                        .try_send(SerialHoldingMsg {
                            panic_now: false,
                            _held: Some(last_handle),
                        })
                        .is_ok()
                );
                drop(serial);
                release.open();

                let report = rt.shutdown();
                assert!(
                    !report.timed_out,
                    "serial pool thread deadlocked: {report:?}"
                );
                assert_eq!(report.live_jobs, 0);
            }
            "probe_b_serial_post_shutdown_clear_reenter" => {
                let rt = init(AppInfo {
                    name: "d1b02_b",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 50\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let entered = Gate::new();
                let release = Gate::new();
                let (e, r) = (Arc::clone(&entered), Arc::clone(&release));
                let serial: Serial<ReenterSerialOnDrop> = ex.serial(
                    "d1b02_b_serial",
                    NonZeroUsize::new(4).unwrap(),
                    (),
                    move |_, batch: &mut Batch<'_, ReenterSerialOnDrop>| {
                        for _ in batch.drain() {
                            e.open();
                            let _ = r.wait(Duration::from_secs(2));
                        }
                    },
                );
                assert!(
                    serial
                        .try_send(ReenterSerialOnDrop {
                            serial: Mutex::new(None),
                        })
                        .is_ok()
                );
                assert!(entered.wait(Duration::from_secs(2)));
                // Queue an item whose Drop calls serial.len() and drops Serial.
                assert!(
                    serial
                        .try_send(ReenterSerialOnDrop {
                            serial: Mutex::new(Some(serial.clone())),
                        })
                        .is_ok()
                );

                let _report = rt.shutdown();
                release.open();
                let res = serial.try_send(ReenterSerialOnDrop {
                    serial: Mutex::new(None),
                });
                assert!(matches!(res, Err(SendError::Gone(_))));
            }
            "probe_c_coalescing_value_holds_producer" => {
                // 1. In-place overwrite
                let (tx, rx) =
                    Coalescing::<u32, ValWithProducer>::new(NonZeroUsize::new(2).unwrap());
                assert!(tx.push(1, ValWithProducer { _prod: tx.clone() }).is_ok());
                assert!(tx.push(1, ValWithProducer { _prod: tx.clone() }).is_ok());
                // 2. Overflow clear
                assert!(tx.push(2, ValWithProducer { _prod: tx.clone() }).is_ok());
                assert!(tx.push(3, ValWithProducer { _prod: tx.clone() }).is_ok());
                // 3. Coalescing::drop clearing remaining values holding Producer
                drop(rx);
                drop(tx);
            }
            other => panic!("unknown case {other}"),
        }
        return;
    }

    run_with_hard_deadline(
        "probe_a_serial_gone_clear_self_handle",
        Duration::from_secs(3),
    );
    run_with_hard_deadline(
        "probe_b_serial_post_shutdown_clear_reenter",
        Duration::from_secs(3),
    );
    run_with_hard_deadline(
        "probe_c_coalescing_value_holds_producer",
        Duration::from_secs(3),
    );
}
