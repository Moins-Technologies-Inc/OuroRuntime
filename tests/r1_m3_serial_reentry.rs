//! Round 1 m3 watchdog tests: re-entrant Serial::try_send and Serial::len from
//! M::drop, S::drop, and tracing Layer::on_event complete within <= 5 s without deadlocking.

use core::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use ouro_runtime::{AppInfo, AppKind, Serial, exec, init};
use tracing_subscriber::layer::SubscriberExt;

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

#[test]
fn m3_serial_reentry_from_msg_drop_state_drop_and_layer_on_event() {
    let rt = init(AppInfo {
        name: "r1-m3-reentry",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. Re-entrant Serial::try_send + len from M::drop.
    {
        struct ReentrantMsg {
            id: u32,
            handle: Arc<Mutex<Option<Arc<Serial<ReentrantMsg>>>>>,
            reentered: Arc<AtomicBool>,
        }
        impl Drop for ReentrantMsg {
            fn drop(&mut self) {
                if self.id == 1 {
                    let h = self.handle.lock().unwrap().clone();
                    if let Some(serial) = h {
                        let _len = serial.len();
                        let _res = serial.try_send(ReentrantMsg {
                            id: 2,
                            handle: Arc::clone(&self.handle),
                            reentered: Arc::clone(&self.reentered),
                        });
                        self.reentered.store(true, Ordering::Release);
                    }
                }
            }
        }

        let slot: Arc<Mutex<Option<Arc<Serial<ReentrantMsg>>>>> = Arc::new(Mutex::new(None));
        let reentered = Arc::new(AtomicBool::new(false));
        let (done_tx, done_rx) = mpsc::channel::<u32>();

        let serial = Arc::new(ex.serial(
            "m3-msg-drop",
            nz(4),
            (),
            move |(), batch: &mut ouro_runtime::Batch<'_, ReentrantMsg>| {
                for m in batch.drain() {
                    let id = m.id;
                    drop(m);
                    let _sent = done_tx.send(id);
                }
            },
        ));
        *slot.lock().unwrap() = Some(Arc::clone(&serial));

        let t0 = Instant::now();
        assert!(
            serial
                .try_send(ReentrantMsg {
                    id: 1,
                    handle: Arc::clone(&slot),
                    reentered: Arc::clone(&reentered),
                })
                .is_ok(),
            "send 1"
        );

        assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        assert!(reentered.load(Ordering::Acquire));
        assert!(t0.elapsed() <= Duration::from_secs(5));
        *slot.lock().unwrap() = None;
    }

    // 2. Re-entrant Serial::try_send + len from S::drop (calling another Serial and checking len).
    {
        let (done_tx, done_rx) = mpsc::channel::<u32>();
        let secondary = Arc::new(
            ex.serial("m3-sdrop-secondary", nz(4), (), move |(), batch| {
                for v in batch.drain() {
                    let _sent = done_tx.send(v);
                }
            }),
        );

        struct StateDropProbe {
            secondary: Arc<Serial<u32>>,
            ran: Arc<AtomicBool>,
        }
        impl Drop for StateDropProbe {
            fn drop(&mut self) {
                let _len = self.secondary.len();
                let _res = self.secondary.try_send(77);
                self.ran.store(true, Ordering::Release);
            }
        }

        let ran = Arc::new(AtomicBool::new(false));
        let primary = ex.serial(
            "m3-sdrop-primary",
            nz(2),
            StateDropProbe {
                secondary: Arc::clone(&secondary),
                ran: Arc::clone(&ran),
            },
            |_s, batch: &mut ouro_runtime::Batch<'_, u32>| {
                let _ = batch.drain().count();
            },
        );

        let t0 = Instant::now();
        primary.try_send(1).expect("send primary");
        drop(primary);

        assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 77);
        assert!(ran.load(Ordering::Acquire));
        assert!(t0.elapsed() <= Duration::from_secs(5));
    }

    // 3. Re-entrant Serial::try_send + len from tracing Layer::on_event.
    {
        struct ReenterLayer {
            serial: Arc<Serial<u32>>,
            hits: Arc<AtomicUsize>,
        }
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ReenterLayer {
            fn on_event(
                &self,
                _event: &tracing::Event<'_>,
                _ctx: tracing_subscriber::layer::Context<'_, S>,
            ) {
                if self.hits.fetch_add(1, Ordering::AcqRel) == 0 {
                    let _len = self.serial.len();
                    let _res = self.serial.try_send(999);
                }
            }
        }

        let (done_tx, done_rx) = mpsc::channel::<u32>();
        let serial = Arc::new(ex.serial("m3-layer", nz(1), (), move |(), batch| {
            for v in batch.drain() {
                let _sent = done_tx.send(v);
            }
        }));
        let hits = Arc::new(AtomicUsize::new(0));
        let sub = tracing_subscriber::registry().with(ReenterLayer {
            serial: Arc::clone(&serial),
            hits: Arc::clone(&hits),
        });

        let t0 = Instant::now();
        tracing::subscriber::with_default(sub, || {
            tracing::warn!("trigger layer reentry");
        });
        assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 999);
        assert!(hits.load(Ordering::Acquire) >= 1);
        assert!(t0.elapsed() <= Duration::from_secs(5));
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
