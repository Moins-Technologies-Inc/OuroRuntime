//! RED re-entry matrix test for invariant I10:
//! Every caller kind (tracing layer, panic hook, user Drop, Serial handler, blocking job,
//! async worker) × every phase (init/first exec, normal running, shutdown) completes
//! within a hard deadline with no deadlock and no panic (either succeeding or returning
//! a typed error).

use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_runtime::queue::{Coalescing, Producer};
use ouro_runtime::{AppInfo, AppKind, ExecError, JobError, SendError, Serial, exec, init};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;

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

struct ExecOnEveryEventLayer(Arc<AtomicBool>);

impl<S: tracing::Subscriber> Layer<S> for ExecOnEveryEventLayer {
    fn on_event(
        &self,
        _event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        // Must never deadlock during init, first exec(), running, or shutdown!
        drop(exec());
        self.0.store(true, Ordering::SeqCst);
    }
}

struct ReentrantDropMsg {
    serial: Mutex<Option<Serial<Self>>>,
}

impl Drop for ReentrantDropMsg {
    fn drop(&mut self) {
        drop(exec());
        if let Some(s) = self.serial.get_mut().unwrap().take() {
            let _len = s.len();
            drop(s);
        }
    }
}

struct ReentrantDropVal {
    _prod: Producer<u32, Self>,
}

impl Drop for ReentrantDropVal {
    fn drop(&mut self) {
        drop(exec());
    }
}

fn run_case(case: &str, timeout: Duration) {
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("i10_reentry_matrix_caller_kinds_times_phases")
        .arg("--nocapture")
        .env("OURO_I10_CASE", case)
        .spawn()
        .expect("spawn child");

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            assert!(
                status.success(),
                "I10 case `{case}` failed with status {status:?}"
            );
            return;
        }
        if Instant::now() >= deadline {
            drop(child.kill());
            drop(child.wait());
            panic!("DEADLOCK: I10 case `{case}` exceeded hard deadline {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn i10_reentry_matrix_caller_kinds_times_phases() {
    if let Ok(case) = std::env::var("OURO_I10_CASE") {
        match case.as_str() {
            "tracing_layer_all_phases" => {
                let hit = Arc::new(AtomicBool::new(false));
                let sub =
                    tracing_subscriber::registry().with(ExecOnEveryEventLayer(Arc::clone(&hit)));
                tracing::subscriber::with_default(sub, || {
                    // Phase 1: init + first lazy exec()
                    let rt = init(AppInfo {
                        name: "i10_layer",
                        version: "0.1.0",
                        kind: AppKind::Test,
                    })
                    .expect("init");
                    let ex = exec().expect("exec");
                    // Phase 2: running
                    assert_eq!(ex.blocking("run", || 1_u32).wait().unwrap(), 1);
                    // Phase 3: shutdown
                    assert!(!rt.shutdown().timed_out);
                    assert!(matches!(exec().err(), Some(ExecError::ShuttingDown)));
                });
                assert!(hit.load(Ordering::SeqCst));
            }
            "panic_hook_all_phases" => {
                let prev = std::panic::take_hook();
                std::panic::set_hook(Box::new(move |info| {
                    drop(exec());
                    prev(info);
                }));
                // Phase 1: before init
                assert!(std::panic::catch_unwind(|| panic!("before init")).is_err());
                let rt = init(AppInfo {
                    name: "i10_panic",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                // Phase 2: during running
                let _ex = exec().expect("exec");
                assert!(std::panic::catch_unwind(|| panic!("during running")).is_err());
                // Phase 3: after shutdown
                assert!(!rt.shutdown().timed_out);
                assert!(std::panic::catch_unwind(|| panic!("after shutdown")).is_err());
            }
            "user_drop_running_and_shutdown" => {
                let rt = init(AppInfo {
                    name: "i10_drop",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let ex = exec().expect("exec");

                let (tx, rx) =
                    Coalescing::<u32, ReentrantDropVal>::new(NonZeroUsize::new(2).unwrap());
                assert!(tx.push(1, ReentrantDropVal { _prod: tx.clone() }).is_ok());
                assert!(tx.push(1, ReentrantDropVal { _prod: tx.clone() }).is_ok());
                drop(rx);
                drop(tx);

                let entered = Gate::new();
                let release = Gate::new();
                let (e, r) = (Arc::clone(&entered), Arc::clone(&release));
                let serial: Serial<ReentrantDropMsg> = ex.serial(
                    "i10_drop_s",
                    NonZeroUsize::new(4).unwrap(),
                    (),
                    move |_, batch| {
                        for _ in batch.drain() {
                            e.open();
                            let _ = r.wait(Duration::from_secs(2));
                        }
                    },
                );
                assert!(
                    serial
                        .try_send(ReentrantDropMsg {
                            serial: Mutex::new(None),
                        })
                        .is_ok()
                );
                assert!(entered.wait(Duration::from_secs(2)));
                assert!(
                    serial
                        .try_send(ReentrantDropMsg {
                            serial: Mutex::new(Some(serial.clone())),
                        })
                        .is_ok()
                );
                let _report = rt.shutdown();
                release.open();
                assert!(matches!(
                    serial.try_send(ReentrantDropMsg {
                        serial: Mutex::new(None),
                    }),
                    Err(SendError::Gone(_))
                ));
            }
            "runtime_callers_across_running_and_shutdown" => {
                let rt = init(AppInfo {
                    name: "i10_callers",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let ex = exec().expect("exec");

                // Async worker calling exec() + refused blocking facade (typed Reentrant)
                let async_ok = ex
                    .async_spawn("i10_async", async {
                        let ex2 = exec().expect("exec inside async");
                        matches!(
                            ex2.blocking("inner", || 1_u32).wait(),
                            Err(JobError::Reentrant { .. })
                        )
                    })
                    .wait()
                    .unwrap();
                assert!(async_ok);

                // Blocking job calling exec()
                let blk_ok = ex
                    .blocking("i10_blk", || {
                        let ex2 = exec().expect("exec inside blocking");
                        ex2.run(async { 2_u32 }, Duration::from_secs(1)).unwrap()
                    })
                    .wait()
                    .unwrap();
                assert_eq!(blk_ok, 2);

                // Serial handler calling exec()
                let done = Gate::new();
                let d = Arc::clone(&done);
                let s = ex.serial(
                    "i10_serial",
                    NonZeroUsize::new(2).unwrap(),
                    (),
                    move |_, batch| {
                        for _ in batch.drain() {
                            let ex2 = exec().expect("exec inside serial");
                            assert_eq!(
                                ex2.run(async { 3_u32 }, Duration::from_secs(1)).unwrap(),
                                3
                            );
                            d.open();
                        }
                    },
                );
                s.try_send(()).unwrap();
                assert!(done.wait(Duration::from_secs(2)));

                // Shutdown while background callers loop on exec()
                let stop = Arc::new(AtomicBool::new(false));
                let stop_c = Arc::clone(&stop);
                let looper = ex.blocking("i10_sd_loop", move || {
                    while !stop_c.load(Ordering::Relaxed) {
                        match exec() {
                            Ok(_) => std::thread::yield_now(),
                            Err(ExecError::ShuttingDown) => break,
                            Err(other) => panic!("unexpected exec err: {other}"),
                        }
                    }
                });
                let _rep = rt.shutdown();
                stop.store(true, Ordering::SeqCst);
                drop(looper.wait());
            }
            other => panic!("unknown case {other}"),
        }
        return;
    }

    for case in [
        "tracing_layer_all_phases",
        "panic_hook_all_phases",
        "user_drop_running_and_shutdown",
        "runtime_callers_across_running_and_shutdown",
    ] {
        run_case(case, Duration::from_secs(4));
    }
}
