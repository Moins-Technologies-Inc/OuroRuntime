//! Targeted tests killing Track B surviving mutants D12, D14, D15, D17, D21, D22/D23 (D1B-F3)
//! and closing Track A D1-F5 gaps (`InitError::Subscriber` rollback, `block_on_local` panic
//! unwind, and `ex.threads().is_empty()` after shutdown).

use std::num::NonZeroUsize;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_config::__private::toml_edit;
use ouro_runtime::queue::{Coalescing, Item};
use ouro_runtime::{
    AppInfo, AppKind, InitError, JobError, LogConfig, RecvError, RunError, RuntimeConfig, exec,
    init, on_async_worker,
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

fn run_case(case: &str) {
    let exe = std::env::current_exe().expect("current_exe");
    let out = Command::new(exe)
        .arg("--exact")
        .arg("d1b_03_surviving_mutants_and_d1_f5_gaps")
        .arg("--nocapture")
        .env("OURO_D1B03_CASE", case)
        .output()
        .expect("spawn child");
    assert!(
        out.status.success(),
        "case `{case}` failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn d1b_03_surviving_mutants_and_d1_f5_gaps() {
    if let Ok(case) = std::env::var("OURO_D1B03_CASE") {
        match case.as_str() {
            "d12_detach_report_counted" => {
                let rt = init(AppInfo {
                    name: "d12",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 50\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let attached = Gate::new();
                let a = Arc::clone(&attached);
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                ex.blocking("d12_blk", move || {
                    assert!(a.wait(Duration::from_secs(2)));
                    let rep = rt.shutdown();
                    let _sent = tx.send(rep);
                    Err::<(), std::io::Error>(std::io::Error::other("err"))
                })
                .detach_report();
                attached.open();
                let report = rx.recv_timeout(Duration::from_secs(2)).expect("recv");
                assert!(
                    report.timed_out && report.live_jobs >= 2,
                    "detach_report wrapper task + blocking job must both be counted: {report:?}"
                );
            }
            "d14_d15_zero_timeout_and_completed_wait_timeout_r10" => {
                // D14: Duration::ZERO returns immediately ready values for Coalescing & Job.
                let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
                tx.push(1, 10).unwrap();
                assert_eq!(rx.recv_timeout(Duration::ZERO).unwrap(), Item::Value(1, 10));
                drop(tx);
                assert!(matches!(
                    rx.recv_timeout(Duration::ZERO),
                    Err(RecvError::Closed)
                ));

                let rt = init(AppInfo {
                    name: "d14_d15",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let ex = exec().expect("exec");

                // D14 on Job: wait until blocking job finishes, then wait_timeout(ZERO) must return Ok.
                let done = Gate::new();
                let d = Arc::clone(&done);
                let job = ex.blocking("d14_ready", move || {
                    d.open();
                    77_u32
                });
                assert!(done.wait(Duration::from_secs(2)));
                // Wait for a subsequent job on the same runtime to be sure completion published.
                assert_eq!(ex.blocking("d14_barrier", || 1_u32).wait().unwrap(), 1);
                assert_eq!(job.wait_timeout(Duration::ZERO).unwrap(), 77);

                // D15: already-completed Job::wait_timeout called on async worker MUST return Reentrant.
                let d2 = Gate::new();
                let d2_c = Arc::clone(&d2);
                let completed_job = ex.blocking("d15_ready", move || {
                    d2_c.open();
                    99_u32
                });
                assert!(d2.wait(Duration::from_secs(2)));
                assert_eq!(ex.blocking("d15_barrier", || 2_u32).wait().unwrap(), 2);
                let res = ex
                    .async_spawn("d15_async", async move {
                        completed_job.wait_timeout(Duration::from_secs(1))
                    })
                    .wait()
                    .expect("outer wait");
                assert!(
                    matches!(res, Err(JobError::Reentrant { .. })),
                    "completed Job::wait_timeout on async worker must return Reentrant, got {res:?}"
                );

                // D1-F5: block_on_local panic unwind must restore on_async_worker() to false.
                let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ex.block_on_local(async {
                        assert!(on_async_worker());
                        panic!("deliberate block_on_local panic");
                    });
                }));
                assert!(unwound.is_err());
                assert!(
                    !on_async_worker(),
                    "on_async_worker() must reset to false after block_on_local panic unwind"
                );

                assert!(!rt.shutdown().timed_out);
            }
            "d17_exec_run_r10_before_shutdown" => {
                let rt = init(AppInfo {
                    name: "d17",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let ex = exec().expect("exec");
                let ex_c = ex.clone();
                let res = ex
                    .async_spawn("d17", async move {
                        let rep = rt.shutdown();
                        assert!(rep.timed_out && rep.live_jobs >= 1);
                        ex_c.run(async { 1_u32 }, Duration::from_secs(1))
                    })
                    .wait()
                    .expect("outer wait");
                assert!(
                    matches!(res, Err(RunError::Reentrant { .. })),
                    "Exec::run on async worker during shutdown must return Reentrant, got {res:?}"
                );
            }
            "d21_d22_d23_inflight_and_post_shutdown_jobs_and_threads_clear" => {
                let rt = init(AppInfo {
                    name: "d21",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let ex = exec().expect("exec");
                assert!(!ex.threads().is_empty());

                let started = Gate::new();
                let s = Arc::clone(&started);
                let inflight = ex.async_spawn("d21_inflight", async move {
                    s.open();
                    std::future::pending::<()>().await;
                });
                assert!(started.wait(Duration::from_secs(2)));

                let report = rt.shutdown();
                assert!(!report.timed_out);
                assert_eq!(report.live_jobs, 0);
                // D1B-F5: ex.threads() must be empty after shutdown completes.
                assert!(
                    ex.threads().is_empty(),
                    "ex.threads() must be cleared after shutdown, got {:?}",
                    ex.threads()
                );
                // D21: in-flight async job dropped by shutdown must report JobError::ShuttingDown.
                assert!(
                    matches!(inflight.wait(), Err(JobError::ShuttingDown)),
                    "in-flight async job dropped by shutdown must yield JobError::ShuttingDown"
                );

                // D22/D23: post-shutdown async_spawn and blocking must never run the future/closure.
                let async_ran = Arc::new(AtomicBool::new(false));
                let ar = Arc::clone(&async_ran);
                let post_a = ex.async_spawn("post_a", async move {
                    ar.store(true, Ordering::SeqCst);
                });
                assert!(matches!(post_a.wait(), Err(JobError::ShuttingDown)));
                assert!(!async_ran.load(Ordering::SeqCst));

                let blk_ran = Arc::new(AtomicBool::new(false));
                let br = Arc::clone(&blk_ran);
                let post_b = ex.blocking("post_b", move || {
                    br.store(true, Ordering::SeqCst);
                });
                assert!(matches!(post_b.wait(), Err(JobError::ShuttingDown)));
                assert!(!blk_ran.load(Ordering::SeqCst));
            }
            "drain_window_rejects_run_async_spawn_and_blocking" => {
                // Kills R06, D22, D23: while `rt.shutdown()` is inside its `shutdown_timeout_ms`
                // drain window (so `ouro-async` is still alive polling tasks!), `Exec::run`,
                // `Exec::async_spawn`, and `Exec::blocking` MUST reject immediately with
                // `ShuttingDown` and never execute the future or closure.
                let rt = init(AppInfo {
                    name: "drain_win",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .expect("init");
                let cfg: RuntimeConfig =
                    toml_edit::de::from_str("shutdown_timeout_ms = 250\n").expect("cfg");
                rt.apply(&LogConfig::default(), &cfg).expect("apply");
                let ex = exec().expect("exec");

                let in_shutdown = Gate::new();
                let release_holder = Gate::new();
                let (ins, rel) = (Arc::clone(&in_shutdown), Arc::clone(&release_holder));
                let holder = ex.blocking("drain_holder", move || {
                    ins.open();
                    let _ = rel.wait(Duration::from_secs(5));
                });
                assert!(in_shutdown.wait(Duration::from_secs(2)));

                // Trigger shutdown on a background thread; `shutting_down` becomes true
                // immediately while `ouro-async` stays alive up to 250ms waiting on `holder`.
                let sd_thread = std::thread::spawn(move || rt.shutdown());
                // Wait until `exec()` observes `ShuttingDown` (proving `shutting_down == true`
                // while `ouro-async` is still in its 250ms drain window).
                let deadline = Instant::now() + Duration::from_secs(2);
                while ouro_runtime::exec().is_ok() && Instant::now() < deadline {
                    std::thread::yield_now();
                }

                // R06: Exec::run during active drain window must return Err(ShuttingDown).
                let run_res = ex.run(async { 1_u32 }, Duration::from_secs(1));
                assert!(
                    matches!(run_res, Err(RunError::ShuttingDown)),
                    "Exec::run during shutdown drain window must return ShuttingDown, got {run_res:?}"
                );
                // D22: Exec::async_spawn during active drain window must return Err(ShuttingDown).
                let a_res = ex.async_spawn("drain_a", async { 2_u32 }).wait();
                assert!(
                    matches!(a_res, Err(JobError::ShuttingDown)),
                    "Exec::async_spawn during shutdown drain window must return ShuttingDown, got {a_res:?}"
                );
                // D23: Exec::blocking during active drain window must return Err(ShuttingDown).
                let b_res = ex.blocking("drain_b", || 3_u32).wait();
                assert!(
                    matches!(b_res, Err(JobError::ShuttingDown)),
                    "Exec::blocking during shutdown drain window must return ShuttingDown, got {b_res:?}"
                );

                release_holder.open();
                let rep = sd_thread.join().expect("shutdown join");
                assert!(!rep.timed_out);
                holder.wait().expect("holder wait");
            }
            "init_subscriber_failure_rolls_back" => {
                // Pre-install a global subscriber so `init()` hits `InitError::Subscriber`
                // and must roll back `INITIALISED` to `false` (second call must NOT be AlreadyInitialised).
                tracing::subscriber::set_global_default(tracing_subscriber::registry())
                    .expect("install pre-existing global subscriber");
                let err1 = init(AppInfo {
                    name: "sub_fail_1",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .err()
                .expect("init must fail when subscriber is already set");
                assert!(
                    matches!(err1, InitError::Subscriber { .. }),
                    "expected InitError::Subscriber, got {err1:?}"
                );
                assert!(
                    std::error::Error::source(&err1).is_some(),
                    "InitError::Subscriber must expose real source()"
                );
                // Second init must still return Subscriber (proving INITIALISED rolled back).
                let err2 = init(AppInfo {
                    name: "sub_fail_2",
                    version: "0.1.0",
                    kind: AppKind::Test,
                })
                .err()
                .expect("second init must also fail");
                assert!(
                    matches!(err2, InitError::Subscriber { .. }),
                    "INITIALISED must roll back after Subscriber failure, got {err2:?}"
                );
            }
            other => panic!("unknown case {other}"),
        }
        return;
    }

    for case in [
        "d12_detach_report_counted",
        "d14_d15_zero_timeout_and_completed_wait_timeout_r10",
        "d17_exec_run_r10_before_shutdown",
        "d21_d22_d23_inflight_and_post_shutdown_jobs_and_threads_clear",
        "drain_window_rejects_run_async_spawn_and_blocking",
        "init_subscriber_failure_rolls_back",
    ] {
        run_case(case);
    }
}
