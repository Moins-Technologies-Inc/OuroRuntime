//! Process-level tests for `ouro-proc` lifecycle, `Job::abort()`, panic survival, and shutdown join (F3).

#![cfg(target_os = "linux")]

use std::fs;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use ouro_runtime::{AppInfo, AppKind, JobError, ProcessSpec, Signal, exec, init};
use tracing_subscriber::layer::SubscriberExt;

fn run_mode(mode: &str) -> std::process::Output {
    let exe = std::env::current_exe().expect("current_exe");
    Command::new(exe)
        .arg("--exact")
        .arg("proc_lifecycle_child")
        .arg("--nocapture")
        .env("OURO_PROC_LIFECYCLE_MODE", mode)
        .output()
        .expect("spawn proc_lifecycle_child")
}

struct PanicOnceOnProcLayer {
    hits: Arc<AtomicUsize>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PanicOnceOnProcLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if std::thread::current().name() != Some("ouro-proc") {
            return;
        }
        if !event.metadata().target().starts_with("ouro_runtime") {
            return;
        }
        if self.hits.fetch_add(1, Ordering::AcqRel) == 0 {
            panic!("intentional layer panic on ouro-proc");
        }
    }
}

#[test]
fn proc_lifecycle_child() {
    let Ok(mode) = std::env::var("OURO_PROC_LIFECYCLE_MODE") else {
        return;
    };
    match mode.as_str() {
        "abort_queued" => {
            let rt = init(AppInfo {
                name: "proc-abort-test",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let ex = exec().expect("exec");

            let tmp = std::env::temp_dir().join(format!("ouro-proc-abort-{}", std::process::id()));
            drop(fs::remove_dir_all(&tmp));
            fs::create_dir_all(&tmp).expect("mkdir");
            let marker = tmp.join("aborted_ran");

            // Warm up ouro-proc so it is running.
            let warm = ex
                .spawn_process("warm", ProcessSpec::new("/usr/bin/true"))
                .wait()
                .expect("job")
                .expect("spawn");
            assert!(warm.wait_with_output().expect("warm wait").status.success());

            // Queue a batch of jobs and immediately abort the last one while earlier ones
            // occupy ouro-proc.
            let mut blockers = Vec::new();
            for _ in 0..32 {
                blockers.push(ex.spawn_process("blocker", ProcessSpec::new("/usr/bin/true")));
            }
            let target = ex.spawn_process(
                "aborted-job",
                ProcessSpec::new("/usr/bin/touch").arg(&marker),
            );
            target.abort();

            let res = target.wait();
            for b in blockers {
                if let Ok(Ok(mut c)) = b.wait() {
                    drop(c.wait());
                }
            }

            assert!(
                matches!(res, Err(JobError::Cancelled)),
                "expected JobError::Cancelled for aborted queued spawn_process, got {res:?}"
            );
            assert!(
                !marker.exists(),
                "aborted queued spawn_process must not execute child"
            );

            drop(fs::remove_dir_all(&tmp));
            let _ = rt.shutdown();
        }
        "layer_panic_survives" => {
            let hits = Arc::new(AtomicUsize::new(0));
            let sub = tracing_subscriber::registry().with(PanicOnceOnProcLayer {
                hits: Arc::clone(&hits),
            });
            tracing::subscriber::set_global_default(sub).expect("set_global_default");

            let ex = exec().expect("exec");
            let first = ex
                .spawn_process("panic-first", ProcessSpec::new("/usr/bin/true"))
                .wait();
            assert!(
                matches!(first, Err(JobError::Panicked { .. })),
                "expected JobError::Panicked when layer panics on ouro-proc, got {first:?}"
            );

            // ouro-proc must survive the caught panic and serve subsequent spawn_process calls.
            let second = ex
                .spawn_process("survive-second", ProcessSpec::new("/usr/bin/true"))
                .wait()
                .expect("second job must succeed after caught panic")
                .expect("second spawn must succeed");
            let out = second.wait_with_output().expect("wait");
            assert!(out.status.success());
            assert!(hits.load(Ordering::Acquire) >= 2);
        }
        "shutdown_joins_proc" => {
            let rt = init(AppInfo {
                name: "proc-join-test",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let ex = exec().expect("exec");

            let child = ex
                .spawn_process("join-check", ProcessSpec::new("/usr/bin/true"))
                .wait()
                .expect("job")
                .expect("spawn");
            assert!(
                child
                    .wait_with_output()
                    .expect("child wait")
                    .status
                    .success()
            );

            assert!(
                ex.threads().iter().any(|t| t.name == "ouro-proc"),
                "ouro-proc must be listed before shutdown"
            );

            let report = rt.shutdown();
            assert!(!report.timed_out);
            assert_eq!(report.live_jobs, 0);

            // After rt.shutdown() returns, ouro-proc must have been joined and unregistered.
            assert!(
                !ex.threads().iter().any(|t| t.name == "ouro-proc"),
                "ouro-proc must be joined and unregistered before rt.shutdown() returns"
            );
        }
        "panicking_waker_survives" => {
            struct PanickingWaker {
                hits: Arc<AtomicUsize>,
            }
            impl Wake for PanickingWaker {
                fn wake(self: Arc<Self>) {
                    self.hits.fetch_add(1, Ordering::AcqRel);
                    panic!("intentional wake panic");
                }
                fn wake_by_ref(self: &Arc<Self>) {
                    self.hits.fetch_add(1, Ordering::AcqRel);
                    panic!("intentional wake_by_ref panic");
                }
            }

            let rt = init(AppInfo {
                name: "proc-waker-panic",
                version: "0.1.0",
                kind: AppKind::Test,
            })
            .expect("init");
            let ex = exec().expect("exec");

            let mut sentinel = ex
                .spawn_process(
                    "pdeathsig-sentinel",
                    ProcessSpec::new("/usr/bin/sleep")
                        .arg("30")
                        .parent_death_signal(Signal::KILL),
                )
                .wait()
                .expect("sentinel job")
                .expect("sentinel spawn");

            let hits = Arc::new(AtomicUsize::new(0));
            let waker = Waker::from(Arc::new(PanickingWaker {
                hits: Arc::clone(&hits),
            }));
            let mut cx = Context::from_waker(&waker);

            // (a) Normal spawn_process JobFuture polled with a panicking Waker.
            let mut saw_normal_pending = false;
            for _ in 0..8 {
                let mut blockers = Vec::new();
                for _ in 0..32 {
                    blockers
                        .push(ex.spawn_process("waker-blocker", ProcessSpec::new("/usr/bin/true")));
                }
                let mut fut = ex
                    .spawn_process("normal-panicking-waker", ProcessSpec::new("/usr/bin/true"))
                    .into_future();
                let pending = matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);
                for b in blockers {
                    if let Ok(Ok(mut c)) = b.wait() {
                        drop(c.wait());
                    }
                }
                if let Ok(Ok(mut c)) = ex
                    .spawn_process("barrier-normal", ProcessSpec::new("/usr/bin/true"))
                    .wait()
                {
                    drop(c.wait());
                }
                if pending {
                    saw_normal_pending = true;
                    break;
                }
            }
            assert!(
                saw_normal_pending,
                "failed to observe Poll::Pending on normal JobFuture"
            );

            // (b) Aborted spawn_process JobFuture polled with a panicking Waker.
            let mut saw_aborted_pending = false;
            for _ in 0..8 {
                let mut blockers = Vec::new();
                for _ in 0..32 {
                    blockers
                        .push(ex.spawn_process("abort-blocker", ProcessSpec::new("/usr/bin/true")));
                }
                let job =
                    ex.spawn_process("aborted-panicking-waker", ProcessSpec::new("/usr/bin/true"));
                job.abort();
                let mut fut = job.into_future();
                let pending = matches!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);
                for b in blockers {
                    if let Ok(Ok(mut c)) = b.wait() {
                        drop(c.wait());
                    }
                }
                if let Ok(Ok(mut c)) = ex
                    .spawn_process("barrier-abort", ProcessSpec::new("/usr/bin/true"))
                    .wait()
                {
                    drop(c.wait());
                }
                if pending {
                    saw_aborted_pending = true;
                    break;
                }
            }
            assert!(
                saw_aborted_pending,
                "failed to observe Poll::Pending on aborted JobFuture"
            );
            assert!(
                hits.load(Ordering::Acquire) >= 2,
                "expected panicking waker to be invoked on both normal and aborted paths, got {}",
                hits.load(Ordering::Acquire)
            );

            // Sentinel child with PR_SET_PDEATHSIG(SIGKILL) must still be alive.
            assert!(
                sentinel.try_wait().expect("sentinel try_wait").is_none(),
                "sentinel child died — ouro-proc thread crashed on panicking Waker"
            );
            assert!(
                ex.threads().iter().any(|t| t.name == "ouro-proc"),
                "ouro-proc must remain registered after panicking Waker"
            );

            // Subsequent spawn_process must still work.
            let follow_up = ex
                .spawn_process("follow-up", ProcessSpec::new("/usr/bin/true"))
                .wait()
                .expect("follow-up job")
                .expect("follow-up spawn");
            assert!(follow_up.wait_with_output().expect("wait").status.success());

            drop(sentinel.kill());
            drop(sentinel.wait());
            let _ = rt.shutdown();
        }
        other => panic!("unknown mode: {other}"),
    }
}

#[test]
fn abort_queued_spawn_process_cancels_before_start() {
    let out = run_mode("abort_queued");
    assert!(
        out.status.success(),
        "abort_queued failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn shutdown_joins_ouro_proc_before_returning() {
    let out = run_mode("shutdown_joins_proc");
    assert!(
        out.status.success(),
        "shutdown_joins_proc failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn panicking_waker_keeps_pdeathsig_child_and_ouro_proc_alive() {
    let out = run_mode("panicking_waker_survives");
    assert!(
        out.status.success(),
        "panicking_waker_survives failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
