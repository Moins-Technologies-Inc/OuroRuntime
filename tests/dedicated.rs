//! Integration tests for Slice 2 `Exec::dedicated`.

use std::sync::{Arc, Barrier};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, ExecError, JobError, ThreadInfo, exec, init};

#[test]
fn dedicated_thread_registration_comm_r10_and_shutdown() {
    let rt = init(AppInfo {
        name: "dedicated-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let entered_t = Arc::clone(&entered);
    let release_t = Arc::clone(&release);

    let handle = ex
        .dedicated("capture", move |ctx| {
            assert!(
                !ouro_runtime::on_async_worker(),
                "dedicated thread must not be an async worker (R10)"
            );
            assert_eq!(ctx.name(), "ouro-capture");
            assert!(!ctx.is_shutting_down());
            entered_t.wait();
            release_t.wait();
        })
        .expect("spawn dedicated");

    entered.wait();

    // Must appear in Exec::threads().
    let threads = ex.threads();
    assert!(
        threads.contains(&ThreadInfo {
            name: "ouro-capture".to_owned(),
            role: "dedicated",
        }),
        "Exec::threads() missing ouro-capture: {threads:?}"
    );

    // On Linux, /proc/self/task/*/comm must contain "ouro-capture".
    #[cfg(target_os = "linux")]
    {
        let mut comms = Vec::new();
        for entry in std::fs::read_dir("/proc/self/task").expect("read /proc/self/task") {
            let entry = entry.expect("dir entry");
            if let Ok(comm) = std::fs::read_to_string(entry.path().join("comm")) {
                comms.push(comm.trim().to_owned());
            }
        }
        assert!(
            comms.iter().any(|c| c == "ouro-capture"),
            "/proc/self/task/*/comm missing ouro-capture: {comms:?}"
        );
    }

    release.wait();
    handle.join().expect("join dedicated");

    // Once exited and joined, it must be unregistered from Exec::threads().
    let threads_after = ex.threads();
    assert!(
        !threads_after.iter().any(|t| t.name == "ouro-capture"),
        "exited dedicated thread must be unregistered: {threads_after:?}"
    );

    // Long name truncated cleanly to <= 15 bytes.
    let long_handle = ex
        .dedicated("very-long-dedicated-worker-name", |ctx| {
            assert!(ctx.name().len() <= 15);
            assert!(ctx.name().starts_with("ouro-"));
        })
        .expect("spawn long-name dedicated");
    assert!(long_handle.name().len() <= 15);
    long_handle.join().expect("join long-name");

    // M3: Panicking dedicated thread yields JobError::Panicked and unregisters from Exec::threads().
    let panic_handle = ex
        .dedicated("panic-ded", |_ctx| {
            panic!("intentional dedicated panic");
        })
        .expect("spawn panic dedicated");
    let panic_res = panic_handle.join();
    assert!(
        matches!(
            panic_res,
            Err(JobError::Panicked {
                name: "panic-ded",
                ..
            })
        ),
        "panicking dedicated thread must return JobError::Panicked, got {panic_res:?}"
    );
    assert!(
        !ex.threads().iter().any(|t| t.name == "ouro-panic-ded"),
        "panicked dedicated thread must be unregistered from Exec::threads()"
    );

    // M3: Calling Dedicated::join() on an async worker returns Err(JobError::Reentrant).
    let reentrant_handle = ex
        .dedicated("reent-ded", |_ctx| {})
        .expect("spawn reentrant dedicated");
    let reent_res = ex
        .async_spawn("ded-join-r10", async move { reentrant_handle.join() })
        .wait()
        .expect("async job");
    assert!(
        matches!(reent_res, Err(JobError::Reentrant { .. })),
        "Dedicated::join() on async worker must return JobError::Reentrant, got {reent_res:?}"
    );

    // Shutdown sets ctx.is_shutting_down(), wakes event-driven wait_shutdown(), and refuses new dedicated threads.
    let (tx, rx) = std::sync::mpsc::channel();
    let obs_ready = Arc::new(Barrier::new(2));
    let obs_ready_t = Arc::clone(&obs_ready);
    let shut_handle = ex
        .dedicated("shut-obs", move |mut ctx| {
            assert!(
                !ctx.wait_shutdown_timeout(Duration::from_millis(5)),
                "wait_shutdown_timeout must return false before shutdown"
            );
            obs_ready_t.wait();
            ctx.wait_shutdown();
            tx.send(ctx.is_shutting_down()).expect("send shutdown");
        })
        .expect("spawn shutdown observer");
    obs_ready.wait();

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert!(
        rx.recv_timeout(Duration::from_secs(2))
            .expect("shutdown observed"),
        "DedicatedCtx must observe shutdown"
    );
    shut_handle.join().expect("join shutdown observer");

    let after_shut = ex.dedicated("after-shutdown", |_| {});
    assert!(
        matches!(after_shut, Err(ExecError::ShuttingDown)),
        "dedicated after shutdown must return ShuttingDown"
    );
}
