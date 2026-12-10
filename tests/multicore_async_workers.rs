//! Integration tests for Slice 5 multi-thread scheduler (`async_workers = 4`), census,
//! and F8/F26 first-park handshake (`on_async_worker()` on unwrapped tokio tasks).
#![cfg(feature = "multicore")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RunError, RuntimeConfig, exec, init};

#[cfg(target_os = "linux")]
fn read_thread_comms() -> Vec<String> {
    let mut comms = Vec::new();
    for entry in std::fs::read_dir("/proc/self/task").expect("read /proc/self/task") {
        let path = entry.expect("entry").path().join("comm");
        if let Ok(name) = std::fs::read_to_string(path) {
            comms.push(name.trim().to_owned());
        }
    }
    comms.sort();
    comms
}

#[test]
fn multi_thread_workers_census_and_unwrapped_r10_flag() {
    let rt = init(AppInfo {
        name: "multicore-async-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");

    let mut cfg = RuntimeConfig::default();
    cfg.set_async_workers(4);
    rt.apply(&LogConfig::default(), &cfg)
        .expect("apply async_workers=4");

    #[cfg(target_os = "linux")]
    let before_comms = read_thread_comms();

    let ex = exec().expect("exec");
    assert_eq!(ex.budget().async_workers.get(), 4);

    let registered = ex.threads();
    let async_registered: Vec<_> = registered.iter().filter(|t| t.role == "async").collect();
    assert_eq!(
        async_registered.len(),
        4,
        "expected 4 async workers: {registered:?}"
    );

    #[cfg(target_os = "linux")]
    {
        let comms = read_thread_comms();
        let worker_comms: Vec<_> = comms.iter().filter(|c| c.starts_with("ouro-rt-")).collect();
        assert_eq!(
            worker_comms.len(),
            4,
            "expected exactly 4 persistent ouro-rt-* workers; comms={comms:?}"
        );
        assert!(
            !comms
                .iter()
                .any(|c| c == "ouro-async" || c.starts_with("tokio-runtime-w")),
            "unexpected async/tokio thread in multi-thread flavour: {comms:?}"
        );
        assert_eq!(
            comms.len(),
            before_comms.len() + 4,
            "expected exactly 4 new worker threads (zero extra driver thread); before={before_comms:?}, after={comms:?}"
        );
    }

    // F8/F26 Acceptance 10: 1 000 unwrapped tasks submitted via `ex.tokio().spawn` immediately
    // after `exec()` returns MUST all see `on_async_worker() == true`.
    let bad_count = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(1_000);
    for _ in 0..1_000 {
        let bad = Arc::clone(&bad_count);
        let ex_c = ex.clone();
        handles.push(ex.tokio().spawn(async move {
            if !ouro_runtime::on_async_worker() {
                bad.fetch_add(1, Ordering::AcqRel);
            }
            // R10: synchronous facade must refuse with Reentrant even in unwrapped task.
            let res = ex_c.run(async { 1usize }, Duration::from_secs(1));
            assert!(matches!(res, Err(RunError::Reentrant { .. })));
        }));
    }
    ex.run(
        async move {
            for h in handles {
                h.await.expect("unwrapped task ok");
            }
        },
        Duration::from_secs(10),
    )
    .expect("join 1000 unwrapped tasks");
    assert_eq!(
        bad_count.load(Ordering::Acquire),
        0,
        "every unwrapped task on multi-thread workers must see on_async_worker() == true"
    );

    // Blocking jobs still see on_async_worker() == false and can block safely.
    let blk_ok = ex
        .blocking("mc-blk", || {
            assert!(!ouro_runtime::on_async_worker());
            42usize
        })
        .wait()
        .expect("blocking ok");
    assert_eq!(blk_ok, 42);

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
