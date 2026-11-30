//! Integration tests for Slice 2 channels (`bounded`, `unbounded`, `oneshot`, R10).

use core::num::NonZeroUsize;
use std::time::Duration;

use ouro_runtime::chan::{self, TryRecvError, TrySendError};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Instant;

use ouro_runtime::{AppInfo, AppKind, LogConfig, RecvError, RuntimeConfig, exec, init};

#[test]
fn chan_bounded_unbounded_oneshot_and_r10() {
    let rt = init(AppInfo {
        name: "chan-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let mut rt_cfg = RuntimeConfig::default();
    rt_cfg.set_blocking_max(4);
    rt.apply(&LogConfig::default(), &rt_cfg)
        .expect("apply blocking_max=4");
    let ex = exec().expect("exec");

    // 1. Bounded channel: try_send returns Full without blocking.
    let (tx, mut rx) = chan::bounded::<u32>(NonZeroUsize::new(2).expect("non-zero"));
    assert_eq!(tx.try_send(10), Ok(()));
    assert_eq!(tx.try_send(20), Ok(()));
    assert_eq!(tx.try_send(30), Err(TrySendError::Full(30)));
    assert_eq!(rx.try_recv(), Ok(10));
    assert_eq!(rx.recv_blocking().expect("main recv_blocking"), Some(20));
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    drop(tx);
    assert_eq!(rx.recv_blocking().expect("closed recv_blocking"), None);

    // 2. Unbounded channel: send never blocks; recv works async & blocking.
    let (utx, mut urx) = chan::unbounded::<u32>();
    for i in 0..16 {
        utx.send(i).expect("unbounded send");
    }
    drop(utx);
    let mut got = Vec::new();
    while let Some(v) = urx.recv_blocking().expect("unbounded recv_blocking") {
        got.push(v);
    }
    assert_eq!(got, (0..16).collect::<Vec<_>>());

    // 3. Oneshot across threads.
    let (otx, orx) = chan::oneshot::<&'static str>();
    let sender_job = ex.blocking("oneshot-send", move || {
        otx.send("hello").expect("oneshot send");
    });
    assert_eq!(orx.recv_blocking().expect("oneshot recv_blocking"), "hello");
    sender_job.wait().expect("sender job");

    // Dropped oneshot sender -> RecvError::Closed.
    let (otx2, orx2) = chan::oneshot::<u32>();
    drop(otx2);
    assert!(matches!(orx2.recv_blocking(), Err(RecvError::Closed)));

    // 4. R10: recv_blocking returns Err(RecvError::Reentrant) on async workers & block_on_local.
    let (_btx, mut brx) = chan::bounded::<u32>(NonZeroUsize::new(1).expect("non-zero"));
    let async_res = ex
        .async_spawn("r10-async-chan", async move { brx.recv_blocking() })
        .wait()
        .expect("async job");
    assert!(
        matches!(async_res, Err(RecvError::Reentrant { .. })),
        "recv_blocking must return Reentrant on async worker, got {async_res:?}"
    );

    let (_otx3, orx3) = chan::oneshot::<u32>();
    let bol_res = ex.block_on_local(async move { orx3.recv_blocking() });
    assert!(
        matches!(bol_res, Err(RecvError::Reentrant { .. })),
        "oneshot recv_blocking must return Reentrant inside block_on_local, got {bol_res:?}"
    );

    // 5. R10: recv_blocking SUCCEEDS on pool (blocking), cpu, dedicated threads, and Exec::enter.
    let (ptx, mut prx) = chan::bounded::<u32>(NonZeroUsize::new(4).expect("non-zero"));
    ptx.try_send(1).expect("send 1");
    let pool_val = ex
        .blocking("pool-recv", move || prx.recv_blocking().expect("pool recv"))
        .wait()
        .expect("pool job");
    assert_eq!(pool_val, Some(1));

    let (ctx, mut crx) = chan::bounded::<u32>(NonZeroUsize::new(4).expect("non-zero"));
    ctx.try_send(2).expect("send 2");
    let cpu_val = ex
        .cpu("cpu-recv", move || crx.recv_blocking().expect("cpu recv"))
        .wait()
        .expect("cpu job");
    assert_eq!(cpu_val, Some(2));

    let (dtx, mut drx) = chan::bounded::<u32>(NonZeroUsize::new(4).expect("non-zero"));
    let (res_tx, res_rx) = chan::oneshot::<Option<u32>>();
    let ded = ex
        .dedicated("chan-ded", move |_ctx| {
            let v = drx.recv_blocking().expect("dedicated recv");
            res_tx.send(v).expect("send result");
        })
        .expect("dedicated");
    dtx.try_send(3).expect("send 3");
    assert_eq!(
        ex.run(res_rx, Duration::from_secs(2))
            .expect("run")
            .expect("oneshot ok"),
        Some(3)
    );
    ded.join().expect("join dedicated");

    let (etx, mut erx) = chan::bounded::<u32>(NonZeroUsize::new(4).expect("non-zero"));
    etx.try_send(4).expect("send 4");
    let enter_val = ex.enter(|| erx.recv_blocking().expect("enter recv"));
    assert_eq!(enter_val, Some(4));

    // CORE-010:544 — chan::Receiver::recv_blocking succeeds inside Exec::serial on_batch.
    let (stx, srx) = chan::bounded::<u32>(NonZeroUsize::new(4).expect("non-zero"));
    let (sres_tx, sres_rx) = chan::oneshot::<Option<u32>>();
    let serial = ex.serial(
        "chan-serial",
        NonZeroUsize::new(4).expect("non-zero"),
        Some((srx, sres_tx)),
        |state, batch| {
            if batch.drain().count() > 0
                && let Some((mut rx, tx)) = state.take()
            {
                let v = rx.recv_blocking().expect("serial recv_blocking");
                tx.send(v).expect("serial send result");
            }
        },
    );
    stx.try_send(5).expect("send 5");
    serial.try_send(()).expect("serial try_send");
    assert_eq!(
        ex.run(sres_rx, Duration::from_secs(2))
            .expect("serial run")
            .expect("serial oneshot ok"),
        Some(5)
    );
    drop(serial);

    // 6. B1 regression: saturate all blocking_max = 4 pool threads in Receiver::recv_blocking
    //    and OneshotReceiver::recv_blocking fed by inner Exec::blocking / Exec::cpu jobs (< 1s).
    {
        let (done_tx, done_rx) = mpsc::channel();
        let ex_b1 = ex.clone();
        std::thread::spawn(move || {
            let entered = Arc::new(Barrier::new(4));
            let mut outer = Vec::with_capacity(4);
            for i in 0..4usize {
                let b = Arc::clone(&entered);
                let ex_c = ex_b1.clone();
                outer.push(ex_b1.blocking("b1-outer-recv", move || {
                    b.wait();
                    if i % 2 == 0 {
                        let (tx, mut rx) = chan::bounded::<usize>(NonZeroUsize::MIN);
                        let producer = if i == 0 {
                            ex_c.blocking("b1-inner-blocking", move || {
                                tx.try_send(i + 10).expect("send bounded");
                            })
                        } else {
                            ex_c.cpu("b1-inner-cpu", move || {
                                tx.try_send(i + 10).expect("send bounded");
                            })
                        };
                        let val = rx.recv_blocking().expect("recv_blocking").expect("some");
                        producer.wait().expect("producer");
                        val
                    } else {
                        let (tx, rx) = chan::oneshot::<usize>();
                        let producer = if i == 1 {
                            ex_c.blocking("b1-inner-oneshot-blocking", move || {
                                tx.send(i + 10).expect("send oneshot");
                            })
                        } else {
                            ex_c.cpu("b1-inner-oneshot-cpu", move || {
                                tx.send(i + 10).expect("send oneshot");
                            })
                        };
                        let val = rx.recv_blocking().expect("oneshot recv_blocking");
                        producer.wait().expect("producer");
                        val
                    }
                }));
            }
            let mut sum = 0usize;
            for j in outer {
                sum += j.wait().expect("b1 outer wait");
            }
            let _sent = done_tx.send(sum);
        });
        let t0 = Instant::now();
        let sum = done_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("B1: pool-thread recv_blocking deadlocked (> 1s)");
        assert_eq!(sum, 10 + 11 + 12 + 13);
        assert!(
            t0.elapsed() < Duration::from_secs(1),
            "B1 took too long: {:?}",
            t0.elapsed()
        );
    }

    let report = rt.shutdown();
    assert!(!report.timed_out);
    assert_eq!(report.live_jobs, 0);
}
