//! Integration tests for `queue::Coalescing` with `Exec`: R10 reentrancy on
//! `recv`/`recv_timeout`, async `next().await` wakeup latency, and `into_stream()` (CORE-010 acceptance 10 & 21).

use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::time::{Duration, Instant};

use futures_core::Stream;
use ouro_runtime::queue::{Coalescing, Item};
use ouro_runtime::{AppInfo, AppKind, RecvError, exec, init};

#[test]
fn coalescing_r10_reentrancy_async_wakeup_and_stream() {
    let rt = init(AppInfo {
        name: "coalescing_r10_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. R10: recv and recv_timeout refused on async_spawn and block_on_local.
    let (re_recv, re_to) = ex
        .async_spawn("q_r10_async", async {
            let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
            let r1 = rx.recv();
            let r2 = rx.recv_timeout(Duration::from_millis(5));
            (r1, r2)
        })
        .wait()
        .expect("outer wait");
    assert!(matches!(re_recv, Err(RecvError::Reentrant { .. })));
    assert!(matches!(re_to, Err(RecvError::Reentrant { .. })));

    let (b_recv, b_to) = ex.block_on_local(async {
        let (_tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
        let r1 = rx.recv();
        let r2 = rx.recv_timeout(Duration::from_millis(5));
        (r1, r2)
    });
    assert!(matches!(b_recv, Err(RecvError::Reentrant { .. })));
    assert!(matches!(b_to, Err(RecvError::Reentrant { .. })));

    // 2. R10: recv succeeds on blocking pool thread, waking on cross-thread push.
    let (tx_blk, rx_blk) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let waiter = ex.blocking("q_blk_recv", move || rx_blk.recv());
    std::thread::sleep(Duration::from_millis(10));
    tx_blk.push(42, 99).unwrap();
    assert_eq!(waiter.wait().unwrap().unwrap(), Item::Value(42, 99));

    // 3. R10: recv succeeds inside Exec::enter.
    let (tx_ent, rx_ent) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    tx_ent.push(7, 8).unwrap();
    let got_ent = ex.enter(|| rx_ent.recv());
    assert_eq!(got_ent.unwrap(), Item::Value(7, 8));

    // 4. next().await wakes promptly on push and yields None when all producers drop.
    let (tx_async, rx_async) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let consumer = ex.async_spawn("q_next", async move {
        let first = rx_async.next().await;
        let done = rx_async.next().await;
        (first, done)
    });
    std::thread::sleep(Duration::from_millis(10));
    let push_t = Instant::now();
    tx_async.push(1, 11).unwrap();
    drop(tx_async);
    let (first, done) = consumer.wait().expect("consumer wait");
    assert!(
        push_t.elapsed() < Duration::from_millis(100),
        "next().await wakeup took too long"
    );
    assert_eq!(first, Some(Item::Value(1, 11)));
    assert_eq!(done, None);

    // 5. into_stream() yields values, Resync, and terminates with None.
    let (tx_s, rx_s) = Coalescing::<u32, u32>::new(NonZeroUsize::new(2).unwrap());
    let stream_job = ex.async_spawn("q_stream", async move {
        let mut stream = pin!(rx_s.into_stream());
        let mut out = Vec::new();
        while let Some(item) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            out.push(item);
        }
        out
    });
    std::thread::sleep(Duration::from_millis(10));
    tx_s.push(1, 10).unwrap();
    tx_s.push(2, 20).unwrap();
    tx_s.push(3, 30).unwrap();
    drop(tx_s);
    let streamed = stream_job.wait().expect("stream job");
    assert!(
        streamed.contains(&Item::Value(3, 30)),
        "expected final value in stream: {streamed:?}"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
