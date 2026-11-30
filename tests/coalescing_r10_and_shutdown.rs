//! R10 reentrancy matrix and post-shutdown survival tests for `queue::Coalescing` (CORE-010 Slice 1b).

use core::num::NonZeroUsize;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use ouro_runtime::queue::{Coalescing, Item};
use ouro_runtime::{AppInfo, AppKind, RecvError, error, exec, init};

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

#[test]
fn coalescing_r10_matrix_and_post_shutdown() {
    let rt = init(AppInfo {
        name: "coalescing-r10-test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    let (tx, rx) = Coalescing::<u32, u32>::new(nz(8));
    let rx = Arc::new(rx);

    // Pre-populate an item to test fast-path R10 refusal on async workers.
    tx.push(1, 10).unwrap();

    // 1. async_spawn must return RecvError::Reentrant even when an item is ready.
    let rx_c = Arc::clone(&rx);
    let err = ex
        .async_spawn("r10-async-recv", async move { rx_c.recv() })
        .wait()
        .expect("job ok")
        .expect_err("must refuse on async worker");
    assert!(matches!(err, RecvError::Reentrant { .. }));
    error::report(&err);

    let rx_c = Arc::clone(&rx);
    let err_to = ex
        .async_spawn("r10-async-recv-timeout", async move {
            rx_c.recv_timeout(Duration::from_millis(5))
        })
        .wait()
        .expect("job ok")
        .expect_err("must refuse recv_timeout on async worker");
    assert!(matches!(err_to, RecvError::Reentrant { .. }));

    // 2. block_on_local must also return RecvError::Reentrant.
    let rx_c = Arc::clone(&rx);
    let err_bol = ex
        .block_on_local(async move { rx_c.recv() })
        .expect_err("must refuse in block_on_local");
    assert!(matches!(err_bol, RecvError::Reentrant { .. }));

    // 3. Exec::blocking must SUCCEED.
    let rx_c = Arc::clone(&rx);
    let item = ex
        .blocking("r10-blocking-recv", move || rx_c.recv())
        .wait()
        .expect("job ok")
        .expect("blocking recv ok");
    assert_eq!(item, Item::Value(1, 10));

    // 4. Exec::serial handler must SUCCEED.
    tx.push(2, 20).unwrap();
    let rx_c = Arc::clone(&rx);
    let (done_tx, done_rx) = mpsc::channel();
    let serial = ex.serial("r10-serial", nz(2), (), move |(), batch| {
        let _ = batch.drain().count();
        done_tx.send(rx_c.recv()).unwrap();
    });
    serial.try_send(()).unwrap();
    assert_eq!(
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        Item::Value(2, 20)
    );
    drop(serial);

    // 5. Exec::enter must SUCCEED.
    tx.push(3, 30).unwrap();
    assert_eq!(ex.enter(|| rx.recv()).unwrap(), Item::Value(3, 30));

    // 6. next().await works inside async_spawn.
    let rx_c = Arc::clone(&rx);
    let job = ex.async_spawn("next-await", async move { rx_c.next().await });
    tx.push(4, 40).unwrap();
    assert_eq!(job.wait().unwrap(), Some(Item::Value(4, 40)));

    // 7. Coalescing continues to work AFTER Runtime::shutdown().
    let report = rt.shutdown();
    assert!(!report.timed_out);

    tx.push(5, 50).unwrap();
    assert_eq!(rx.recv().unwrap(), Item::Value(5, 50));
    drop(tx);
    assert!(matches!(rx.recv(), Err(RecvError::Closed)));
}
