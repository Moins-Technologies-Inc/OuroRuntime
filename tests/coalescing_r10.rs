//! Integration tests for `queue::Coalescing` with `Exec`: R10 reentrancy on
//! `recv`/`recv_timeout` (including non-empty fast path, killing R17 and making M21/M16 fail fast),
//! async `next().await` wakeup, and deterministic `into_stream()` overflow + `!Sync` key (A-F6, A-F8, B-F10, B-F11).

use std::cell::Cell;
use std::future::poll_fn;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use futures_core::Stream;
use ouro_runtime::queue::{Coalescing, Item};
use ouro_runtime::{AppInfo, AppKind, RecvError, exec, init};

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

/// Key type that is `Send + 'static` but intentionally `!Sync` (proves A-F6 / B-F11).
#[derive(Debug, Clone)]
struct NotSyncKey {
    id: u32,
    _not_sync: PhantomData<Cell<()>>,
}

impl NotSyncKey {
    fn new(id: u32) -> Self {
        Self {
            id,
            _not_sync: PhantomData,
        }
    }
}

impl PartialEq for NotSyncKey {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for NotSyncKey {}

impl Hash for NotSyncKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

#[test]
fn coalescing_r10_reentrancy_async_wakeup_and_stream() {
    let rt = init(AppInfo {
        name: "coalescing_r10_test",
        version: "0.1.0",
        kind: AppKind::Test,
    })
    .expect("init");
    let ex = exec().expect("exec");

    // 1. R10: recv and recv_timeout refused on async_spawn and block_on_local even when
    //    items are already queued (kills R17 fast-path blind spot and makes M21/M16 fail fast!).
    let (re_recv, re_to) = ex
        .async_spawn("q_r10_async", async {
            let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
            tx.push(1, 42).unwrap();
            let r1 = rx.recv();
            let r2 = rx.recv_timeout(Duration::from_millis(5));
            drop(tx);
            (r1, r2)
        })
        .wait()
        .expect("outer wait");
    assert!(matches!(re_recv, Err(RecvError::Reentrant { .. })));
    assert!(matches!(re_to, Err(RecvError::Reentrant { .. })));

    let (b_recv, b_to) = ex.block_on_local(async {
        let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
        tx.push(2, 84).unwrap();
        let r1 = rx.recv();
        let r2 = rx.recv_timeout(Duration::from_millis(5));
        drop(tx);
        (r1, r2)
    });
    assert!(matches!(b_recv, Err(RecvError::Reentrant { .. })));
    assert!(matches!(b_to, Err(RecvError::Reentrant { .. })));

    // 2. R10: recv succeeds on blocking pool thread, waking on cross-thread push (Gate-synchronized).
    let (tx_blk, rx_blk) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let blk_ready = Gate::new();
    let br = Arc::clone(&blk_ready);
    let waiter = ex.blocking("q_blk_recv", move || {
        br.open();
        rx_blk.recv()
    });
    assert!(blk_ready.wait(Duration::from_secs(2)));
    tx_blk.push(42, 99).unwrap();
    assert_eq!(waiter.wait().unwrap().unwrap(), Item::Value(42, 99));

    // 3. R10: recv succeeds inside Exec::enter.
    let (tx_ent, rx_ent) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    tx_ent.push(7, 8).unwrap();
    let got_ent = ex.enter(|| rx_ent.recv());
    assert_eq!(got_ent.unwrap(), Item::Value(7, 8));

    // 4. next().await wakes promptly on push and yields None when all producers drop (Gate-synchronized).
    let (tx_async, rx_async) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let async_ready = Gate::new();
    let ar = Arc::clone(&async_ready);
    let consumer = ex.async_spawn("q_next", async move {
        ar.open();
        let first = rx_async.next().await;
        let done = rx_async.next().await;
        (first, done)
    });
    assert!(async_ready.wait(Duration::from_secs(2)));
    let push_t = Instant::now();
    tx_async.push(1, 11).unwrap();
    drop(tx_async);
    let (first, done) = consumer.wait().expect("consumer wait");
    assert!(
        push_t.elapsed() < Duration::from_millis(500),
        "next().await wakeup took too long: {:?}",
        push_t.elapsed()
    );
    assert_eq!(first, Some(Item::Value(1, 11)));
    assert_eq!(done, None);

    // 5. Deterministic into_stream() overflow + Resync + None termination with !Sync key (A-F6, B-F10, B-F11).
    let (tx_s, rx_s) = Coalescing::<NotSyncKey, u32>::new(NonZeroUsize::new(2).unwrap());
    tx_s.push(NotSyncKey::new(1), 10).unwrap();
    tx_s.push(NotSyncKey::new(2), 20).unwrap();
    tx_s.push(NotSyncKey::new(3), 30).unwrap();
    drop(tx_s);

    let stream_job = ex.async_spawn("q_stream", async move {
        let mut stream = pin!(rx_s.into_stream());
        let mut out = Vec::new();
        while let Some(item) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            out.push(item);
        }
        out
    });
    let streamed = stream_job.wait().expect("stream job");
    assert_eq!(
        streamed,
        vec![
            Item::Resync { dropped: 2 },
            Item::Value(NotSyncKey::new(3), 30),
        ],
        "expected deterministic Resync followed by overflowing item: {streamed:?}"
    );

    let report = rt.shutdown();
    assert!(!report.timed_out);
}
