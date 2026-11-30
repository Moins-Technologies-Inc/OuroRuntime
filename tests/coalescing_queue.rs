//! Standalone tests and proptest model for `ouro_runtime::queue::Coalescing` (CORE-010 Slice 1b, R11).

use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;
use std::time::{Duration, Instant};

use futures_core::Stream;
use ouro_runtime::RecvError;
use ouro_runtime::queue::{Coalescing, Gone, Item, Producer};
use proptest::prelude::*;

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

struct ThreadWaker(std::thread::Thread);
impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn block_on_simple<F: core::future::Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(v) => return v,
            Poll::Pending => std::thread::park(),
        }
    }
}

#[test]
fn standalone_without_init_coalescing_overflow_and_resync() {
    // 10_000 pushes over 100 keys keep at most 100 entries; position preserved, latest value kept.
    let (tx, rx) = Coalescing::<u32, u32>::new(nz(100));
    for round in 0..100u32 {
        for k in 0..100u32 {
            tx.push(k, round * 1000 + k).expect("push");
        }
    }
    for k in 0..100u32 {
        assert_eq!(rx.try_recv(), Some(Item::Value(k, 99 * 1000 + k)));
    }
    assert_eq!(rx.try_recv(), None);

    // Overflow yields Resync { dropped } before the overflowing item.
    let (tx, rx) = Coalescing::<u32, u32>::new(nz(3));
    tx.push(1, 10).unwrap();
    tx.push(2, 20).unwrap();
    tx.push(3, 30).unwrap();
    tx.push(4, 40).unwrap();
    assert_eq!(rx.try_recv(), Some(Item::Resync { dropped: 3 }));
    assert_eq!(rx.try_recv(), Some(Item::Value(4, 40)));
    assert_eq!(rx.try_recv(), None);

    // Three overflows before one receive yield ONE Resync with summed dropped count.
    let (tx, rx) = Coalescing::<u32, u32>::new(nz(2));
    tx.push(1, 1).unwrap();
    tx.push(2, 2).unwrap();
    tx.push(3, 3).unwrap();
    tx.push(4, 4).unwrap();
    tx.push(5, 5).unwrap();
    tx.push(6, 6).unwrap();
    tx.push(7, 7).unwrap();
    assert_eq!(rx.try_recv(), Some(Item::Resync { dropped: 6 }));
    assert_eq!(rx.try_recv(), Some(Item::Value(7, 7)));
    assert_eq!(rx.try_recv(), None);

    // Cloned producer after Coalescing dropped returns Gone((k, v)).
    let (tx1, rx) = Coalescing::<u32, u32>::new(nz(2));
    let tx2 = tx1.clone();
    drop(rx);
    assert_eq!(tx2.push(9, 99), Err(Gone((9, 99))));
}

#[test]
fn standalone_blocking_recv_timeout_next_and_into_stream() {
    // Duration::ZERO and Duration::MAX (B-F5) without panicking.
    let (tx, rx) = Coalescing::<u32, u32>::new(nz(4));
    assert!(matches!(
        rx.recv_timeout(Duration::ZERO),
        Err(RecvError::Timeout)
    ));

    let tx_bg = tx.clone();
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(15));
        tx_bg.push(1, 100).unwrap();
    });
    assert_eq!(rx.recv_timeout(Duration::MAX).unwrap(), Item::Value(1, 100));
    h.join().unwrap();

    // next().await wakes on push and returns None when all producers drop.
    let tx_bg = tx.clone();
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(15));
        tx_bg.push(2, 200).unwrap();
    });
    let t0 = Instant::now();
    assert_eq!(block_on_simple(rx.next()), Some(Item::Value(2, 200)));
    assert!(t0.elapsed() < Duration::from_secs(2));
    h.join().unwrap();

    // Last producer drop wakes parked recv().
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(15));
        drop(tx);
    });
    assert!(matches!(rx.recv(), Err(RecvError::Closed)));
    assert_eq!(block_on_simple(rx.next()), None);
    h.join().unwrap();

    // into_stream() yields items and terminates on producer drop.
    let (tx, rx) = Coalescing::<u32, u32>::new(nz(4));
    let mut stream = pin!(rx.into_stream());
    let h = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(10));
        tx.push(7, 70).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        drop(tx);
    });
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut got = Vec::new();
    loop {
        match stream.as_mut().poll_next(&mut cx) {
            Poll::Ready(Some(item)) => got.push(item),
            Poll::Ready(None) => break,
            Poll::Pending => std::thread::park(),
        }
    }
    h.join().unwrap();
    assert_eq!(got, vec![Item::Value(7, 70)]);
}

#[test]
fn user_drop_and_clone_reenter_without_deadlock() {
    struct ReentrantVal {
        reenter: Option<Producer<u32, ReentrantVal>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for ReentrantVal {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::AcqRel);
            if let Some(p) = self.reenter.take() {
                let _res = p.push(
                    99,
                    ReentrantVal {
                        reenter: None,
                        drops: Arc::clone(&self.drops),
                    },
                );
            }
        }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = Coalescing::<u32, ReentrantVal>::new(nz(2));
    assert!(
        tx.push(
            1,
            ReentrantVal {
                reenter: Some(tx.clone()),
                drops: Arc::clone(&drops),
            },
        )
        .is_ok()
    );
    assert!(
        tx.push(
            1,
            ReentrantVal {
                reenter: Some(tx.clone()),
                drops: Arc::clone(&drops),
            },
        )
        .is_ok()
    );
    assert!(
        tx.push(
            2,
            ReentrantVal {
                reenter: None,
                drops: Arc::clone(&drops),
            },
        )
        .is_ok()
    );
    drop(rx);
    assert!(drops.load(Ordering::Acquire) >= 3);

    let reentered = Arc::new(Mutex::new(None::<Producer<ReentrantKey, u32>>));
    struct ReentrantKey {
        id: u32,
        hook: Arc<Mutex<Option<Producer<ReentrantKey, u32>>>>,
    }
    impl PartialEq for ReentrantKey {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }
    impl Eq for ReentrantKey {}
    impl core::hash::Hash for ReentrantKey {
        fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
            self.id.hash(state);
        }
    }
    impl Clone for ReentrantKey {
        fn clone(&self) -> Self {
            let maybe_p = self.hook.lock().unwrap().take();
            if let Some(p) = maybe_p {
                let _res = p.push(
                    ReentrantKey {
                        id: 42,
                        hook: Arc::clone(&self.hook),
                    },
                    42,
                );
            }
            Self {
                id: self.id,
                hook: Arc::clone(&self.hook),
            }
        }
    }

    let (ktx, krx) = Coalescing::<ReentrantKey, u32>::new(nz(4));
    *reentered.lock().unwrap() = Some(ktx.clone());
    assert!(
        ktx.push(
            ReentrantKey {
                id: 1,
                hook: Arc::clone(&reentered),
            },
            1,
        )
        .is_ok()
    );
    let mut ids = Vec::new();
    while let Some(Item::Value(k, v)) = krx.try_recv() {
        ids.push((k.id, v));
    }
    assert_eq!(ids, vec![(42, 42), (1, 1)]);
}

#[derive(Debug, Clone)]
enum Op {
    Push(u8, u16),
    TryRecv,
}

struct Model {
    cap: usize,
    order: VecDeque<u8>,
    map: HashMap<u8, u16>,
    dropped: u64,
}

impl Model {
    fn new(cap: usize) -> Self {
        Self {
            cap,
            order: VecDeque::new(),
            map: HashMap::new(),
            dropped: 0,
        }
    }

    fn push(&mut self, k: u8, v: u16) {
        if let Some(slot) = self.map.get_mut(&k) {
            *slot = v;
            return;
        }
        if self.map.len() >= self.cap {
            self.dropped = self.dropped.saturating_add(self.map.len() as u64);
            self.map.clear();
            self.order.clear();
        }
        self.map.insert(k, v);
        self.order.push_back(k);
    }

    fn try_recv(&mut self) -> Option<Item<u8, u16>> {
        if self.dropped > 0 {
            let d = core::mem::replace(&mut self.dropped, 0);
            return Some(Item::Resync { dropped: d });
        }
        let k = self.order.pop_front()?;
        let v = self.map.remove(&k)?;
        Some(Item::Value(k, v))
    }
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => (0u8..12, any::<u16>()).prop_map(|(k, v)| Op::Push(k, v)),
        1 => Just(Op::TryRecv),
    ]
}

proptest! {
    #[test]
    fn coalescing_matches_reference_model(cap in 1usize..=8, ops in prop::collection::vec(op_strategy(), 1..200)) {
        let (tx, rx) = Coalescing::<u8, u16>::new(nz(cap));
        let mut model = Model::new(cap);

        for op in ops {
            match op {
                Op::Push(k, v) => {
                    tx.push(k, v).unwrap();
                    model.push(k, v);
                }
                Op::TryRecv => {
                    prop_assert_eq!(rx.try_recv(), model.try_recv());
                }
            }
        }
        while let Some(expected) = model.try_recv() {
            prop_assert_eq!(rx.try_recv(), Some(expected));
        }
        prop_assert_eq!(rx.try_recv(), None);
    }
}

#[test]
fn m2_into_stream_accepts_non_static_borrowed_keys_and_values() {
    let key_owned = String::from("borrowed-key");
    let val_owned = String::from("borrowed-val");
    let (tx, rx) = Coalescing::<&str, &str>::new(nz(2));
    tx.push(key_owned.as_str(), val_owned.as_str())
        .expect("push borrowed");
    drop(tx);

    let mut stream = pin!(rx.into_stream());
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    assert_eq!(
        stream.as_mut().poll_next(&mut cx),
        Poll::Ready(Some(Item::Value("borrowed-key", "borrowed-val")))
    );
    assert_eq!(stream.as_mut().poll_next(&mut cx), Poll::Ready(None));
}

#[test]
fn m3_waker_wake_and_drop_reenter_coalescing_without_deadlock() {
    struct ReenterWaker {
        tx: Producer<u32, u32>,
        woke: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
    }
    impl Wake for ReenterWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            if self.woke.fetch_add(1, Ordering::AcqRel) == 0 {
                let _res = self.tx.push(2, 200);
            }
        }
    }
    impl Drop for ReenterWaker {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::AcqRel);
            let _res = self.tx.push(3, 300);
        }
    }

    let t0 = Instant::now();
    let (tx, rx) = Coalescing::<u32, u32>::new(nz(8));
    let woke = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));

    let mut stream = pin!(rx.into_stream());
    {
        let waker = Waker::from(Arc::new(ReenterWaker {
            tx: tx.clone(),
            woke: Arc::clone(&woke),
            dropped: Arc::clone(&dropped),
        }));
        let mut cx = Context::from_waker(&waker);
        assert_eq!(stream.as_mut().poll_next(&mut cx), Poll::Pending);

        // Push triggers Notify::notify_waiters() -> calls ReenterWaker::wake_by_ref -> tx.push(2, 200).
        tx.push(1, 100).expect("push 1");
        // Drop waker -> calls ReenterWaker::drop -> tx.push(3, 300).
    }

    let noop_waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = Context::from_waker(&noop_waker);
    assert_eq!(
        stream.as_mut().poll_next(&mut cx),
        Poll::Ready(Some(Item::Value(1, 100)))
    );
    assert_eq!(
        stream.as_mut().poll_next(&mut cx),
        Poll::Ready(Some(Item::Value(2, 200)))
    );
    assert_eq!(
        stream.as_mut().poll_next(&mut cx),
        Poll::Ready(Some(Item::Value(3, 300)))
    );
    assert!(woke.load(Ordering::Acquire) >= 1);
    assert!(dropped.load(Ordering::Acquire) >= 1);
    assert!(t0.elapsed() <= Duration::from_secs(5));
}
