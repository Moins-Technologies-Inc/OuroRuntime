//! Unit and property tests for `queue::Coalescing` and `queue::Producer` (CORE-010 acceptance 21, R11).

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::time::Duration;

use ouro_runtime::RecvError;
use ouro_runtime::queue::{Coalescing, Gone, Item};
use proptest::prelude::*;

#[test]
fn ten_thousand_pushes_over_hundred_keys_stay_bounded_and_keep_order() {
    let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(100).unwrap());

    for round in 0_u32..100 {
        for key in 0_u32..100 {
            tx.push(key, round * 1000 + key).expect("push");
        }
    }

    let mut received = Vec::new();
    while let Some(item) = rx.try_recv() {
        received.push(item);
    }

    assert_eq!(received.len(), 100);
    for (idx, item) in received.into_iter().enumerate() {
        let key = u32::try_from(idx).unwrap();
        assert_eq!(item, Item::Value(key, 99 * 1000 + key));
    }
}

#[test]
fn inplace_update_preserves_fifo_position() {
    let (tx, rx) = Coalescing::<&str, u32>::new(NonZeroUsize::new(3).unwrap());
    tx.push("a", 1).unwrap();
    tx.push("b", 2).unwrap();
    tx.push("a", 10).unwrap();
    tx.push("c", 3).unwrap();

    assert_eq!(rx.try_recv(), Some(Item::Value("a", 10)));
    assert_eq!(rx.try_recv(), Some(Item::Value("b", 2)));
    assert_eq!(rx.try_recv(), Some(Item::Value("c", 3)));
    assert_eq!(rx.try_recv(), None);
}

#[test]
fn single_and_multiple_overflows_accumulate_one_resync_before_last_item() {
    let (tx, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(3).unwrap());

    // Single overflow: fill 1, 2, 3 then push 4 -> clears 3 entries, enqueues 4.
    tx.push(1, 10).unwrap();
    tx.push(2, 20).unwrap();
    tx.push(3, 30).unwrap();
    tx.push(4, 40).unwrap();

    assert_eq!(rx.try_recv(), Some(Item::Resync { dropped: 3 }));
    assert_eq!(rx.try_recv(), Some(Item::Value(4, 40)));
    assert_eq!(rx.try_recv(), None);

    // Three consecutive overflows before one receive:
    // Overflow 1: [10, 11, 12] + 13 -> dropped = 3, queue = [13]
    // Overflow 2: [13, 14, 15] + 16 -> dropped = 6, queue = [16]
    // Overflow 3: [16, 17, 18] + 19 -> dropped = 9, queue = [19]
    for k in 10_u32..=19 {
        tx.push(k, k * 10).unwrap();
    }
    assert_eq!(rx.try_recv(), Some(Item::Resync { dropped: 9 }));
    assert_eq!(rx.try_recv(), Some(Item::Value(19, 190)));
    assert_eq!(rx.try_recv(), None);
}

#[test]
fn gone_on_receiver_drop_and_closed_after_all_producers_drop() {
    let (tx1, rx) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let tx2 = tx1.clone();
    tx1.push(1, 100).unwrap();
    drop(rx);

    assert_eq!(tx2.push(2, 200), Err(Gone((2, 200))));
    drop(tx1);
    drop(tx2);

    // All producers dropped -> drains queued item then Closed.
    let (p1, rx2) = Coalescing::<u32, u32>::new(NonZeroUsize::new(4).unwrap());
    let p2 = p1.clone();
    p1.push(7, 70).unwrap();
    drop(p1);
    // p2 is still alive -> recv_timeout times out after draining 7.
    assert_eq!(rx2.recv().unwrap(), Item::Value(7, 70));
    assert!(matches!(
        rx2.recv_timeout(Duration::from_millis(10)),
        Err(RecvError::Timeout)
    ));
    drop(p2);
    assert!(matches!(rx2.recv(), Err(RecvError::Closed)));
    assert!(matches!(
        rx2.recv_timeout(Duration::from_millis(10)),
        Err(RecvError::Closed)
    ));
}

#[derive(Debug, Clone)]
enum Op {
    Push(u8, u32),
    Recv,
}

struct ReferenceModel {
    capacity: usize,
    order: VecDeque<u8>,
    values: HashMap<u8, u32>,
    dropped: u64,
}

impl ReferenceModel {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::new(),
            values: HashMap::new(),
            dropped: 0,
        }
    }

    fn push(&mut self, key: u8, val: u32) {
        if let Some(slot) = self.values.get_mut(&key) {
            *slot = val;
            return;
        }
        if self.values.len() >= self.capacity {
            self.dropped += self.values.len() as u64;
            self.order.clear();
            self.values.clear();
        }
        self.order.push_back(key);
        self.values.insert(key, val);
    }

    fn try_recv(&mut self) -> Option<Item<u8, u32>> {
        if self.dropped > 0 {
            let d = std::mem::replace(&mut self.dropped, 0);
            return Some(Item::Resync { dropped: d });
        }
        let k = self.order.pop_front()?;
        let v = self.values.remove(&k)?;
        Some(Item::Value(k, v))
    }
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0_u8..12, any::<u32>()).prop_map(|(k, v)| Op::Push(k, v)),
        2 => Just(Op::Recv),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        .. ProptestConfig::default()
    })]
    #[test]
    fn coalescing_matches_reference_model(
        cap in 1_usize..=8,
        ops in prop::collection::vec(op_strategy(), 0..200),
    ) {
        let (tx, rx) = Coalescing::<u8, u32>::new(NonZeroUsize::new(cap).unwrap());
        let mut model = ReferenceModel::new(cap);

        for op in ops {
            match op {
                Op::Push(k, v) => {
                    tx.push(k, v).unwrap();
                    model.push(k, v);
                }
                Op::Recv => {
                    prop_assert_eq!(rx.try_recv(), model.try_recv());
                }
            }
        }

        // Drain everything at the end and compare.
        loop {
            let actual = rx.try_recv();
            let expected = model.try_recv();
            prop_assert_eq!(&actual, &expected);
            if actual.is_none() {
                break;
            }
        }
    }
}
