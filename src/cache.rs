//! Caching of decompressed segment blocks.
//!
//! The application creates one [`CacheBudget`] (a byte limit) and passes it
//! in [`Options::block_cache`](crate::Options::block_cache) to every store
//! that should cache. Each open store keeps its own least-recently-used set
//! of decompressed blocks (timestamps and column blocks; dictionaries and
//! postings are kept by the segment once decoded). Entries are charged to
//! the shared budget, so the total stays under the limit across stores.
//!
//! Entries belong to their store: a dropped store frees them and returns
//! their bytes, an idle store keeps what it has but never grows, and no
//! cached block holds data of two stores.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// A byte limit shared by the block caches of several stores.
#[derive(Debug)]
pub struct CacheBudget {
    limit: usize,
    used: AtomicUsize,
}

impl CacheBudget {
    /// A budget of `limit_bytes` decompressed bytes.
    pub fn new(limit_bytes: usize) -> Arc<CacheBudget> {
        Arc::new(CacheBudget {
            limit: limit_bytes,
            used: AtomicUsize::new(0),
        })
    }

    /// The limit, in bytes.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Bytes currently cached by all stores using this budget.
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// Takes `n` bytes if they fit under the limit.
    fn reserve(&self, n: usize) -> bool {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |u| {
                u.checked_add(n).filter(|t| *t <= self.limit)
            })
            .is_ok()
    }

    fn release(&self, n: usize) {
        self.used.fetch_sub(n, Ordering::AcqRel);
    }
}

/// (segment id within its store, block offset within the segment file).
type Key = (u64, u64);

#[derive(Default)]
struct Lru {
    entries: HashMap<Key, (Arc<Vec<u8>>, u64)>,
    /// Entries by last use, oldest first.
    order: BTreeMap<u64, Key>,
    tick: u64,
    bytes: usize,
}

/// One store's cache of decompressed blocks, charged to a [`CacheBudget`].
pub(crate) struct BlockCache {
    budget: Arc<CacheBudget>,
    lru: Mutex<Lru>,
}

impl BlockCache {
    pub(crate) fn new(budget: Arc<CacheBudget>) -> Arc<BlockCache> {
        Arc::new(BlockCache {
            budget,
            lru: Mutex::new(Lru::default()),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Lru> {
        self.lru.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn get(&self, key: Key) -> Option<Arc<Vec<u8>>> {
        let mut lru = self.lock();
        lru.tick += 1;
        let tick = lru.tick;
        let (data, old) = {
            let e = lru.entries.get_mut(&key)?;
            let old = std::mem::replace(&mut e.1, tick);
            (Arc::clone(&e.0), old)
        };
        lru.order.remove(&old);
        lru.order.insert(tick, key);
        Some(data)
    }

    /// Caches `data`, evicting this store's oldest entries if the budget is
    /// short. Blocks larger than the whole budget, or that do not fit once
    /// this store's own entries are gone, are not cached.
    pub(crate) fn insert(&self, key: Key, data: &Arc<Vec<u8>>) {
        let n = data.len();
        if n > self.budget.limit {
            return;
        }
        let mut lru = self.lock();
        if lru.entries.contains_key(&key) {
            return;
        }
        while !self.budget.reserve(n) {
            let Some((_, old)) = lru.order.pop_first() else {
                return;
            };
            if let Some((d, _)) = lru.entries.remove(&old) {
                lru.bytes -= d.len();
                self.budget.release(d.len());
            }
        }
        lru.tick += 1;
        let tick = lru.tick;
        lru.entries.insert(key, (Arc::clone(data), tick));
        lru.order.insert(tick, key);
        lru.bytes += n;
    }

    /// Drops the entries of segment `id` (deleted by compaction or
    /// retention).
    pub(crate) fn forget_segment(&self, id: u64) {
        let mut lru = self.lock();
        let gone: Vec<(Key, u64, usize)> = lru
            .entries
            .iter()
            .filter(|(k, _)| k.0 == id)
            .map(|(k, (d, t))| (*k, *t, d.len()))
            .collect();
        for (k, t, n) in gone {
            lru.entries.remove(&k);
            lru.order.remove(&t);
            lru.bytes -= n;
            self.budget.release(n);
        }
    }
}

impl Drop for BlockCache {
    fn drop(&mut self) {
        let lru = self.lru.get_mut().unwrap_or_else(PoisonError::into_inner);
        self.budget.release(lru.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(n: usize) -> Arc<Vec<u8>> {
        Arc::new(vec![0u8; n])
    }

    #[test]
    fn lru_evicts_oldest_within_budget() {
        let budget = CacheBudget::new(300);
        let c = BlockCache::new(Arc::clone(&budget));
        c.insert((1, 0), &block(100));
        c.insert((1, 1), &block(100));
        c.insert((1, 2), &block(100));
        assert_eq!(budget.used(), 300);
        // Touch the oldest, then insert: the second-oldest goes.
        assert!(c.get((1, 0)).is_some());
        c.insert((1, 3), &block(100));
        assert!(c.get((1, 1)).is_none());
        assert!(c.get((1, 0)).is_some() && c.get((1, 3)).is_some());
        assert_eq!(budget.used(), 300);
        // Too large for the budget: not cached, nothing evicted.
        c.insert((1, 4), &block(301));
        assert_eq!(budget.used(), 300);
        c.forget_segment(1);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn stores_share_the_budget_and_free_on_drop() {
        let budget = CacheBudget::new(250);
        let a = BlockCache::new(Arc::clone(&budget));
        let b = BlockCache::new(Arc::clone(&budget));
        a.insert((1, 0), &block(100));
        a.insert((1, 1), &block(100));
        // `b` cannot evict `a`'s entries: its block is not cached.
        b.insert((1, 0), &block(100));
        assert!(b.get((1, 0)).is_none());
        assert_eq!(budget.used(), 200);
        drop(a);
        assert_eq!(budget.used(), 0);
        b.insert((1, 0), &block(100));
        assert_eq!(budget.used(), 100);
    }

    #[test]
    fn stores_with_a_cache_answer_the_same_and_give_bytes_back() {
        use crate::query::{FieldOp, Filter, Query};
        use crate::{Options, ReadOnlyStore, Record, Store, Value};

        let dir = crate::test_util::TempDir::new("cache-store");
        let budget = CacheBudget::new(1 << 20);
        let opts = Options {
            chunk_rows: 16,
            compaction_fanout: 2,
            block_cache: Some(Arc::clone(&budget)),
            ..Options::default()
        };
        let rec = |i: i64| {
            Record::new(i)
                .with("host", Value::Str(format!("h{}", i % 5)))
                .with("msg", Value::Str(format!("message {i}")))
        };
        let queries = [
            Query::default(),
            Query {
                filter: Filter::field("host", FieldOp::Eq(Value::Str("H3".into()))),
                limit: Some(7),
                ..Query::default()
            },
            Query {
                time: crate::TimeRange {
                    start: Some(100),
                    end: Some(101),
                },
                ..Query::default()
            },
        ];
        let run = |search: &dyn Fn(&Query) -> Vec<Record>| -> Vec<Vec<Record>> {
            // Twice: the second pass reads from the cache.
            let first: Vec<_> = queries.iter().map(search).collect();
            let second: Vec<_> = queries.iter().map(search).collect();
            assert_eq!(first, second);
            first
        };
        let all = |s: &Store, q: &Query| -> Vec<Record> {
            s.search(q).unwrap().map(Result::unwrap).collect()
        };
        {
            let mut s = Store::open(dir.path(), opts.clone()).unwrap();
            for b in 0..4 {
                s.append((b * 100..(b + 1) * 100).map(rec).collect())
                    .unwrap();
                s.flush().unwrap();
            }
            let before = run(&|q| all(&s, q));
            assert!(budget.used() > 0);
            // Compaction replaces the segments: their entries are dropped.
            s.maintain(crate::now_ns()).unwrap();
            assert!(s.stats().segments < 4);
            assert_eq!(budget.used(), 0);
            assert_eq!(run(&|q| all(&s, q)), before);
            assert!(budget.used() > 0);
        }
        assert_eq!(budget.used(), 0, "a dropped store gives its bytes back");
        let r = ReadOnlyStore::open(dir.path(), &opts).unwrap();
        let uncached = ReadOnlyStore::open(
            dir.path(),
            &Options {
                block_cache: None,
                ..opts.clone()
            },
        )
        .unwrap();
        let get = |s: &ReadOnlyStore, q: &Query| -> Vec<Record> {
            s.search(q).unwrap().map(Result::unwrap).collect()
        };
        assert_eq!(run(&|q| get(&r, q)), run(&|q| get(&uncached, q)));
        assert!(budget.used() > 0 && budget.used() <= budget.limit());
        drop(r);
        assert_eq!(budget.used(), 0);
    }
}
