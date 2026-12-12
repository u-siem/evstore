//! [`ReadOnlyStore`]: a shared, read-only open of a store directory.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::directory::Manifest;
use crate::error::{Result, StoreError};
use crate::model::Record;
use crate::query::{self, Query, RecordIter};
use crate::registry::FieldRegistry;
use crate::segment::Segment;
use crate::store::{Options, Stats, open_segments, stats_of};

/// A store directory opened for reading only.
///
/// Many `ReadOnlyStore`s, in one process or several, can hold the same
/// directory at once: each takes a **shared** lock on `<dir>/LOCK`. While
/// any of them is open, [`Store::open`](crate::Store::open) on the
/// directory fails with [`StoreError::Locked`], and while a `Store` holds it,
/// `ReadOnlyStore::open` fails the same way. So the files a reader maps are
/// never compacted, dropped or deleted under it.
///
/// Opening writes nothing: no directory, lock file or WAL is created, no
/// torn tail is truncated and no orphan file is removed. Records still in
/// the WAL (appended but never flushed) are read into memory and searched
/// like the store's in-memory buffer; a torn WAL tail is ignored.
///
/// The view is a snapshot of the directory at open. It holds the lock file,
/// one mapping per segment and the WAL's records, and starts no threads.
pub struct ReadOnlyStore {
    dir: PathBuf,
    _lock: File,
    manifest: Manifest,
    segments: Vec<Arc<Segment>>,
    buffer: Vec<Arc<Record>>,
    wal_bytes: u64,
}

impl std::fmt::Debug for ReadOnlyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadOnlyStore")
            .field("dir", &self.dir)
            .field("segments", &self.segments.len())
            .field("buffered", &self.buffer.len())
            .finish_non_exhaustive()
    }
}

impl ReadOnlyStore {
    /// Opens the store in `dir` for reading. Only `opts.max_fields` (it
    /// bounds the field registry read from the manifest) and
    /// `opts.block_cache` are used.
    ///
    /// # Errors
    ///
    /// [`StoreError::Io`] with [`io::ErrorKind::NotFound`] when `dir`, its
    /// lock file or its manifest is missing (an unfinished or never-created
    /// store); [`StoreError::Locked`] while a [`Store`](crate::Store) holds
    /// the directory; [`StoreError::Corrupt`] when no manifest validates or a
    /// live segment or the WAL header fails validation; [`StoreError::Io`]
    /// for other file system errors.
    pub fn open(dir: impl AsRef<Path>, opts: &Options) -> Result<ReadOnlyStore> {
        let dir = dir.as_ref();
        let dir = fs::canonicalize(dir).map_err(|e| StoreError::io(dir, e))?;
        let lock_path = dir.join("LOCK");
        let lock = File::open(&lock_path).map_err(|e| StoreError::io(&lock_path, e))?;
        match lock.try_lock_shared() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(StoreError::Locked(dir)),
            Err(fs::TryLockError::Error(e)) => return Err(StoreError::io(&lock_path, e)),
        }
        let Some(loaded) = Manifest::load(&dir, opts.max_fields)? else {
            return Err(StoreError::io(
                &dir,
                io::Error::new(io::ErrorKind::NotFound, "no store manifest"),
            ));
        };
        let mut manifest = loaded.manifest;
        let cache = opts.block_cache.clone().map(crate::cache::BlockCache::new);
        let segments = open_segments(&dir, &manifest, cache.as_ref())?;
        let (records, wal_bytes) = crate::wal::read_only_replay(&dir, manifest.wal_generation)?;
        for r in &records {
            for (name, value) in &r.fields {
                manifest.registry.resolve(name, value.value_type());
            }
        }
        Ok(ReadOnlyStore {
            dir,
            _lock: lock,
            manifest,
            segments,
            buffer: records.into_iter().map(Arc::new).collect(),
            wal_bytes,
        })
    }

    /// The store directory (canonical form).
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Runs a query; see [`Store::search`](crate::Store::search).
    ///
    /// # Errors
    ///
    /// None at the moment; read errors arrive through the iterator.
    pub fn search(&self, query: &Query) -> Result<RecordIter> {
        Ok(query::execute(&self.segments, &self.buffer, query))
    }

    /// Runs an aggregation; see [`Store::aggregate`](crate::Store::aggregate).
    ///
    /// # Errors
    ///
    /// As [`Store::aggregate`](crate::Store::aggregate).
    pub fn aggregate(&self, query: &crate::AggQuery) -> Result<Vec<crate::AggRow>> {
        crate::aggregate::aggregate(&self.segments, &self.buffer, query)
    }

    /// Number of records.
    pub fn len(&self) -> u64 {
        self.manifest.segments.iter().map(|s| s.rows).sum::<u64>() + self.buffer.len() as u64
    }

    /// True when the store holds no records.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The field registry.
    pub fn fields(&self) -> &FieldRegistry {
        &self.manifest.registry
    }

    /// Summary statistics.
    pub fn stats(&self) -> Stats {
        stats_of(&self.manifest, &self.buffer, self.wal_bytes)
    }

    /// Application metadata stored with the manifest.
    pub fn app_meta(&self) -> &[u8] {
        &self.manifest.app_meta
    }

    /// The manifest's segment entries, oldest first.
    #[cfg(test)]
    pub(crate) fn segment_entries(&self) -> &[crate::directory::SegmentEntry] {
        &self.manifest.segments
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Value;
    use crate::query::{FieldOp, Filter};
    use crate::store::Store;
    use crate::test_util::TempDir;
    use crate::wal::SyncPolicy;

    fn opts() -> Options {
        Options {
            sync: SyncPolicy::Always,
            chunk_rows: 16,
            ..Options::default()
        }
    }

    fn rec(i: i64) -> Record {
        Record::new(i)
            .with("i", Value::I64(i))
            .with("host", Value::Str(format!("host{}", i % 4)))
    }

    fn listing(dir: &Path) -> Vec<(String, u64)> {
        let mut v: Vec<(String, u64)> = fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().to_string_lossy().into_owned(),
                    e.metadata().unwrap().len(),
                )
            })
            .collect();
        v.sort();
        v
    }

    fn ts(s: &ReadOnlyStore, q: &Query) -> Vec<i64> {
        s.search(q).unwrap().map(|r| r.unwrap().ts).collect()
    }

    #[test]
    fn readers_share_writers_wait() {
        let dir = TempDir::new("ro-share");
        {
            let mut s = Store::open(dir.path(), opts()).unwrap();
            s.append((0..40).map(rec).collect()).unwrap();
            s.flush().unwrap();
            // A writer holds the directory: readers are refused.
            assert!(matches!(
                ReadOnlyStore::open(dir.path(), &opts()),
                Err(StoreError::Locked(_))
            ));
        }
        let a = ReadOnlyStore::open(dir.path(), &opts()).unwrap();
        let b = ReadOnlyStore::open(dir.path(), &opts()).unwrap();
        assert!(matches!(
            Store::open(dir.path(), opts()),
            Err(StoreError::Locked(_))
        ));
        assert_eq!(a.len(), 40);
        let q = Query {
            filter: Filter::field("host", FieldOp::Eq(Value::Str("HOST1".into()))),
            ..Query::default()
        };
        assert_eq!(
            ts(&a, &q),
            (0..40).filter(|i| i % 4 == 1).collect::<Vec<_>>()
        );
        assert_eq!(ts(&a, &q), ts(&b, &q));
        drop((a, b));
        Store::open(dir.path(), opts()).unwrap();
    }

    #[test]
    fn open_writes_nothing_and_reads_the_wal() {
        let dir = TempDir::new("ro-wal");
        {
            let mut s = Store::open(dir.path(), opts()).unwrap();
            s.append((0..20).map(rec).collect()).unwrap();
            s.flush().unwrap();
            s.append((20..30).map(rec).collect()).unwrap();
            s.sync().unwrap();
            // Dropping a store does not flush: 10 records stay in the WAL.
        }
        let copy = &dir;
        // A torn tail must be left in place.
        let wal = fs::read_dir(copy.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
            .unwrap();
        let mut bytes = fs::read(&wal).unwrap();
        bytes.extend_from_slice(&[7, 0, 0, 0, 1, 2]);
        fs::write(&wal, &bytes).unwrap();
        let before = listing(copy.path());
        let r = ReadOnlyStore::open(copy.path(), &opts()).unwrap();
        assert_eq!(r.len(), 30);
        assert_eq!(r.stats().buffered_rows, 10);
        assert_eq!(ts(&r, &Query::default()), (0..30).collect::<Vec<_>>());
        assert_eq!(r.fields().ids("host").len(), 1);
        drop(r);
        assert_eq!(listing(copy.path()), before);
    }

    #[test]
    fn missing_or_unfinished_stores_are_not_found() {
        let dir = TempDir::new("ro-missing");
        let none = dir.path().join("nope");
        assert!(matches!(
            ReadOnlyStore::open(&none, &opts()),
            Err(StoreError::Io { ref source, .. }) if source.kind() == io::ErrorKind::NotFound
        ));
        assert!(!none.exists());
        // A directory with a lock file but no manifest (an unfinished build).
        fs::write(dir.path().join("LOCK"), b"").unwrap();
        assert!(matches!(
            ReadOnlyStore::open(dir.path(), &opts()),
            Err(StoreError::Io { ref source, .. }) if source.kind() == io::ErrorKind::NotFound
        ));
    }
}
