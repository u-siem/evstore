//! [`SealedWriter`]: writes a new store once, without a WAL.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use crate::directory::{Manifest, SegmentEntry};
use crate::error::{Result, StoreError};
use crate::model::Record;
use crate::registry::OVERFLOW_FIELD;
use crate::retention::day_of;
use crate::segment::segment_file_name;
use crate::store::{Options, bump, now_ns, register_fields, write_buffered_segment};

/// Writes a new store in one go, for data that has another source of truth
/// (the `SealOnly` durability class: a sandbox run rebuilt from its bundle,
/// a bulk import).
///
/// There is no WAL. Records are buffered in memory and written as a segment
/// each time the buffer reaches `flush_bytes`; [`finish`](Self::finish)
/// writes the rest and commits the store's only manifest. Records in time
/// order give segments that do not overlap, so the store needs no
/// compaction. Records in any order are accepted: each segment is sorted,
/// and searches merge overlapping segments as usual.
///
/// Until `finish` returns, the directory holds no manifest. A crash, an
/// error or dropping the writer leaves an unfinished store:
/// [`ReadOnlyStore::open`](crate::ReadOnlyStore::open) answers `NotFound`
/// for it, and [`Store::open`](crate::Store::open) treats it as a new,
/// empty store and deletes the segments left behind.
///
/// The finished directory is an ordinary store, read with
/// [`ReadOnlyStore`](crate::ReadOnlyStore) or [`Store`](crate::Store).
pub struct SealedWriter {
    dir: PathBuf,
    opts: Options,
    _lock: File,
    manifest: Manifest,
    buffer: Vec<Record>,
    buffer_bytes: usize,
}

impl std::fmt::Debug for SealedWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedWriter")
            .field("dir", &self.dir)
            .field("segments", &self.manifest.segments.len())
            .field("buffered", &self.buffer.len())
            .finish_non_exhaustive()
    }
}

impl SealedWriter {
    /// Creates a store in `dir`, which must not exist or be empty, and takes
    /// its lock. `opts.sync`, `flush_age`, compaction and retention do not
    /// apply.
    ///
    /// # Errors
    ///
    /// [`StoreError::InvalidArgument`] for zero `chunk_rows` or
    /// `flush_bytes` or a non-empty `dir`; [`StoreError::Locked`] when
    /// another owner holds the directory; [`StoreError::Io`] for file
    /// system errors.
    pub fn create(dir: impl AsRef<Path>, opts: Options) -> Result<SealedWriter> {
        if opts.chunk_rows == 0 || opts.flush_bytes == 0 {
            return Err(StoreError::InvalidArgument(
                "chunk_rows and flush_bytes must be positive".into(),
            ));
        }
        let dir = dir.as_ref();
        fs::create_dir_all(dir).map_err(|e| StoreError::io(dir, e))?;
        let dir = fs::canonicalize(dir).map_err(|e| StoreError::io(dir, e))?;
        let not_empty = fs::read_dir(&dir)
            .map_err(|e| StoreError::io(&dir, e))?
            .next()
            .is_some();
        if not_empty {
            return Err(StoreError::InvalidArgument(format!(
                "{} is not empty",
                dir.display()
            )));
        }
        let lock_path = dir.join("LOCK");
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .map_err(|e| StoreError::io(&lock_path, e))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(StoreError::Locked(dir)),
            Err(fs::TryLockError::Error(e)) => return Err(StoreError::io(&lock_path, e)),
        }
        Ok(SealedWriter {
            manifest: Manifest::new(opts.max_fields),
            dir,
            opts,
            _lock: lock,
            buffer: Vec::new(),
            buffer_bytes: 0,
        })
    }

    /// The store directory (canonical form).
    pub fn path(&self) -> &Path {
        &self.dir
    }

    /// Records pushed so far.
    pub fn len(&self) -> u64 {
        self.manifest.segments.iter().map(|s| s.rows).sum::<u64>() + self.buffer.len() as u64
    }

    /// True when nothing was pushed yet.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Replaces the application metadata stored with the manifest.
    pub fn set_app_meta(&mut self, meta: Vec<u8>) {
        self.manifest.app_meta = meta;
    }

    /// Adds records, writing a segment once the buffer reaches
    /// `flush_bytes`.
    ///
    /// # Errors
    ///
    /// [`StoreError::InvalidArgument`] when a record uses the reserved
    /// [`OVERFLOW_FIELD`] name (nothing is added then); otherwise the
    /// errors of writing a segment. After an error the store cannot be
    /// finished reliably: drop the writer and start again.
    pub fn push(&mut self, records: Vec<Record>) -> Result<()> {
        if records
            .iter()
            .any(|r| r.fields.iter().any(|(n, _)| n == OVERFLOW_FIELD))
        {
            return Err(StoreError::InvalidArgument(format!(
                "field name {OVERFLOW_FIELD} is reserved"
            )));
        }
        register_fields(&mut self.manifest.registry, &records);
        self.buffer_bytes += records.iter().map(Record::approx_size).sum::<usize>();
        self.buffer.extend(records);
        if self.buffer_bytes >= self.opts.flush_bytes {
            self.write_segment()?;
        }
        Ok(())
    }

    fn write_segment(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let id = self.manifest.next_segment;
        let path = self.dir.join(segment_file_name(id));
        let rows: Vec<&Record> = self.buffer.iter().collect();
        let summary =
            write_buffered_segment(&path, &mut self.manifest.registry, &rows, &self.opts)?;
        drop(rows);
        self.manifest.next_segment = bump(id, "segment id")?;
        self.manifest.segments.push(SegmentEntry {
            id,
            day: day_of(now_ns()),
            rows: summary.rows,
            ts_min: summary.ts_min,
            ts_max: summary.ts_max,
            bytes: summary.bytes,
            level: 0,
        });
        self.buffer.clear();
        self.buffer_bytes = 0;
        Ok(())
    }

    /// Writes the buffered records and commits the store. Segments are
    /// fsynced as they are written; the manifest (and, on Unix, the
    /// directory) once, here.
    ///
    /// # Errors
    ///
    /// The errors of writing a segment or the manifest; the store then
    /// stays unfinished.
    pub fn finish(mut self) -> Result<()> {
        self.write_segment()?;
        crate::failpoint("sealed-before-commit", || {});
        self.manifest.commit(&self.dir, 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Value;
    use crate::query::{FieldOp, Filter, Order, Query};
    use crate::read_only::ReadOnlyStore;
    use crate::store::Store;
    use crate::test_util::TempDir;

    fn opts() -> Options {
        Options {
            chunk_rows: 16,
            flush_bytes: 4 << 10,
            ..Options::default()
        }
    }

    fn rec(i: i64) -> Record {
        Record::new(i)
            .with("i", Value::I64(i))
            .with("host", Value::Str(format!("host{}", i % 4)))
            .with("msg", Value::Str(format!("event number {i}")))
    }

    fn ts(it: crate::RecordIter) -> Vec<i64> {
        it.map(|r| r.unwrap().ts).collect()
    }

    #[test]
    fn sealed_store_matches_a_store_written_through_the_wal() {
        let dir = TempDir::new("sealed-eq");
        let sealed = dir.path().join("sealed");
        let wal = dir.path().join("wal");
        let mut w = SealedWriter::create(&sealed, opts()).unwrap();
        let mut s = Store::open(&wal, opts()).unwrap();
        for b in 0..20 {
            let batch: Vec<Record> = (b * 50..(b + 1) * 50).map(rec).collect();
            w.push(batch.clone()).unwrap();
            s.append(batch).unwrap();
        }
        assert_eq!(w.len(), 1000);
        w.set_app_meta(b"run".to_vec());
        w.finish().unwrap();
        s.flush().unwrap();
        drop(s);

        let names: Vec<String> = fs::read_dir(&sealed)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(names.iter().all(|n| !n.starts_with("wal-")), "{names:?}");

        let r = ReadOnlyStore::open(&sealed, &opts()).unwrap();
        let s = ReadOnlyStore::open(&wal, &opts()).unwrap();
        assert_eq!(r.len(), 1000);
        assert!(r.stats().segments > 1);
        assert_eq!(r.app_meta(), b"run");
        for (filter, order) in [
            (Filter::True, Order::Asc),
            (
                Filter::field("host", FieldOp::Eq(Value::Str("HOST2".into()))),
                Order::Desc,
            ),
            (
                Filter::field("msg", FieldOp::Contains("number 99".into())),
                Order::Asc,
            ),
        ] {
            let q = Query {
                filter,
                order,
                ..Query::default()
            };
            assert_eq!(
                ts(r.search(&q).unwrap()),
                ts(s.search(&q).unwrap()),
                "{q:?}"
            );
        }
        // Segments of time-ordered input do not overlap.
        let mut prev = i64::MIN;
        for e in r.segment_entries() {
            assert!(e.ts_min > prev);
            prev = e.ts_max;
        }
        drop(r);
        // A writable open works too and can keep appending.
        let mut s = Store::open(&sealed, opts()).unwrap();
        s.append(vec![rec(5000)]).unwrap();
        assert_eq!(s.len(), 1001);
    }

    #[test]
    fn unfinished_store_is_not_found_and_cleaned_by_store_open() {
        let dir = TempDir::new("sealed-unfinished");
        let path = dir.path().join("s");
        {
            let mut w = SealedWriter::create(&path, opts()).unwrap();
            w.push((0..500).map(rec).collect()).unwrap();
            assert!(
                fs::read_dir(&path).unwrap().count() > 1,
                "a segment was written"
            );
            // Dropped without `finish`.
        }
        assert!(matches!(
            ReadOnlyStore::open(&path, &opts()),
            Err(StoreError::Io { ref source, .. }) if source.kind() == std::io::ErrorKind::NotFound
        ));
        let s = Store::open(&path, opts()).unwrap();
        assert!(s.is_empty());
        let segs = fs::read_dir(&path)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("seg-")
            })
            .count();
        assert_eq!(segs, 0);
    }

    #[test]
    fn create_refuses_used_directories_and_bad_input() {
        let dir = TempDir::new("sealed-refuse");
        fs::write(dir.path().join("x"), b"").unwrap();
        assert!(matches!(
            SealedWriter::create(dir.path(), opts()),
            Err(StoreError::InvalidArgument(_))
        ));
        let path = dir.path().join("s");
        let mut w = SealedWriter::create(&path, opts()).unwrap();
        assert!(matches!(
            Store::open(&path, opts()),
            Err(StoreError::Locked(_))
        ));
        let bad = Record::new(1).with(OVERFLOW_FIELD, Value::I64(1));
        assert!(w.push(vec![bad]).is_err());
        assert!(w.is_empty());
        w.finish().unwrap();
        let r = ReadOnlyStore::open(&path, &opts()).unwrap();
        assert!(r.is_empty());
    }

    #[test]
    fn fields_past_the_cap_go_to_overflow() {
        let dir = TempDir::new("sealed-overflow");
        let o = Options {
            max_fields: 2,
            ..opts()
        };
        let mut w = SealedWriter::create(dir.path(), o.clone()).unwrap();
        w.push(
            (0..300)
                .map(|i| rec(i).with("extra", Value::Str(format!("x{}", i % 3))))
                .collect(),
        )
        .unwrap();
        w.finish().unwrap();
        let r = ReadOnlyStore::open(dir.path(), &o).unwrap();
        let q = Query {
            filter: Filter::field("extra", FieldOp::Eq(Value::Str("X1".into()))),
            ..Query::default()
        };
        let hits: Vec<Record> = r.search(&q).unwrap().map(Result::unwrap).collect();
        assert_eq!(hits.len(), 100);
        assert!(hits.iter().all(|h| h.get("msg").is_some()));
    }
}
