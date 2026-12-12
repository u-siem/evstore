//! Crash tests: a child process aborts at a failpoint, the parent reopens
//! the store and checks that every synced record survived and nothing is
//! corrupt.
//!
//! Run with `cargo test --features failpoints --test crash`.

#![cfg(feature = "failpoints")]

use std::path::{Path, PathBuf};
use std::process::Command;

use usiem_evstore::{
    Options, Query, ReadOnlyStore, Record, SealedWriter, Store, StoreError, SyncPolicy, Value,
};

const POINTS: [&str; 5] = [
    "wal-append-mid",
    "segment-write-mid",
    "flush-before-commit",
    "manifest-write-mid",
    "flush-after-commit",
];

fn opts() -> Options {
    Options {
        sync: SyncPolicy::Always,
        chunk_rows: 4,
        ..Options::default()
    }
}

fn rec(i: i64) -> Record {
    Record::new(i)
        .with("i", Value::I64(i))
        .with("msg", Value::Str(format!("event {i}")))
}

/// Child side: does nothing unless spawned by `crash_at_every_failpoint`.
#[test]
fn crash_child() {
    let (Ok(dir), Ok(point)) = (std::env::var("CRASH_DIR"), std::env::var("CRASH_POINT")) else {
        return;
    };
    let mut store = Store::open(&dir, opts()).unwrap();
    store.append((0..5).map(rec).collect()).unwrap();
    store.flush().unwrap();
    let ack = store.append((5..10).map(rec).collect()).unwrap();
    assert!(ack.synced);
    // Arm the failpoint only now, so setup cannot trip it.
    // SAFETY: this test process is single-purpose; no other thread reads
    // the environment concurrently.
    #[allow(unsafe_code)]
    unsafe {
        std::env::set_var("EVSTORE_CRASH_AT", &point);
    }
    if point == "wal-append-mid" {
        let _ = store.append((10..20).map(rec).collect());
    } else {
        let _ = store.flush();
    }
    panic!("failpoint {point} did not fire");
}

const SEALED_POINTS: [&str; 3] = [
    "segment-write-mid",
    "sealed-before-commit",
    "manifest-write-mid",
];

/// Child side of `sealed_crash_never_opens_partial`.
#[test]
fn sealed_crash_child() {
    let (Ok(dir), Ok(point)) = (
        std::env::var("SEALED_CRASH_DIR"),
        std::env::var("SEALED_CRASH_POINT"),
    ) else {
        return;
    };
    let mut w = SealedWriter::create(
        &dir,
        Options {
            flush_bytes: 1 << 10,
            ..opts()
        },
    )
    .unwrap();
    // Several segments written before the failpoint is armed.
    w.push((0..100).map(rec).collect()).unwrap();
    // SAFETY: as in `crash_child`.
    #[allow(unsafe_code)]
    unsafe {
        std::env::set_var("EVSTORE_CRASH_AT", &point);
    }
    w.push((100..200).map(rec).collect()).unwrap();
    let _ = w.finish();
    panic!("failpoint {point} did not fire");
}

/// A sealed store that crashed before its manifest was complete never opens
/// with part of its data: readers get `NotFound` (or `Corrupt` for a torn
/// manifest), and a writable open starts an empty store.
#[test]
fn sealed_crash_never_opens_partial() {
    for point in SEALED_POINTS {
        let dir = temp_dir(&format!("sealed-{point}"));
        let store = dir.join("s");
        let status = Command::new(std::env::current_exe().expect("test binary path"))
            .args([
                "sealed_crash_child",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SEALED_CRASH_DIR", &store)
            .env("SEALED_CRASH_POINT", point)
            .env_remove("EVSTORE_CRASH_AT")
            .status()
            .expect("spawn crash child");
        assert!(!status.success(), "child for {point} exited cleanly");
        match ReadOnlyStore::open(&store, &opts()) {
            Err(StoreError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound
                    && point != "manifest-write-mid" => {}
            Err(StoreError::Corrupt { .. }) if point == "manifest-write-mid" => {}
            other => panic!("{point}: {other:?}"),
        }
        if point != "manifest-write-mid" {
            let s = Store::open(&store, opts()).unwrap();
            assert!(s.is_empty(), "{point}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("evstore-crash-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).expect("create temp dir");
    p
}

fn run_child(dir: &Path, point: &str) {
    let status = Command::new(std::env::current_exe().expect("test binary path"))
        .args(["crash_child", "--exact", "--nocapture", "--test-threads=1"])
        .env("CRASH_DIR", dir)
        .env("CRASH_POINT", point)
        .env_remove("EVSTORE_CRASH_AT")
        .status()
        .expect("spawn crash child");
    assert!(!status.success(), "child for {point} exited cleanly");
}

#[test]
fn crash_at_every_failpoint() {
    for point in POINTS {
        let dir = temp_dir(point);
        run_child(&dir, point);

        let mut store =
            Store::open(&dir, opts()).unwrap_or_else(|e| panic!("{point}: reopen failed: {e}"));
        let ts: Vec<i64> = store
            .search(&Query::default())
            .unwrap()
            .map(|r| r.unwrap().ts)
            .collect();
        assert_eq!(
            ts,
            (0..10).collect::<Vec<_>>(),
            "{point}: synced records lost or duplicated"
        );
        let recovery = store.recovery();
        match point {
            "wal-append-mid" => assert!(recovery.wal_truncated_bytes > 0, "{point}: {recovery:?}"),
            "manifest-write-mid" => assert_eq!(recovery.manifests_skipped, 1, "{point}"),
            "segment-write-mid" | "flush-before-commit" | "flush-after-commit" => {
                assert!(recovery.orphans_removed >= 1, "{point}: {recovery:?}");
            }
            _ => unreachable!(),
        }

        // The store keeps working after recovery.
        store.append((10..12).map(rec).collect()).unwrap();
        store.flush().unwrap();
        drop(store);
        let store = Store::open(&dir, opts()).unwrap();
        assert_eq!(store.len(), 12, "{point}");
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
