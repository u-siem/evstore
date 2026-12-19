# Changelog

All notable changes to this crate are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Release tags are the bare version,
with no prefix (`0.1.0`).

## [Unreleased]

## [0.2.0] - 2026-12-19

### Added

- Opt-in cap on compaction output: `Options::compaction_max_rows`
  (default `None`, unchanged behaviour). A merge holds its output's
  dictionaries and postings in memory, so its peak grows with the rows it
  writes. On atisbo-shaped rows a 10.24M-row level-3 merge peaked at
  810 MB of heap, growing with output rows
  ([spike 08](docs/spikes/08-compaction-memory.md)). With a cap, merges
  take the oldest segments only while their rows fit, and segments over
  half the cap are not merged again, so the peak is bounded by the cap.
  The cost is more, smaller segments on busy days: group-bys over many
  groups were 2× slower on 8× more segments (other queries were as fast
  or faster). **Breaking** for struct literals: `Options` has a new
  public field, so write `..Options::default()`.

- Exact string matching: `FieldOp::EqExact` and `FieldOp::InExact` compare
  strings byte for byte (other types as `Eq`/`In`). They use the same
  dictionaries, zone maps and postings, so exact filters on dictionary
  fields are decided by the postings alone and a `limit` pushes down.
  **Breaking** for exhaustive matches: `FieldOp` and `Filter` are now
  `#[non_exhaustive]`.
- Opt-in cache of decompressed segment blocks: `CacheBudget::new(bytes)`
  passed as `Options::block_cache` (default `None`, no cache). Each
  `Store` or `ReadOnlyStore` keeps its own least-recently-used blocks,
  charged to the shared budget; a dropped store gives its bytes back, and
  compaction neither fills the cache nor leaves stale entries. Measured on
  tmpfs (525k-event sandbox run, 256 MiB budget): a repeated point read
  takes 0.13 ms instead of 0.25, and pages of a rare kind 0.9–2.8 ms
  instead of 2.0–7.3. The first read of a chunk is slower, about 0.40 ms
  instead of 0.26, because kept blocks are not reused as scratch memory.
  **Breaking** for struct literals: `Options` has a new public field, so
  write `..Options::default()`.
- `SealedWriter`: writes a new store in one go, without a WAL, for data
  with another source of truth (a sandbox run, a bulk import). Records are
  buffered and written as a segment at each `flush_bytes`; `finish` commits
  the only manifest. Until then the directory has no manifest, so a crash
  or a dropped writer leaves nothing `ReadOnlyStore` would open and
  `Store::open` starts empty. The segments are the ones a `Store` flush
  writes. On tmpfs, a 525k-event sandbox run is written in 1.34–1.39 s,
  against 1.61–1.67 s through `Store::append` (2.4–2.5 s before the faster
  segment builds).
- `ReadOnlyStore`: opens a store directory for reading with a shared lock,
  so several readers (in one process or several) can hold it at once. It
  writes nothing: no directory, lock file or WAL is created, a torn WAL
  tail is not truncated and orphans are not removed. Unflushed WAL records
  are read into memory. `Store::open` is refused while readers hold the
  directory, and readers while a `Store` does.

### Changed

- **Segment format v3.** Integer columns are delta-coded per chunk when
  that compresses smaller (sequence numbers, timestamps stored as fields,
  near-monotonic ids). A 525k-event sandbox run takes 17.4 bytes per event
  instead of 19.9 (−12.4 %); the synthetic query-bench store is unchanged,
  and builds are as fast. Formats v1 and v2 stay readable, and a golden v2
  file is tested; compaction rewrites older segments as v3. Older versions
  of this crate cannot read v3 segments.
- Searches with a `limit` build only the records the limit can return: a
  chunk builds at most the records its scan may still emit, instead of a
  record for every matching row of the chunk. On tmpfs, on a 525k-event
  sandbox run, a page of 100 events takes 0.36 ms instead of 0.84, and a
  page of one kind 0.37–0.47 ms instead of 0.9. Searches without a limit
  and full scans are unchanged.
- Searches decode only the emitted rows of a chunk's late-materialized
  columns when they are at most a quarter of the chunk: other values are
  skipped without being copied or validated, and nothing after the last
  emitted row is walked. Measured on tmpfs on a 525k-event sandbox run with
  1,024-row chunks: a point read takes 0.24–0.29 ms instead of 0.38, and a
  page of 100 events of a rare kind 6.3–7.4 ms instead of 8.6. Full scans
  are unchanged. The `segment_block` fuzz entry point checks the sparse
  decoder against the full one.
- Faster segment builds (flushes and compactions), with byte-identical
  output. The dictionary-or-plain choice stops tracking a field's distinct
  values once it is provably plain, and pre-sizes the set of a
  high-cardinality field. Rows that share the previous row's field order
  skip the field lookups. String field state is indexed by field id, and
  plain strings are encoded straight into their block. A flush skips the
  per-row registry check while the registry is not full, and `append`
  skips registering rows whose field layout matches the previous row's.
  Measured on tmpfs: a 525k-event sandbox run builds in 1.6–1.8 s instead
  of 2.3–2.7 s, and the 420k-record query benchmark store in 0.95–1.0 s
  instead of 1.3–1.4 s. Queries are unchanged.
- Faster string matching in scans: ASCII values are lowercased into a
  reused buffer instead of a new allocation per value, globs match on UTF-8
  bytes without allocating, and the common `*lit*`, `lit*`, `*lit` and
  wildcard-free shapes skip backtracking.
- `Exists` and `HasType` leaves are answered from value presence without
  materializing values.
- Aggregations keep integer, time, boolean and IP group keys unencoded and
  look each group up once per row.
- Searches share the matching records of the in-memory buffer instead of
  copying them all; a record is cloned only when it is emitted (a
  newest-first query with a limit no longer copies the whole buffer).
- `benches/query.rs`: query and aggregation benchmarks (`cargo bench`),
  with a first-run column (segments planned cold).
- Searches plan segments lazily, when the iteration first reaches them: a
  newest-first query with a limit never reads the dictionaries or postings
  of older segments. Planning errors now arrive through the iterator, so
  `Store::search` currently always returns `Ok`.
- Postings narrow scans to candidate rows, not just chunks. When they
  decide a filter exactly (dictionary fields with postings, combined with
  `And`/`Or`), rows are not re-evaluated and filter columns are not
  decoded; a `Count` with such a filter is answered from the bitmaps.
- Materialized records are allocated at their final size.
- **Breaking:** `Query` has a new public field, `fields`, so struct literals
  need it (or `..Query::default()`). `Some(names)` returns only the fields
  with those exact names, including overflowed ones, and skips decoding
  every other column the filter doesn't need. Materializing all 420,000
  benchmark records with one field takes 59 ms instead of 273 ms.

### Documentation

- `docs/querying.md`: a guide to querying a store directly (`Query`,
  `Filter`/`FieldOp`, matching rules, aggregations, inspection, and which
  queries are pruned or scanned).

### Fixed

- `FieldOp::Glob`: a `*` in the pattern facing a literal `*` in the text
  is now always a wildcard (`*a*` matches `*ba`); it used to be matched as
  a literal first, without backtracking.


## [0.1.0]

First public release.

### Added

- `Store`: an embedded, single-tenant event store per directory, with a
  write-ahead log, memory-mapped columnar segments (per-field dictionaries,
  zone maps, Roaring postings), a generation-numbered manifest, crash
  recovery, ingest-day retention and tiered compaction.
- `Store::search` (`Query`, `Filter`, `Order`) and `Store::aggregate`
  (`AggQuery`: counts, sums, minimums and maximums by fields and time
  buckets).
- Feature `failpoints`: test-only crash injection.

[Unreleased]: https://github.com/u-siem/evstore/compare/0.2.0...HEAD
[0.2.0]: https://github.com/u-siem/evstore/releases/tag/0.2.0
[0.1.0]: https://github.com/u-siem/evstore/releases/tag/0.1.0
