# Decisions log

| Decision | Choice |
|---|---|
| Tenant isolation | Physical separation of everything; no cross-tenant queries |
| Tenant layout | Adaptive schema groups; sealed tenant = one self-contained file |
| Compression | Templates and schema-grouped columns are the main levers. **Pre-trained dictionaries are secondary and come after v1** (measured −7–13%, [spike 02](spikes/02-compression-by-tenant-size.md)); the format keeps dictionary references from day one |
| Durability | Class per tenant; `SealOnly` default for sandbox, `Wal(interval)` for streaming; coordinated group sync |
| Buffers | WAL-as-buffer for small/cold tenants; memtables only for hot tenants under a global budget |
| WAL file reuse | Preallocated pool with crypto-erase |
| Catalog | Content-addressed, signed bundles, never deleted; private catalog + field registry per tenant |
| Schema evolution | Stable ids and codes, template revisions, new identity for incompatible changes; no data rewrite |
| Directory | Routing record (no content) + private manifest; embedded B-tree KV; state machine as commit point |
| Groups | Tenant groups for policies and quotas only |
| Crypto-shredding | Optional per group, off by default |
| Deployment model | **Library ("distributed SQLite")**: no cluster, controller, consensus or leader election; fleet placement, failover decisions and fleet search belong to usiem |
| Replication | Pluggable `ReplicationSink` trait: per-tenant ordered records (WAL bytes), at-least-once + idempotent `apply_replica`, per-sink cursors, lag policy `Block/Retain/Detach`, snapshot resync, sealed-file fast path; async by default, `SinkAck` opt-in |
| Fencing | Writer generation per tenant; app-driven `promote`; older generations rejected |
| Sink lag | Default `Retain` (un-acked WAL kept up to a budget), then `Detach` + snapshot resync; local writes never blocked by default |
| Replica segments | Streaming-tenant replicas rebuild segments from records; sealed tenants ship as one file |
| Windows sync (R3) | **Measured 2026-10-24 ([spike 01](spikes/01-fsync-rounds-windows.md))**: per-file `FlushFileBuffers` takes 217–295 ms for 1k tenants, so the rule triggered. Windows rounds use **buffered write-through writes issued by the coordinator (8–32 threads) + one `FlushFileBuffers` per round** (8–16 ms for 1k tenants). Unbuffered I/O is optional only; write-through without the final flush is never trusted |
| Tiny tenants (R1) | Adopted: one release-bundle hash per segment, compact footer; domain dictionaries after v1. **Acceptance: a tenant of N events must be ≥ 3× smaller than a generic doc store at the same N** (measured 3–4× at 100–1k events, [spike 02](spikes/02-compression-by-tenant-size.md)) |
| Unique text (R2) | Adopted: structured string types (`Path`, `CommandLine`, `Url`, …) split into dictionary-coded parts + type tokenizers |
| Aggregation cache (R4) | Adopted: per-tenant cache of partial aggregates keyed by immutable segment id |
| Schemaless (R5) | Deferred until the schemaless share is measured; format keeps room for tenant-private inferred schemas; no template mining |
| Network | Up to the sink implementation; the library only guarantees records never mix tenants (optional per-tenant payload encryption) |
| Tamper evidence | Merkle + chain per tenant, Ed25519 checkpoints, checkpoint sink; FSS reserved |
| Full disk | Backpressure; never circular overwrite |
| Packing threshold | Cost-based per file using catalog compression profiles; **fallback ~100 events per schema** (measured best, [spike 02](spikes/02-compression-by-tenant-size.md)); hysteresis |
| Text indexes | Mode declared by the schema; none on small segments; opt-in trigram for `substring` fields |
| Segment limits | 256 MB–2 GB target, ~4 GB cap; huge tenants split by the application. MVP: merged segments are bounded by `MAX_LEVEL`, or by `compaction_max_rows` when set; the target needs the streaming merge (see Compaction memory, 2026-12-17) |
| Failure behaviour | Local recovery + replication semantics; [§8.4](design/09-design-details.md) is the contract |
| Aggregations | Tiered (metadata → code histograms → codes → vectorized); own kernels, Arrow-compatible blocks |
| WAL encryption | AES-256-GCM via **`ring`**, behind an internal trait (swappable, e.g. `aws-lc-rs` for FIPS); fresh key per WAL life, counter nonce. Measured ~10 GB/s, 1–4% of the ingest budget ([spike 03](spikes/03-wal-encryption.md)) |
| WAL compression | **WAL appends stay uncompressed** (schema-encoded); compression only at segment build. zstd costs 2–3 µs per small append ([spike 03](spikes/03-wal-encryption.md)) |
| WAL → segment | Convert at **~8 MiB of WAL per tenant** (configurable), at seal, or when a **global WAL budget** (default ~25% of RAM) is exceeded, largest WALs first. WAL scans measured ~0.4 ms per 1k events ([spike 04](spikes/04-wal-vs-segment.md)) |
| Segment build cost (R6) | New risk: prototype measured 10–16 µs/event; acceptance ≤ ~2 µs/event amortized; dedicated spike once the typed row format exists ([spike 04](spikes/04-wal-vs-segment.md)) |

## MVP (2026-11-04)

The first implementation is a single-tenant store for a homelab-scale SIEM. Each row is a deliberate cut or a choice the design left open; the design rows above still describe v1.

| Decision | Choice |
|---|---|
| MVP scope | One `Store` per directory = one tenant. No tenant directory or embedded KV store; the manifest is the commit point |
| MVP cuts | Catalog, templates and schema groups, structured string types, WAL encryption and file pool, durability classes, memtables, integrity, replication and fencing, tiering, indexes, aggregations: all deferred |
| WAL format | `wal-<gen>.log`: 16-byte header (magic, version, flags with bit 0 reserved for encryption, generation), then one `[u32 len][u32 crc32][payload]` frame per `append` call (batches are atomic). Replay truncates at the first bad or short frame |
| Sync | `SyncPolicy::Interval(1 s)` by default (`Always` optional); one store fsyncs its own file. Coordinated group sync is unneeded at 2–3 stores per process |
| Segment format | One columnar group per file; 4,096-row chunks; delta-coded timestamps; per-row value counts (multi-valued fields); one string dictionary per segment, sorted case-insensitively; one zstd frame per column per chunk; per-chunk zone maps; footer with CRC32 per section; read through `memmap2` |
| Manifest | `manifest-<generation>` files written new and fsynced, never renamed over; the newest valid one wins at open; the two newest are kept |
| Field registry | First type keeps the name; a conflicting type becomes `name#<type>`; cap of 2,000 identities, then values go to the reserved `@overflow` field (scan only) |
| Threads | None inside the store: the application calls `maintain(now)` (WAL flush when due, retention, compaction, deferred deletes) |
| Partitions and retention | Ingest-day partitions (not volume-adaptive); retention drops whole segments once `max(max_age, min_age)` has passed; size-tiered compaction inside a day (fanout 8, levels 0–3), zstd 3 at flush, 9 at merge |
| Windows file deletion | Segments are mmapped; files that cannot be deleted yet are retried at each `maintain`; unreferenced files are removed at open |
| Filter semantics | A leaf matches if any value matches; missing fields never match; strings compare case-insensitively; numbers compare across integer and float types (IEEE, so `-0.0 == 0.0`) |
| R6 (MVP) | Accepted for the homelab profile: 6.5 µs/event ingest + flush, about 16 µs/event background compaction ([spike 05](spikes/05-r6-segment-build.md)). The ~2 µs v1 target stays open: per-field dictionaries, no dictionary for text-scan fields |

## M3 (2026-11-04)

| Decision | Choice |
|---|---|
| Segment format v2 | One dictionary per string field per segment (replaces the shared dictionary); a field whose distinct values exceed half its values (and 16) is stored **plain** (length-prefixed, no dictionary, no zone map). Format v1 stays readable; compaction rewrites it ([spike 06](spikes/06-m3-dictionaries-postings-aggregations.md)) |
| Postings | Roaring row bitmaps per dictionary code, for dictionary fields of segments with ≥ 10k rows; used only to skip chunks (rows are still evaluated exactly). `roaring` 0.11 without default features (no SIMD proc-macro, keeps the dependency tree shallow). No FST: per-field sorted dictionaries already serve as the term dictionary |
| Aggregations | `Store::aggregate`: group by exact field values (single-valued only) and/or time buckets; count, count(field), sum, min, max. Tiers: chunk metadata for a plain count; dictionary codes as group keys within a segment; otherwise a per-row fold over the pruned chunks. Min/max order across incomparable types by type tag |
| Registry at append | Fields are registered when appended (not at flush), so the registry describes buffered rows too; re-registered on WAL replay |
| Pushdown from usiem-query | `EventSource::aggregate` (default: decline). `EvstoreSource` pushes a leading `stats` only when the answer is provably the executor's: exact filter translation, plain-name scalar group fields, integer-only sums and averages, single-typed non-float min/max, no `dc`/`values`, registry not full. Otherwise the executor streams |
| R6 (M3) | 5.2 µs/event ingest + flush, 12 µs/event background compaction; ~2 µs v1 target still open |
| R6 (2026-12-12) | Segment build without changing output: provably-plain fields stop tracking distinct values, the distinct set of a high-cardinality field is pre-sized at 4,096 entries (rehashing dominated), and rows reuse the previous row's field layout. Hashers stay SipHash (`RandomState`): names and values are hostile input, so no fixed-seed fast hash. Measured on tmpfs: real sandbox run (525k events, ~312 B JSON each) 4.1 → 2.4 µs/event flush; synthetic SIEM bench 3.2 → 2.3 µs/event ingest + flush |
| Sparse materialization (2026-12-12) | A chunk emitting ≤ 1/4 of its rows decodes its late-materialized columns for those rows only (values walked, not copied; nothing after the last emitted row). Filter columns stay whole for `eval`. Blocks are still decompressed whole: decompression (~45 % of a point read after this) needs smaller blocks, a format change |
| Records per chunk | A segment scan builds records batch by batch from the chunk's kept blocks, and a query's `limit` caps each scan's batches (no merge source emits more than the limit). Without a limit a chunk is one batch, as before: growing batches (64, 256, …) made full scans 10–30 % slower (an extra walk of every count per chunk), so the limit is the signal |

## Sealed sandbox tenants (2026-12-12)

Driven by terrario-server, which keeps one store per sandbox run: written once in time order, then only read.

| Decision | Choice |
|---|---|
| Read-only open | `ReadOnlyStore`: a shared lock on `LOCK` (a `Store` keeps the exclusive one, so readers and the writer exclude each other and mapped files are never deleted under a reader); writes nothing; WAL records replayed into memory without truncation; a directory without a manifest is `NotFound`. A snapshot, never refreshed |
| Segment format v3 | Adds per column a value encoding (plain or **delta** varints) and an optional list of value parts, and per field rows-per-part and an optional zstd dictionary (used by split columns, next row). An integer column is delta-coded when the deltas are smaller raw *and* compressed: on few repeated values (event ids) the deltas are smaller raw but compress worse, which grew the synthetic SIEM store until the compressed check. Measured on tmpfs: real sandbox run 19.9 → 17.4 B/event (−12.4 %), synthetic SIEM store unchanged (−0.002 %), builds unchanged. v1 and v2 stay readable (golden v2 file in `tests/fixtures/`) |
| Wide-column parts (C1) | **Not done.** Splitting wide plain columns into 256-row parts with a per-segment zstd dictionary measured +12 % (trained, +0.07 s per segment) to +20 % (raw-content dictionary) on the column, about +7 % disk and +20 % store time on a sandbox run, for ~70 µs less per point read. Rejected as a default (it makes stores larger and builds slower); the v3 footer keeps room for parts, so an opt-in can come later without a new format version |
| Sealed run sizing | [Spike 07](spikes/07-sealed-run-sizing.md): for a sealed, read-many run keep 1,024-row chunks and 128 MiB flushes, and prefer zstd level 1 (smaller and faster than 3 there). Crate defaults unchanged: on the synthetic SIEM store level 1 is smaller and faster to build but 1–7 % slower to query |
| Exact matching | `FieldOp::EqExact` / `InExact` beside the case-folding operators (not a per-field mode, which a reader opening with other options would see differently). Dictionaries already keep every spelling, so the hits are computed per code on the original string and postings, zone maps and the exact-postings path work unchanged. `FieldOp` and `Filter` became `#[non_exhaustive]` before the first release |
| Block cache | Opt-in `CacheBudget` (bytes) shared through `Options`; each open store keeps its own LRU of **decompressed blocks** (not decoded columns: blocks serve sparse and full decodes alike), keyed by segment id and block offset, so no entry mixes tenants and a dropped store frees everything. A store evicts only its own entries; when the budget is held by others, its block is not cached. Compaction reads uncached mappings and drops the replaced segments' entries. Cost: a cold read is ~0.13 ms slower (retained blocks mean fresh pages for the next decompression) |
| `SealOnly` (MVP form) | `SealedWriter`: a new or empty directory, exclusive lock, no WAL; records buffered in memory up to `flush_bytes`, then written as an ordinary segment (same writer and overflow packing as a flush); `finish` commits one manifest. No manifest means unfinished: readers get `NotFound`, `Store::open` starts empty. A crash mid-manifest leaves a torn only manifest (`Corrupt`): delete the directory and rebuild from the source of truth. Not yet: spilling to a temp file, one file per sealed tenant, an `Incomplete` state |

## Compaction memory (2026-12-17)

Driven by atisbo, whose ingest of a whole case lands in one ingest day ([spike 08](spikes/08-compaction-memory.md)).

| Decision | Choice |
|---|---|
| Compaction cap | `Options::compaction_max_rows` (rows, **default `None`**): a merge takes the oldest segments of a day and level only while their rows fit the cap, and segments over half the cap are never merged again. A merge's heap grows with its output rows (up to ~120 B/row measured; 810 MB for a 10.24M-row level-3 merge), so the cap bounds it (149 MB at a 2M cap on the same data). Opt-in because more, smaller segments made group-bys over many groups 2× slower (8× more segments); other queries were as fast or faster. Rows, not bytes: rows track the transient, compressed bytes do not |
| Streaming merge | **Deferred**: postings rebuilt by code range after the rows, and a dictionary k-way merge over code columns. Without per-range postings reads (a format change) it would move the memory to the first query of a large segment. The §8.3 size target (256 MB–2 GB) needs it |
