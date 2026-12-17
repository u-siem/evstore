# Spike 08: compaction memory, and a proposal to bound it

- **Date**: 2026-12-17
- **Status**: **option 1 implemented, opt-in** (`Options::compaction_max_rows`, default `None`). Option 2 deferred.
- **Trigger**: atisbo M1a RSS diagnosis (handoff `/srv/codespace/usiem/evstore-compaction-handoff.md`). Constraint shared with atisbo (forensic-rs ADR-0008): memory must not grow with evidence size; disk may.
- **Code**: a scratch harness over the public API (`Store::append`, `Store::maintain`) with a counting global allocator, at commit `feecf92` (format v3). Not kept in `spikes/` (same practice as spike 07).
- **Machine**: Intel Xeon E5-2696 v4 (archolos), Linux, `/srv` SSD, release build, one thread, host shared with other work.

## How compaction holds memory today

Verified against the code at `feecf92` (every line the handoff cites is still current):

- All of one ingest lands in one **ingest day** (`store.rs:475`, `day: day_of(now_ns)`). `maintain` (`store.rs:405`, loop at `:415`) merges the oldest `compaction_fanout` (8) segments of a day and level (`retention::compaction_pick`, `retention.rs:82`) until `MAX_LEVEL = 3` (`retention.rs:32`). A level-3 segment holds 8³ = 512 flushes, so the largest merge output grows with the day's ingest up to that cap.
- `compact` (`store.rs:520`) first calls `merged_encodings` (`store.rs:654`): a `HashSet<String>` of every distinct string of every input, per dictionary field. It becomes a `Vec`, then the writer's `HashMap<String, u32>` code map (`StrField`, `segment.rs:398`).
- The writer keeps **one `RoaringBitmap` per dictionary code over all output rows** (`StrField::postings`), filled row by row. The bitmaps, the dictionary and their encoded and compressed copies all exist only in `finish` (`segment.rs:731`; postings from `POSTINGS_MIN_ROWS = 10_000` rows).
- The **readers do the same**. A `Segment` decodes a field's whole dictionary and whole postings on first use, and keeps them for the segment's lifetime (`OnceLock`, `segment.rs:1017-1018`). So one query's memory also grows with segment size, not only one compaction's.

## Measurements

**Data.** atisbo-shaped datapoint rows:

- dictionary strings: `host.name` (12 values), `artifact` (40), `dp.kind` (12), `dp.role` (4), `ptr.source` (~24k);
- `dp.value` (path-like, ~45 bytes): a new value with probability *p*, otherwise mostly a hot pool of 5,000 and sometimes any earlier value. That keeps it dictionary-coded in every flush (40–44 % distinct per 20k-row flush);
- `ptr.locus`: unique, so plain;
- `event.code`: u64 on 30 % of rows;
- timestamps: random over one year.

**Method.**

- Default `Options` (fanout 8, zstd 9 at merge), except for how flushes are driven: `flush_bytes: usize::MAX`, `flush_age: 0`, and `maintain(fixed now)`.
- So every `maintain` call flushes exactly 20,000 rows into one day and runs the compaction cascade.
- **Peak** = the highest live heap inside `maintain`, minus the live heap before it. The page cache of the mapped inputs is not counted.

| largest merge output | plain `dp.value` (first run, dp.value ~90 % distinct) | *p* = 2 % (205k distinct at the end) | *p* = 10 % (1.02M distinct at the end) |
|---|---:|---:|---:|
| level 1: 160k rows | 9.7 MB | 12.6 MB | 21.1 MB |
| level 2: 1.28M rows | 17.2 MB | 48.8 MB | 103.8 MB |
| level 3: 10.24M rows | 90.9 MB | 370.5 MB | **809.5 MB** |

- The level-3 merge took 77–80 s (7.6 µs per row).
- The store is 210–215 MB for 10.24M rows: **about 21 bytes per row on disk**.
- **The transient grows with output rows.** The 10.24M-row merges cost 9, 36 and 79 bytes per output row, depending on how much of the data is dictionary strings with many values. Later 1.28M-row merges in the *p* = 10 % run cost up to 116 bytes per row (see the capped run below): a merge's cost also grows with the distinct values it holds, so ~120 bytes per row is the budget figure on this data.
- **Postings, not the hash set, are the larger term.** In a separate micro-measure (uniform draws), 10.24M rows spread over 205k–1.02M codes take:

  | | 205k codes | 1.02M codes |
  |---|---:|---:|
  | one bitmap per code | 592 MB | 647 MB |
  | union set | 17 MB | 103 MB |
  | code-map table | 4 MB | 45 MB |

  A code whose rows are spread over the segment pays one Roaring container per 64k-row range. So the postings cost about 60 bytes per row for any field with many values, whatever its distinct count. A 12-value field costs 1.5 bytes per row.
- **The recorded segment size target conflicts with this memory profile.** decisions.md and design §8.3 set a 256 MB–2 GB merged-segment target. At 21 bytes per row that is 12–100M rows, so 1–8 GB of transient with today's writer.
- **More segments cost only group-bys over many groups.** On the query bench's synthetic SIEM rows (a copy that flushes every batch, so nothing stays buffered), 3.2M rows as 64 segments × 50k against 8 × 400k, medians of 7:

  | query | 64 × 50k | 8 × 400k |
  |---|---:|---:|
  | eq dict (host), all | 665 ms | 780 ms |
  | eq dict, desc, limit 100 | 1.03 ms | 1.58 ms |
  | true, desc, limit 100 | 0.26 ms | 0.71 ms |
  | contains plain (message) | 1.19 s | 1.36 s |
  | materialize everything | 2.66 s | 2.91 s |
  | agg: count by host (dict) | 386 ms | 350 ms |
  | **agg: sum bytes by src (ip), 65k groups** | **2.38 s** | **1.14 s** |

  - Filters, scans and pages were as fast or faster on more, smaller segments.
  - A group-by over many groups was **2× slower**: each segment builds its own group table, and the tables are merged afterwards.
  - Spike 07 had found the reverse risk: one very large segment doubles selective-page cost.
  - Both layouts are smaller than a 2M cap would give (1–2M-row segments against up to 10M), but the 8× ratio in segment count is the same.

## Capped run (after implementation)

The *p* = 10 % run again (20,000-row flushes, 512 flushes, 10.24M rows), with `compaction_max_rows: Some(2_000_000)`, at commit `e44b990`:

| flush | merges | largest output | peak |
|---|---:|---:|---:|
| 8 | 1 | 160k | 21.1 MB |
| 64 | 2 | 1.28M | 103.8 MB |
| 128 | 2 | 1.28M | 127.3 MB |
| 256 | 2 | 1.28M | 135.9 MB |
| 384 | 2 | 1.28M | 147.3 MB |
| 512 | 2 | 1.28M | 148.6 MB |

- **No 10.24M-row merge.** The 1.28M-row level-2 segments are full (over 1M rows, half the cap), so the uncapped run's 810 MB level-3 merge never happens.
- **The peak levels off at about 149 MB.** Each level-2 merge holds more distinct `dp.value`s than the one before, as the uniform reuse draws spread over a larger pool, and that converges. Uncapped, the same merges cost the same, but the level-3 merge then reached 810 MB.
- **8 segments at the end** (8 × 1.28M rows), against 1 uncapped.

## Options

### 1. Cap the compaction output (recommended now)

A new `Options::compaction_max_rows: Option<u64>` (named like `compaction_fanout`). It caps merge outputs; a flush can still be larger. `compaction_pick(segments, fanout, max_rows)`:

- A segment is **full** when its level is `MAX_LEVEL` or, with a cap, when `rows > cap / 2`. Full segments are never merge inputs.
- For each (day, level) with at least `fanout` non-full segments: take the oldest ones while the summed rows stay ≤ cap, at most `fanout`. Every non-full segment has ≤ cap / 2 rows, so at least two always fit. A short group is merged anyway rather than left to pile up at its level. The output goes to level + 1, as today.
- `None` keeps today's behaviour exactly. Each merge removes at least one segment, so the `maintain` loop still ends.

Bounds:

- **Merge transient ≤ a fixed ~10–20 MB + cap × ~120 bytes** on the data above (measured up to 116 bytes per row on 1.28M-row merges), whatever the day's volume. Small merges cost more per row (132 bytes per row at 160k rows), mostly the fixed part (compression context, buffers). The same cap bounds what one query decodes per segment.
- **Segments per day ≤ 2 × day rows / cap + (fanout − 1) × MAX_LEVEL**, for caps up to 2 × 512 flushes' rows. At 100M rows a day and a 2M cap, that is ≤ 121 files (≤ 71 at 4M). With a larger cap, level-3 segments of 512 flushes set the count, as without a cap.
- **No format or manifest change, no rewrite of existing data.** Lowering the cap leaves today's big level-3 segments as they are (full). Raising it makes smaller segments eligible again. Readers are unaffected.
- **Write amplification unchanged or lower**: a row is still rewritten at most `MAX_LEVEL` times.

Costs:

- More segments per busy day: more mapped files and per-segment planning per query. The query bench shows little per-row cost; very many-day stores multiply it.
- Memory still grows with the cap. The cap is a budget knob, not a structural fix.
- A cap below 2 flushes' rows stops all merging: every flush is already full. Between 2 and 4 flushes, only level-0 merges happen, once.
- The decisions row "Segment limits" (256 MB–2 GB target) is amended to point at the compaction-memory decisions.

Size: about 60–100 lines in `retention.rs` and `store.rs`, unit tests on `compaction_pick`, a store test, a CHANGELOG entry (adding a public `Options` field breaks struct literals, as the block cache's field did), and the decisions and §8.3 updates. Then rerun this harness to show the peak flat past the cap.

### 2. Keep large segments, merge without whole-segment structures

Three independent pieces:

- **2a. Postings built after the rows, by code range.** Postings follow from the code columns already written. In `finish`, for each dictionary field:
  - read its code blocks back chunk by chunk;
  - collect the rows of codes [a, b) within a fixed budget;
  - serialize those bitmaps in code order into a **streaming** zstd frame (running CRC32 and raw length), then repeat for the next range.

  The format is unchanged: the block's frame, length and CRC are the same, and a raw postings block over 4 GiB becomes an error. Cost: one extra decompression of the field's column per range. This removes the largest term.
- **2b. Dictionary without the union.**
  - The output dictionary comes from a k-way merge of the inputs' sorted dictionaries (they share `Dict::sort`'s order), streamed into the dictionary block.
  - The plain-or-dictionary choice comes from a first counting pass over the same merge.
  - Each input gets a remap table (input code → output code, 4 bytes per input entry).
  - This needs a **compaction-specific merge over code columns**. Today `Merge` yields materialized `Record`s from `SegmentScan` and the writer looks strings up in its map, and overflow packing runs on records.
- **2c. Readers.** Without per-code or per-range postings reads (a format change), the first query on a large segment decodes and holds the same dictionary and postings the merge no longer does.

What remains growing: remap tables (4 bytes × input distinct), the chunk directory, the input footers.

Costs: several hundred lines, a new streaming block writer, a second merge path to keep identical to the first (oracle and golden tests), crash-test points, and 2c as its own format change. **Without 2c, option 2 moves the memory from `maintain` to the first query.**

### Rejected

- **Skip a group over the cap (the handoff's literal option 1).** The level below piles up: every 8-segment group stays over the cap. That gives up to day rows × fanout / cap segments per day (400 at 100M rows and a 2M cap) instead of about 2 × day rows / cap.
- **Decide plain or dictionary from summed input dictionary sizes only.** It overestimates the union, so it can flip fields to plain and change query behaviour (no zone maps, no postings). It also saves only the smaller term.

## Recommendation

1. **Option 1 now, opt-in (default `None`).** usiemd (homelab SIEM, `Store` + `maintain` through usiem-query) keeps today's layout, so group-bys over many groups such as `stats by src_ip` do not slow down. terrario-server is unaffected either way: `SealedWriter` and `ReadOnlyStore` never compact. atisbo sets its own budget: budget about 120 bytes per row of cap on the heaviest data here (2M rows: ~240 MB at most; measured 149 MB with 20k-row flushes, below).
2. **2a later, only if larger segments are wanted.** It is self-contained and removes the biggest term with no format change.
3. **2b and 2c only together**, and only if the 256 MB–2 GB target is still wanted.

## Decided (2026-12-17)

- Default cap: `None` (opt-in), after the group-by measurement.
- Rows only, no bytes cap: rows track the transient, compressed bytes do not.
