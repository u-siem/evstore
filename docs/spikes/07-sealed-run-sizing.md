# Spike 07: chunk size, zstd level and flush size for a sealed sandbox run

- **Date**: 2026-12-12
- **Code**: a scratch harness over the public API (`SealedWriter`, `Store::search`), at commit `26166e8` (format v3)
- **Machine**: Intel Xeon E5-2696 v4 (archolos), Linux, **tmpfs** (no disk I/O in these numbers), release build, one thread, host load 15–95 from other work
- **Data**: one real terrario-server sandbox run (al-khaser), 524,875 events, about 312 bytes of JSON each, in terrario's mapping: `ts` = seq; `kind`, `name`, `thread` dictionary strings; `pid`, `tid`, `vtime`, `role`, `parent`, `pair`, `kids` integers; `json` a plain string
- **Question**: which `chunk_rows`, `zstd_level` and `flush_bytes` should a sealed, never-compacted, read-many store use?

## Method

Each configuration is written with `SealedWriter` (store time, best of two runs) and then read with the queries the run viewer issues. Latencies are medians:

- **get**: one event by seq (time range of one, limit 1);
- **page**: 100 events from a random seq;
- **next page**: the following 9 pages of a timeline;
- **syscall** and **file.open**: 100 events of a frequent (87 %) and a rare (0.3 %) kind;
- **thread**: 100 top-level events of one thread (`thread` and `parent` filter);
- **whole**: every event, no limit.

## Results

| chunk rows | zstd | flush MiB | segments | B/event | store s | get ms | page ms | next page ms | syscall page ms | file.open page ms | thread page ms | whole s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 512 | 3 | 128 | 4 | 21.37 | 1.39 | **0.14** | **0.24** | **0.22** | **0.33** | 5.41 | **0.38** | 0.65 |
| **1,024** | 3 | 128 | 4 | 17.44 | 1.36 | 0.24 | 0.33 | 0.33 | 0.39 | 5.44 | 0.47 | 0.63 |
| 2,048 | 3 | 128 | 4 | 15.73 | 1.47 | 0.41 | 0.55 | 0.50 | 0.49 | 5.62 | 0.73 | 0.61 |
| 4,096 | 3 | 128 | 4 | 14.87 | 1.34 | 0.79 | 0.86 | 0.82 | 0.90 | 6.09 | 1.05 | **0.54** |
| **1,024** | **1** | 128 | 4 | 16.66 | **1.25** | 0.22 | 0.36 | 0.33 | 0.34 | 5.49 | 0.42 | 0.67 |
| 1,024 | 9 | 128 | 4 | 14.11 | 2.69 | 0.20 | 0.31 | 0.29 | 0.34 | **4.80** | 0.40 | 0.59 |
| 2,048 | 1 | 128 | 4 | 14.79 | 1.27 | 0.41 | 0.51 | 0.47 | 0.46 | 5.43 | 0.57 | 0.58 |
| 2,048 | 9 | 128 | 4 | **12.39** | 2.55 | 0.36 | 0.47 | 0.44 | 0.43 | 4.89 | 0.56 | 0.55 |
| 1,024 | 3 | 32 | 13 | 17.65 | 1.44 | 0.22 | 0.33 | 0.30 | 0.32 | 5.29 | 0.41 | 0.60 |
| 1,024 | 3 | 512 | 1 | 17.28 | 1.36 | 0.22 | 0.35 | 0.34 | 0.79 | 6.11 | 0.85 | 0.65 |

Differences under about 10 % are within the noise of this host.

## Findings

- **Chunk size is the read-versus-disk dial.** Point reads and pages scale with the chunk: each doubling roughly doubles `get` and adds about 60 % to a page, and saves 10–20 % of disk. 1,024 rows stays the balance for an interactive viewer: 512 rows buys 0.1 ms per read for 23 % more disk.
- **zstd level 1 beats 3 on this data**: 4.5 % smaller and 8 % faster to write, with the same reads. Small JSON blocks seem to gain little from level 3's longer matching.
- **Level 9 is the disk option**: 19 % smaller than level 3 and slightly faster to read (less to decompress), for twice the store time (+1.3 s per 525k events).
- **Very large segments slow selective pages.** With one 512 MiB segment, a page of one kind or of one thread takes about twice as long. A query plans the whole first segment it reaches, building candidate bitmaps over all of its rows, and one segment means all 525k rows. 32 and 128 MiB are equivalent; 128 MiB keeps the segment count (and the files a reader maps) four times lower.
- **Rare terms are bound by how scattered they are**: 1,488 `file.open` events over most chunks cost about 5 ms per page at every chunk size. Only the block cache (repeat views) or smaller chunks help much.

## Recommendation for terrario-server (S14-13)

- `chunk_rows: 1024` (unchanged);
- **`zstd_level: 1`** (was the default 3): smaller and faster with the same reads;
- `flush_bytes: 128 << 20` (unchanged);
- for disk-bound deployments, `zstd_level: 9` saves another 15 % of disk for about 1.3 s more store time per 525k events.

The crate's defaults (4,096-row chunks, level 3, 8 MiB flushes, level 9 at compaction) are tuned for the streaming SIEM profile and are not changed by this spike. On the synthetic SIEM store of `benches/query.rs` (420k records, 4,096-row chunks, flush and compaction both at the tested level), level 1 against 3 was 1.8 % smaller and about 15 % faster to build, but 1–7 % slower on most query shapes. Not better on every axis, so the default stays at 3.
