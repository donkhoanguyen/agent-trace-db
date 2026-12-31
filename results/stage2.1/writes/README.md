# Stage 2.1 · Adding steps while queries run

An append now merges small parts by itself. This page starts with that test. The sections under [First version](#first-version-merging-only-on-request) come from the version that merged only on request. We kept those numbers for comparison.

## Automatic merges

**After 126 small batches, reading a full run took 10.84 ms. Without merges it took 169.60 ms.** The cost is in the append: the one that started the longest chain of merges took 3.75 s. In the test with constant writes, ClickHouse still answered all three questions faster.

### The rule

We group parts by their number of steps: 625 to 3,124, then 3,125 to 15,624, and so on. Each group covers sizes five times larger than the one before. When a group has five parts, `append` merges them into one part for the next group. The first build has 500,278 steps. It is rewritten only when its own group has five parts, so small batches do not rewrite it.

- `append` publishes the new steps first. Then it merges. If the merge fails, the command gives a warning and the append still succeeds.
- The command waits for its merges. Other writers can add steps while a merge builds its part. If another merge is running, the command waits for that one too.
- `append --no-auto-merge` turns this off. `compact` still works.
- Automatic merges work only on local stores with the usual columns, like `append` itself.

After an append and its merges, each group has at most four parts. With batches of 1,000 steps, the store reached 13 parts just before the longest chain. Then it had 2.

### Query time

This repeats the test in [Query time as the store grows](#query-time-as-the-store-grows). Each time cell shows **on request / automatic / ClickHouse in the new run**, in median milliseconds. The parts column shows on request / automatic.

| Batches added | Parts | List steps | Full run | Five minutes | By model | Top sessions |
|---:|---:|---:|---:|---:|---:|---:|
| 5 | 6 / 2 | 7.49 / 5.46 / 6.01 | 13.85 / 9.72 / 12.87 | 6.45 / 5.03 / 4.72 | 34.13 / 30.84 / 21.23 | 22.20 / 20.63 / 14.86 |
| 10 | 11 / 3 | 10.08 / 6.17 / 6.27 | 18.11 / 10.95 / 12.25 | 8.12 / 5.66 / 4.98 | 40.38 / 32.30 / 22.43 | 23.34 / 19.98 / 15.32 |
| 25 | 26 / 2 | 18.52 / 5.53 / 6.13 | 35.03 / 9.84 / 12.27 | 12.56 / 5.15 / 4.86 | 48.96 / 31.91 / 22.28 | 27.75 / 20.22 / 16.82 |
| 50 | 51 / 3 | 32.12 / 6.15 / 6.60 | 65.01 / 10.58 / 12.83 | 21.70 / 5.57 / 4.99 | 62.87 / 32.70 / 22.27 | 38.39 / 20.24 / 16.78 |
| 100 | 101 / 5 | 64.09 / 7.05 / 6.74 | 133.93 / 12.77 / 13.36 | 42.74 / 5.84 / 4.86 | 103.74 / 35.48 / 24.46 | 58.29 / 22.05 / 16.95 |
| 126 | 127 / 3 | 84.68 / 6.30 / 6.32 | 169.60 / 10.84 / 12.77 | 54.26 / 5.24 / 4.29 | 124.59 / 37.33 / 25.07 | 69.00 / 25.32 / 17.76 |

At these stops, ClickHouse was faster for the five-minute question, the totals by model and the top sessions. Our store was faster for full runs. All 750 pairs of timed answers matched byte for byte, and so did the warm-ups.

We did not time queries at 13 parts, the largest number. In the first version, 11 parts gave 18.11 ms for a full run. So expect times to go up and down between merges.

The two tracestore columns come from different builds. The new build also has the S3 and column layout code. Small differences may come from that or from the machine.

### Cost for the append

These are the 126 appends of 1,000 steps from the same test.

| Merges in one append | Appends | Median s | Slowest s |
|---:|---:|---:|---:|
| 0 | 101 | 0.2640 | 4.0380 |
| 1 | 20 | 0.4220 | 0.7924 |
| 2 | 4 | 1.1357 | 1.2606 |
| 3 | 1 | 3.7509 | 3.7509 |

The slowest append had no merge. It was the first one in the test. We did not find out why it was slow, and we kept it. The first append in the older run took 0.8055 s.

All 126 appends together took 51.5 s. In the first version they took 47.6 s, plus 4.2 s for one merge at the end. So the total was about the same. ClickHouse took 82.6 s in the new run. It also maintains a word index, which our store does not have here.

### Queries during writes

This repeats the test in [Queries during writes](#queries-during-writes). One batch of 1,000 steps arrives each second. Each cell shows **median / 95th percentile** in milliseconds.

| Question | On request | Automatic | ClickHouse, new run |
|---|---:|---:|---:|
| List steps | 10.02 / 17.69 | 7.65 / 10.86 | 6.46 / 9.61 |
| Full run | 18.98 / 32.70 | 14.90 / 20.73 | 13.83 / 19.78 |
| Five minutes | 8.25 / 12.66 | 6.79 / 8.86 | 5.09 / 6.07 |

ClickHouse was faster for all three. Our slowest answer took 138.02 ms and ClickHouse's took 32.75 ms. The median append took 0.2813 s and the slowest 1.2632 s. ClickHouse's median insert took 0.5479 s and the slowest 3.0148 s, again with its word index. All 22,603 timed answers matched the expected bytes.

This test stops at 100 batches. The longest chain of merges came at batch 125, so this test does not include it.

### Safety

- After 126 batches and 31 automatic merges, all fields of all 626,278 steps matched the Iceberg snapshot.
- We killed an append twice during its automatic merge: at the rename of the merged part, and at the rename of the new list. Both times all 505,278 steps were there. Sending the same batch again added nothing and finished the merge. [Raw data](auto/interrupt.tsv)
- The Rust tests run 24 appends at the same time, keep one reader open through six merges, compare the result with a fresh build and make a merge fail.

Killing a process does not test a power cut.

### An idea that did not help

We wanted a query for one run to skip the parts that cannot contain it. The smallest and largest run ID of each part could show that. We checked six runs at each of eight stops. The range did not rule out a single part, because each part covers almost the whole range of run IDs. We left this out.

[Query times](auto/parts.tsv) · [Appends](auto/grow.tsv) · [Run ID ranges](auto/bounds.tsv) · [Live queries](auto/live.tsv) · [Live appends](auto/live_writes.tsv) · [Full merge](auto/merge.tsv)

# First version: merging only on request

## Append speed

With both programs syncing to disk and neither maintaining a word index, tracestore won at 100 and 1,000 steps per batch. ClickHouse won at 10,000 and 50,000. With per-insert sync off and no word index, ClickHouse won at every size.

Each cell gives **steps/s and MB/s**. Divide total steps or uncompressed bytes by total seconds for that group. One MB is 1,000,000 bytes. The input size is the sum of ClickHouse `byteSize(*)` over all fields. The batches have different text lengths. Compare programs within a row.

| Steps × batches | tracestore | ClickHouse | ClickHouse, sync off | ClickHouse, word index | ClickHouse, with word index, sync off |
|---|---:|---:|---:|---:|---:|
| 100 × 20 | 500 / 91.2 | 397 / 72.4 | 761 / 138.6 | 112 / 20.4 | 363 / 66.1 |
| 1,000 × 20 | 2,408 / 165.7 | 1,353 / 93.1 | 4,117 / 283.3 | 994 / 68.4 | 1,241 / 85.4 |
| 10,000 × 5 | 8,415 / 283.1 | 9,098 / 306.1 | 11,232 / 377.9 | 2,890 / 97.2 | 3,084 / 103.8 |
| 50,000 × 1 | 7,625 / 308.9 | 8,445 / 342.2 | 12,210 / 494.7 | 2,654 / 107.5 | 2,773 / 112.3 |

One slow insert changed the 1,000-step comparison. Without a word index and with sync on, the median ClickHouse insert took 0.3550 s versus 0.4080 s for tracestore. One of the 20 ClickHouse inserts took 7.6055 s. The indexed 100-step test also included a 9.8323 s insert. We kept both in the totals. These are single sequences on a shared machine, so small differences need more runs.

The tracestore timings come from a separate run after rebuilding the binary. Each design started with the first 500,278 Exgentic steps and added the same 122,000 steps in time order. We checked the ordered pairs of run and step IDs against the source after each group. This includes both ClickHouse tables. The 50,000-step result is a single observation. Peak resident memory for the tracestore append process reached 731,877,376 bytes. An append sorts the batch in memory. We did not test larger batches.

- Tracestore starts a process for each file. The time includes startup, reading Parquet, checking existing keys, writing the new part and publishing the list. This build has no word index. It does no background merges.
- ClickHouse runs as a server. We read the file into the client before timing the local HTTP upload and wait for the insert to finish. A materialized view copies eight fields into the time table on each insert. The full table is sorted by run. Automatic merges can overlap inserts. We did not ask ClickHouse to detect repeats in these unique batches.
- Tracestore syncs part files, directories and the new list before acknowledging the write. ClickHouse uses `fsync_after_insert=1` and `fsync_part_directory=1` on both tables unless marked off, when both are 0. These settings do not guarantee the same behavior after a power failure or an error between the two tables.

[Input sizes](batches.tsv) · [All writes](append.tsv) · [Commands and test setup](../../../study/stage2.1/writes/README.md)

## What a reader sees

A part holds a batch sorted by run, start time and step ID. A run can continue in later parts. An identical `(trace_id, span_id)` with identical fields is skipped. Any conflicting value rejects the entire batch. A retry after a lost reply cannot add the same step twice.

Writers take a file lock before reading and changing the list. A merge holds a separate lock while building a part. It takes the writer lock and reads the latest list again before replacing only the parts it merged. A single rename publishes the new `store.json`.

Each request holds a shared lock on each part's `steps.parquet` and checks the list again after taking the locks. A merge or append may reclaim an unlisted part only when no writer is building it and it can take an exclusive lock. Otherwise a later write tries again. An idle server can keep the old files until its next request or shutdown. This requires local file locks, atomic rename and directory sync. Use readers that follow this protocol when writing to an older store.

## Query time as the store grows

**Merge small parts regularly.** Reading a full run slowed from 9.08 ms with one part to 169.60 ms with 127. Merging only the small parts brought it back to 11.63 ms on exactly the same data. Each query plans one scan per part in [Union::scan](../../../store/src/union.rs). ClickHouse merges automatically. This version of tracestore needed an explicit `compact`.

Each cell shows **tracestore / ClickHouse** in milliseconds to the last byte, with warm processes and files. We discarded one warm-up and took the median of five repeats. For run queries we pooled the 15 times for three runs completed before the first append, one from each third by step count. The [raw measurements](parts.tsv) also include three later runs (items 3–5) that can be empty early on. All 900 pairs of answers including warm-ups matched byte for byte.

| Tracestore parts | List steps | Full run | Five minutes | By model | Top sessions |
|---:|---:|---:|---:|---:|---:|
| 1 | 5.27 / 4.99 | 9.08 / 12.37 | 4.63 / 5.02 | 33.71 / 20.32 | 19.02 / 14.27 |
| 2 | 5.54 / 5.47 | 9.98 / 11.57 | 5.08 / 4.79 | 32.94 / 21.54 | 20.70 / 14.75 |
| 6 | 7.49 / 6.21 | 13.85 / 12.25 | 6.45 / 5.03 | 34.13 / 21.60 | 22.20 / 15.10 |
| 11 | 10.08 / 6.24 | 18.11 / 12.35 | 8.12 / 5.10 | 40.38 / 21.83 | 23.34 / 14.68 |
| 26 | 18.52 / 6.36 | 35.03 / 13.45 | 12.56 / 5.03 | 48.96 / 22.04 | 27.75 / 15.31 |
| 51 | 32.12 / 6.38 | 65.01 / 12.78 | 21.70 / 4.97 | 62.87 / 23.20 | 38.39 / 17.57 |
| 101 | 64.09 / 6.74 | 133.93 / 16.11 | 42.74 / 5.03 | 103.74 / 24.19 | 58.29 / 16.95 |
| 127 | 84.68 / 6.67 | 169.60 / 13.87 | 54.26 / 5.20 | 124.59 / 25.18 | 69.00 / 20.47 |
| 2 after small merge | 5.91 / 6.23 | 11.63 / 14.65 | 5.24 / 4.83 | 37.98 / 23.08 | 21.70 / 18.65 |
| 1 after full merge | 5.79 / 5.13 | 9.15 / 11.27 | 5.42 / 5.11 | 39.09 / 25.90 | 22.99 / 16.83 |

The first eight rows grow by 1,000 steps per additional part. Both data volume and part count change. The final three rows all use 626,278 steps. ClickHouse used the indexed split tables with sync on. It still answered both aggregate queries faster after the full merge.

## Compaction and temporary space

We checked every field against the full Iceberg snapshot before and after merging all parts. Both checks passed for all 626,278 steps. The small merge and full merge each started from the same 127 parts.

| Operation | Seconds | Before MB | Extra MB at sampled peak | After MB |
|---|---:|---:|---:|---:|
| Merge 126 parts below 50 MB | 4.2243 | 415.91 | 57.90 | 363.76 |
| Merge all 127 with a reader open | 18.6539 | 415.91 | 362.83 | 778.68 |
| After reader refresh and cleanup | — | 778.68 | — | 362.84 |
| ClickHouse, force both tables to merge | 55.9727 | 4,428.82 | 1,313.28 | 1,313.27 active |

We added file lengths every 50 ms. A short peak can be missed. The full merge needed room for both copies. After the reader used the new list, a second `compact` removed the old parts without rebuilding. ClickHouse already had automatic merges during the load. Its two tables had 12 active parts totaling 1,321,142,509 bytes at the last insert. The directory size before `OPTIMIZE TABLE ... FINAL` also includes old files awaiting deletion. The last column for ClickHouse counts only active files. Its merge includes the word index, so the times measure different amounts of work.

[Each 1,000-step insert](grow.tsv) · [Merge times and bytes](merge.tsv)

## Queries during writes

One client repeated three completed runs and one fixed five-minute window for 20 seconds with no writes. Then a writer aimed to add 1,000 steps each second for 100 batches. Tracestore started a merge below 50 MB after each 20 batches. ClickHouse used the indexed split tables with sync on and automatic merges. The data grew during the test, so the change includes both more data and competition for resources.

All 20,545 timed answers matched the expected bytes. A separate count after each round advanced only by whole batches, never backwards. Both programs reached 600,278 steps. We also compared the full question set after the writes.

Each cell shows **median / 95th percentile** in milliseconds. The 95th percentile is the observation at rank `ceil(0.95 × count)` in ascending order. Run times pool the three runs.

| Question | tracestore idle | tracestore writing | ClickHouse idle | ClickHouse writing |
|---|---:|---:|---:|---:|
| List steps | 4.71 / 5.04 | 10.02 / 17.69 | 4.56 / 5.07 | 6.47 / 9.49 |
| Full run | 8.15 / 11.07 | 18.98 / 32.70 | 10.12 / 13.21 | 13.86 / 19.76 |
| Five minutes | 4.55 / 4.91 | 8.25 / 12.66 | 4.89 / 5.24 | 5.11 / 6.29 |

ClickHouse answered all three questions faster during writes. Tracestore spent less time on the inserts. Its median was 0.2621 s and one took over a second. ClickHouse's median was 0.5523 s and 15 took over a second. Both caught up before the last scheduled insert. This test covers one reader and one writer. It does not measure searches or sustained load over hours.

[Query times](live.tsv) · [Write times](live_writes.tsv)

## Interrupted writes

We sent SIGKILL at selected system calls with [the test script](../../../study/stage2.1/writes/bench.py). Both the steps and summary counts agreed after every stop.

- Of 24 killed appends, 22 left 500,278 steps and two left 501,278. Every retry ended with 501,278.
- All 39 killed merges left 502,278 steps. The retry preserved that count.

These [63 stops](kill.tsv) check process death and retry. They do not simulate a power cut or check every possible point in a write. The [Rust tests](../../../store/tests/writes.rs) also compare content with a fresh build, keep a query open through a merge, race 12 appends with four merges and stop writers at varying times.

The next comparison should include the same word index on both sides. Repeat the slow inserts and measure longer loads with several readers.
