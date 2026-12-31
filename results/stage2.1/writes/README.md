# Stage 2.1 · Adding steps while queries run

## Append speed

With both programs syncing to disk and neither maintaining a word index, tracestore won at 100 and 1,000 steps per batch. ClickHouse won at 10,000 and 50,000. With per-insert sync off and no word index, ClickHouse won at every size.

Each cell gives **steps/s and MB/s**. Divide total steps or uncompressed bytes by total seconds for that group. One MB is 1,000,000 bytes. The input size is the sum of ClickHouse `byteSize(*)` over all fields. The batches have different text lengths. Compare programs within a row.

| Steps × batches | tracestore | ClickHouse | ClickHouse, sync off | ClickHouse, word index | ClickHouse, word index and sync off |
|---|---:|---:|---:|---:|---:|
| 100 × 20 | 528 / 96.3 | 397 / 72.4 | 761 / 138.6 | 112 / 20.4 | 363 / 66.1 |
| 1,000 × 20 | 2,459 / 169.3 | 1,353 / 93.1 | 4,117 / 283.3 | 994 / 68.4 | 1,241 / 85.4 |
| 10,000 × 5 | 8,476 / 285.2 | 9,098 / 306.1 | 11,232 / 377.9 | 2,890 / 97.2 | 3,084 / 103.8 |
| 50,000 × 1 | 8,126 / 329.2 | 8,445 / 342.2 | 12,210 / 494.7 | 2,654 / 107.5 | 2,773 / 112.3 |

Each design started with the first 500,278 Exgentic steps and added the same 122,000 steps in time order. We checked the ordered pairs of run and step IDs against the source after each group. This includes both ClickHouse tables. The 50,000-step result is a single observation. Peak resident memory for the tracestore append process reached 733,241,344 bytes. An append sorts the batch in memory. We did not test larger batches.

- Tracestore starts a process for each file. The time includes startup, reading Parquet, checking existing keys, writing the new part and publishing the list. This build has no word index. It does no background merges.
- ClickHouse runs as a server. We read the file into the client before timing the local HTTP upload and wait for the insert to finish. A materialized view copies eight fields into the time table on each insert. The full table is sorted by run. Automatic merges can overlap inserts. We did not ask ClickHouse to detect repeats in these unique batches.
- Tracestore syncs part files, directories and the new list before acknowledging the write. ClickHouse uses `fsync_after_insert=1` and `fsync_part_directory=1` on both tables unless marked off, when both are 0. These settings do not guarantee the same behavior after a power failure or an error between the two tables.

[Input sizes](batches.tsv) · [All writes](append.tsv) · [Commands and test setup](../../../study/stage2.1/writes/README.md)

## What a reader sees

A part holds a batch sorted by run, start time and step ID. A run can continue in later parts. An identical `(trace_id, span_id)` with identical fields is skipped. Any conflicting value rejects the entire batch. A retry after a lost reply cannot add the same step twice.

Writers take a file lock before reading and changing the list. A merge holds a separate lock while building a part. It takes the writer lock and reads the latest list again before replacing only the parts it merged. A single rename publishes the new `store.json`.

Each request holds a shared lock on each part's `steps.parquet` and checks the list again after taking the locks. A merge or append may reclaim an unlisted part only when no writer is building it and it can take an exclusive lock. Otherwise a later write tries again. An idle server can keep the old files until its next request or shutdown. This requires local file locks, atomic rename and directory sync. Use readers that follow this protocol when writing to an older store.
