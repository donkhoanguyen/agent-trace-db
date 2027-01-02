# Building our own trace store

> This page describes the first version. [Stage 2.1](stage-2.1.md) has the current program and results.

**Our store is smaller than ClickHouse's own tables and opens small runs slightly faster. ClickHouse is faster for large runs, model and session summaries, and word searches.** This version gave us no reason to replace ClickHouse, but it showed us which parts to fix.

[Stage 1](stage-1.md) and [Stage 1.5](stage-1.5.md) found the best ClickHouse design for our questions. In Stage 2 we built a first version of our own database in Rust and asked both programs the same questions. The [results](../results/stage2/README.md) list every time and limit.

## What we built

A trace is the record of one agent run. A span is one step in that run, such as a model call.

`tracestore` is a command-line program. It uses Apache DataFusion, a library that runs SQL. It reads an Iceberg snapshot, which is a fixed list of Parquet data files. It then writes its own store:

| File | What it holds | Size |
|---|---|---:|
| `steps.parquet` | Every field of every step, sorted by run | 190 MB |
| `pieces.parquet` | Each different input message, once per run | 162 MB |
| `summary.parquet` | Eight short fields, sorted by time | 11 MB |
| `store.json` | The source snapshot and the expected totals | 355 bytes |

An agent often sends the whole conversation again with its next request. We cut each input between its messages. We save a message the first time it appears in a run. Each step then keeps a list of message numbers. The steps use a message or closing bracket 13.2 million times, but the store saves only 501,172 pieces of text.

When a query asks for an input, `tracestore` reads the pieces and joins them. The result is the original text, byte for byte. A query that does not need the inputs never reads that file.

## What we found

**Saving messages once made the store 19% smaller.** To measure this, we built a second store with the same settings that keeps every input whole. It uses 446 MB. The shared store uses 363 MB.

Sharing messages does not explain the whole gap to ClickHouse. ClickHouse's two tables use 1.31 GB, or 1.07 GB without the word index. The plain Iceberg copy of the same steps already uses 402 MB. Most of the gap comes from the file format and how it groups and compresses the data. We did not test which of these matters most.

**Our store opened 8 of 15 runs faster.** It was 1.4 to 4 ms faster on those runs. Each answer was smaller than 0.7 MB. ClickHouse won on all 7 answers of 1.2 MB or more. For the largest answer, 271 MB, ClickHouse took 278 ms and our store took 1,222 ms.

Part of that gap is the way the programs send an answer. ClickHouse uses local HTTP. Our store writes text to a pipe. Running the same query without sending the answer took 108 ms in ClickHouse and 171 ms in our store. So ClickHouse was still faster, but by much less.

**Word searches need work.** Our store has no word index. We tested one common word and one rare word:

| Search | ClickHouse | ClickHouse without its word index | Our store |
|---|---:|---:|---:|
| Newest 20 steps with `error` | 13.1 ms | 57.5 ms | 606.0 ms |
| All 12 steps with `walrus` | 6.6 ms | 4,369.6 ms | 3,335.8 ms |

With `error`, ClickHouse can stop early because newer matches fill the list of 20. With `walrus`, it cannot. Without the word index, our store then finished first.

Sharing messages does not always help a search. It made the `error` search faster than in the store with whole inputs (606 and 2,598 ms). It made the `walrus` search slower (3,336 and 2,708 ms).

## A problem that gave wrong answers

ClickHouse wrote UTC times to its Parquet files, but its Iceberg description said the times had no zone. The iceberg-rust library handled this in two unsafe ways:

- It treated the time columns as missing. For the required start time, it stopped with an error. For an optional column such as the end time, its code fills in empty values.
- After we corrected the type, it skipped every file when a query filtered by time. One five-minute period returned 0 steps. The correct count was 1,336.

`tracestore` now checks the data files when it opens a snapshot. If they all use UTC, it corrects the type in memory. DataFusion then applies the time filter. The source files do not change. This means that iceberg-rust cannot skip files by time in our test.

We found this because the test compares the answers from every design before it accepts a time.

## Try it

To try the store with a small sample, follow the [main README](../README.md#try-150-real-sessions). The steps below use the full data.

First load the [full Exgentic data](clickhouse-guide.md#load-the-full-data). Then make the [Iceberg copy](../study/iceberg/README.md#copy-the-full-exgentic-tables). Building the store took about 75 seconds on our machine.

```sh
cargo build --release --locked -p tracestore
S=.local/input/iceberg/iceberg_trace/metadata/v2.metadata.json
T="target/release/tracestore --store .local/input/store"
$T build --from $S
$T verify --from $S
$T trace d35ef400ff7ca6e2943c4f34e9040e21
$T stats --by model
$T sessions --limit 5
$T window '2026-01-28 14:58:00' '2026-01-28 15:03:00'
$T search walrus
$T sql 'SELECT count(*) FROM spans'
```

`build` never replaces a store. To build again, choose a new folder. `verify` rebuilds every step and compares every field with the snapshot. Add `--full` to `trace` to include the messages.

To build the store with whole inputs, add `--whole-inputs` to `build` and use another folder. To repeat the timings, follow the [test instructions](../study/stage2/README.md).

## How much confidence should we have?

We ran 2,436 timed queries. All designs gave the same answers, byte for byte. In both stores, `verify` matched every field of all 626,278 steps with the snapshot.

These limits matter:

- We tested one data set on one machine, with local files, warm caches and one query at a time.
- We timed 15 runs. Only three are from the group of largest runs. Each search used one word.
- The store cannot add steps. A new snapshot needs a new build.
- We did not test S3, several users or data that arrives during a query.
- The two programs send answers in different ways. Treat differences below one millisecond as equal.
- We did not measure ClickHouse's memory. Do not compare it with the memory figures for `tracestore`.

## What came next

This version left four jobs: search the saved messages directly, send large answers faster, add a word index and accept new steps. [Stage 2.1](stage-2.1.md) did all four.
