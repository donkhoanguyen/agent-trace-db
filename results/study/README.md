# Which way should you sort an agent's steps?

**Group steps by run if you often read a whole run.** This was faster for all 15 runs we tested. Sort by time if you mostly need totals for a short period. Our five-minute summary took 4.2 ms in time order and 13.0 ms in run order.

## How long did it take to read a run?

The [first experiment](../exgentic/README.md) tested one run. This time we chose 15 from 626,278 steps in Exgentic. We sorted runs by step count and split the list into four equal groups. We picked three from each group and added the three largest runs separately.

The table uses ClickHouse terms. A trace is one run. A span is one step. A projection is an extra index that tells ClickHouse where to find each run. We returned all stored text and took the middle time (median) for each run. Each row below shows the median across the runs in that group.

| Trace size | Sorted by time | Time + projection | Sorted by trace |
|---|---:|---:|---:|
| All 15 traces | 40.1 ms | 32.2 ms | **10.4 ms** |
| 10 to 19 spans | 20.9 ms | 14.8 ms | **9.8 ms** |
| 77 to 154 spans | 83.1 ms | 78.0 ms | **11.7 ms** |
| 805 to 1,214 spans | 626.6 ms | 618.2 ms | **111.4 ms** |

Grouping steps by run made lookups 1.8 to 9 times as fast. The middle speedup was 3.3 times.

### Why did the extra index help so little?

The index took about 1 MiB. It cut the number of rows ClickHouse checked from 626,278 to a median of 1,986. But even without the index, ClickHouse could check IDs cheaply.

Most of the work came after it found the IDs. Imagine looking up 800 steps and finding each on a different page. The index gives you the page numbers. You still have to open the pages. ClickHouse had to unpack blocks of text in many places. For the largest runs, both tables sorted by time processed about 2.7 GB.

ClickHouse skipped the index by default. The table had fewer than one million rows, and ClickHouse preferred to read in time order. We set `min_table_rows_to_use_projection_index=1` and `optimize_read_in_order=0` for all three versions of the lookup test.

## The cost of choosing one order

| Query | Order that suits it | Other order |
|---|---:|---:|
| Whole trace (Exgentic) | trace, **10.4 ms** | time, 40.1 ms |
| Five-minute window (Exgentic) | time, **4.2 ms** | trace, 13.0 ms |
| One session (AgentLogs) | session, **11.2 ms** | model, 15.0 ms |
| Filter by one model (AgentLogs) | model, **6.4 ms** | session, 35.5 ms |

Keeping both full Exgentic tables took 3.88 GB. The table sorted by run alone took 1.30 GB.

We also tried AgentLogs, a second data set with 4.8 million events. We grouped these events by conversation (session) or by AI model. Grouping by session was faster for 14 of 15 conversations. Grouping by model was faster when we asked for totals for one model.

## Should we save daily totals?

ClickHouse can update a separate table of totals as data arrives. It calls this a materialized view. Reading the saved totals took 2.3 ms. Adding up 360,705 calls each time took 8.4 ms. Both methods gave the same totals for all 72 combinations of day and model.

## How much space did the messages take?

We took the same 39,289 steps with 1.53 GB of input messages. We tried two ways to compress the messages (LZ4 and ZSTD) in each order.

| Codec | Sorted by time | Sorted by trace | Saved by sorting |
|---|---:|---:|---:|
| LZ4 | 437.0 MB | 408.5 MB | 7% |
| ZSTD(3) | 101.8 MB | **69.5 MB** | 32% |

With ZSTD, grouping messages by run saved 32%. An agent often sends earlier messages again with its next request. A compressor may save space when those copies sit together. We didn't test that explanation directly.

## What should we try next?

Can we match 111 ms for large runs and 4.2 ms for a five-minute summary while using less than 3.88 GB?

First we'll try two ClickHouse tables. One will hold the full steps grouped by run. The other will hold only the fields needed for time summaries. That way we store the long messages once. We'll use this design as a comparison for the planned [Rust database](../../README.md#the-three-stages).

## What the test leaves open

- We used one shared ARM machine with four cores. We ran one query at a time with data already in memory where possible. We didn't add data during the test. Times may change with several users or after a restart.
- Each size group had only three examples. Reading the three largest runs took 28.5 to 247.7 ms in run order. The largest response was about 340 MB.
- We loaded 32 of 505 AgentLogs files. Some conversations continue in files we skipped. An event in AgentLogs can differ from a step in Exgentic.
- We loaded each compression test once. The times include reading the source files, so they can't tell us which method compresses faster.

## Repeat the test

See the [summary](summary.tsv), [315 timed queries](measurements.tsv), [compression results](codecs.tsv) and [disk use](storage.tsv). We used ClickHouse 26.12.11.7. After one practice run, we timed each query three times per example. The last digit of `iteration` gives the repeat number. The other digits identify the example. We checked each answer against the others using a hash and stopped on any difference.

Load [all Exgentic files](../../README.md#full-experiment). Leave the server running. The commands below rebuild the study tables and overwrite the local copies of the timing, compression and summary files.

```sh
scripts/load-agentlogs
scripts/prepare-study
python3 -B study/run.py > results/study/measurements.tsv
python3 -B study/codecs.py > results/study/codecs.tsv
.local/bin/clickhouse local --input-format TSVWithNames \
  --queries-file study/summary.sql < results/study/measurements.tsv > results/study/summary.tsv
```

AgentLogs is by [RISEN Lab](https://huggingface.co/datasets/risenlab/agentlogs), CC BY 4.0. No payloads or IDs are published here.
