# Can one full table and one small table do both jobs?

See the [full results](../../results/split/README.md). The small table added 16.3 MB and answered the five-minute summary in about 4 ms.

Stage 1 found that run order is better for reading one run, and time order is better for a five-minute summary. Two full Exgentic tables give both, but they store the text twice and use 3.88 GB. This test stores the text once.

- `spans_trace` is the original full table in run order. We use it as it is and do not copy it.
- [`split_time`](schema.sql) is new. It holds one short row for each step, in time order. Each row has the time, IDs, operation, model, status and token counts. It has no text.

Use the small table to summarize a period. Then use a `trace_id` from it to open the full run in `spans_trace`.

## Before you start

1. Load the full Exgentic data. `spans_time` and `spans_trace` must each have 626,278 steps.
2. Start the server on this machine. Make sure that nothing else uses it.
3. Use Python 3.11 or later. Run each command from the repo root.
4. Run `disk` as the user that runs the server. It must read the server's data folder.

In a new worktree, link the ClickHouse program. The client connects to the server that is already running.

```sh
mkdir -p .local/bin
ln -s /path/to/main/checkout/.local/bin/clickhouse .local/bin/clickhouse
```

## Run the test

```sh
mkdir -p .local/split-results
python3 -B study/split/split.py build
python3 -B study/split/split.py disk > .local/split-results/disk.tsv
python3 -B study/split/split.py bench > .local/split-results/measurements.tsv
.local/bin/clickhouse local --input-format TSVWithNames --queries-file study/summary.sql \
    < .local/split-results/measurements.tsv > .local/split-results/summary.tsv
python3 -B study/split/intervals.py > .local/split-results/intervals.tsv
.local/bin/clickhouse local --input-format TSVWithNames --queries-file study/summary.sql \
    < .local/split-results/intervals.tsv > .local/split-results/interval-summary.tsv
```

`build` replaces `split_time` only. It then compares the small table with both original tables. It checks [every copied field](rows.sql) and the answer for [every five-minute window](windows.sql). It stops if anything differs.

`bench` uses the same 15 runs, time window and settings as [Stage 1](../queries.py). It warms each query once, times it three times and compares all answers. That makes 135 timed queries.

To remove the small table:

```sh
scripts/ch -q 'DROP TABLE tracedb.split_time SYNC'
```

## Read the results

In `summary.tsv`, compare these rows:

| Question | Original tables | Split design |
|---|---|---|
| Read a full run (`full`) | `time`, `trace` | `trace` |
| Summarize five minutes (`window`) | `time`, `trace` | `split` |

The split design has no lookup row of its own. It reads the same `spans_trace` table, so a second row would only show noise.

In `disk.tsv`, compare `split` with `time`, `trace` and `both_full`. `split_small_table_only` is the extra space that the small table needs.

- `reported_bytes` adds up the sizes that ClickHouse reports.
- `unique_file_bytes` adds up the files on disk and counts each file once. It includes small bookkeeping files, so it can be slightly larger. Use this column to compare designs.
- `shared_file_bytes` is the amount that a simple sum would count again.

Two ClickHouse tables can use the same file through a hard link, which is a second name for one file. `study_projection` does this with `spans_time`. The `time_plus_projection` row shows the effect. The command skips that row if you have not run `scripts/prepare-study`.

## Limits

- `spans_trace` includes a word index of about 249 MB. `spans_time` has none. Part of the size difference comes from that index.
- The small table repeats the short fields. Only the text is stored once.
- We time the Stage 1 window and 15 more intervals with different step counts. We check the answers for all nonempty intervals.
- We fill the small table once. We do not measure the cost of keeping both tables up to date as steps arrive.

## Test the code

This makes its own small tables in a temporary folder. It does not contact the server.

```sh
python3 -B study/split/test_split.py
```
