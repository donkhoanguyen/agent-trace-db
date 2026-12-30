# Compare TraceDB with ClickHouse

This test asks ClickHouse and our Rust program (`tracestore`) the same seven questions. It uses all 626,278 steps of the public Exgentic data. It stops if two designs give different answers.

**[Read the results](../../results/stage2/README.md).**

## Designs

DataFusion is the library that runs SQL inside `tracestore`. An Iceberg snapshot is a fixed list of Parquet data files.

| Design | Program | Data |
|---|---|---|
| `clickhouse_split` | ClickHouse | Its own full table sorted by run, plus a small table sorted by time |
| `clickhouse_iceberg` | ClickHouse | The Iceberg snapshot |
| `clickhouse_store` | ClickHouse | Our Parquet files |
| `datafusion_iceberg` | `tracestore` | The same snapshot, read with the iceberg-rust library |
| `datafusion_iceberg_files` | `tracestore` | The same snapshot, read with DataFusion's own Parquet reader |
| `datafusion_whole` | `tracestore` | Our Parquet files, but each input is stored whole |
| `datafusion_store` | `tracestore` | Our Parquet files. Each repeated message is stored once per run |

Compare one pair at a time:

- `clickhouse_split` and `datafusion_store`: the best ClickHouse design from [Stage 1.5](../../results/split/README.md) and our design. The program and the storage both change.
- `clickhouse_iceberg` and the two `datafusion_iceberg` designs: the program that reads the same files.
- `datafusion_whole` and `datafusion_store`: the effect of storing repeated messages once.

## Questions

| Name | Question | Examples |
|---|---|---|
| `full` | What are all the stored fields of this run? | 15 runs of different sizes |
| `trace` | What are the steps, times and token counts of this run? | The same 15 runs |
| `window` | What happened in these five minutes? | 16 periods |
| `stats` | How many calls, errors and tokens did each model have? | 5 rounds |
| `sessions` | Which 20 sessions cost the most? | 5 rounds |
| `token` | Which are the newest 20 steps that contain `error`? | 1 round |
| `rare` | Which steps contain `walrus`? | 1 round |

`error` is common, so a program can stop when newer matches fill the list of 20. Only 12 steps contain `walrus`, so every program without a word index must search all the text.

Only ClickHouse's own table has a word index. `clickhouse_split_no_index` searches without it. We did not write a search for `clickhouse_store`, because the messages are in a second file.

## Test the test program

You need Python 3.11 or later and the ClickHouse program. This starts a temporary server with 4,050 made-up steps. It does not use the real server.

```sh
scripts/setup-clickhouse
python3 -B study/stage2/test_stage2.py
```

Set `TRACESTORE` to the path of the Rust program to include it. Without it, one test is skipped.

## Run the full test

Start the server with `scripts/ch server`. Load the tables and make the [Iceberg copy](../iceberg/README.md). Build both stores below `.local/input`:

```sh
S=.local/input/iceberg/iceberg_trace/metadata/v2.metadata.json
target/release/tracestore --store .local/input/store build --from $S
target/release/tracestore --store .local/input/store_whole build --from $S --whole-inputs
```

Stop other work on the machine. Then run:

```sh
flock .local/stage2-build.lock python3 -B study/stage2/bench.py --out .local/stage2-results
```

Use `--data`, `--tracestore` and `--port` if the data, the program or the server is somewhere else. Use `--questions` and `--designs` for a short trial. To measure the memory of one `tracestore` design, name only that design.

The folder gets four files. `environment.json` is written last, so a folder without it is an unfinished test.

| File | Contents |
|---|---|
| `measurements.tsv` | Every timed query |
| `summary.tsv` | The median of the repeats for each example, then the median of the examples |
| `sizes.tsv` | Bytes on disk. ClickHouse's `bytes` include `word_index_bytes` |
| `environment.json` | Machine, versions, settings and file checksums |

## How we measure

- Both programs stay running. The clock starts when we send the query and stops when we have read the last byte.
- We ask each question once to warm the files. Then we time it three times. We change which design goes first.
- `text` sends the answer. `none` runs the query but does not send the answer.
- We turn off ClickHouse's query cache and query condition cache.
- Before timing, we check the snapshot ID, row counts and store settings. We check the files again at the end.

ClickHouse answers over local HTTP. `tracestore` answers over pipes. This difference matters most for very short queries and very large answers. The test covers local files, warm caches and one query at a time.
