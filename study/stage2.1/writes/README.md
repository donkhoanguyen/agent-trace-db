# Stage 2.1 write tests

Use the [Stage 2 setup](../../stage2/README.md) with the original Exgentic tables, the split time table and the Iceberg copy. Run from the project root on Linux. Install `strace` for the last test. The ClickHouse server must see the same absolute input paths as the test process. Keep other work off the machine while you measure.

```sh
cargo build --release -p tracestore
data="$PWD/.local/input"
bench=study/stage2.1/writes/bench.py
python3 -B "$bench" prepare --data "$data"
python3 -B "$bench" append --data "$data"
python3 -B "$bench" grow --data "$data"
python3 -B "$bench" live --data "$data"
python3 -B "$bench" kill --data "$data"
python3 -B "$bench" clean --data "$data"
```

Reserve the prefix `stage21_writes_` in the data folder and the `tracedb` database. The tests replace their own files and tables. The last command deletes the test stores, inputs and tables. Results stay in [results/stage2.1/writes](../../../results/stage2.1/writes/). Use the same `--out` folder for every command if you change it. A failed command can leave a partial file. Only use results from a successful run.

- `prepare` starts with 500,278 steps. It cuts the next steps into Parquet files in time order. The input list gives each file's compressed size and the sum of ClickHouse `byteSize(*)` over the source rows.
- `append` sends 46 files to each design. After each batch size it checks the ordered run and step identifiers against the source.
- `grow` adds 126 files of 1,000 steps each. It compares the bytes of both programs' answers, including the first warm-up. It checks all fields against Iceberg before and after the full merge.
- `live` repeats queries on completed runs and a fixed time window. It checks every answer against the one before writes began. It also checks that row counts advance by whole batches and that the final answers agree.
- `kill` uses `strace` to send SIGKILL on successive calls of each selected type. It samples every seventh `openat` starting at the first. Call numbers are per thread. It checks both row counts, retries the command and checks the final count. A row marked `finished` means that call number was never reached.

## Use a local store

A part is an immutable folder of steps, message pieces if enabled, and a time summary. The top-level `store.json` names the parts in use. Older stores open as one part. Use a dedicated store folder. The program owns the `parts/` directory, the data files, the manifest and the lock files.

```sh
bin=target/release/tracestore
"$bin" --store example build --from initial/metadata/v2.metadata.json
"$bin" --store example append --from a.parquet b.parquet
"$bin" --store example append --from later/metadata/v2.metadata.json
"$bin" --store example verify
"$bin" --store example compact --below 50
"$bin" --store example compact
"$bin" --store example verify --from complete/metadata/v2.metadata.json
```

Use a first snapshot sorted by run, start time and step ID. For an append, supply one Iceberg metadata file or one or more Parquet files with the store's fields. A batch must fit in memory. Steps can arrive in any order. An identical step is skipped. If the same `trace_id` and `span_id` have different content, the entire append fails. Retry an interrupted append with the same files.

`compact --below 50` selects parts whose steps, pieces and summary together use less than 50,000,000 bytes. Without a limit it selects everything. It needs at least two selected parts to merge. Running it again can reclaim files left for readers.

`verify` checks totals, distinct keys, input lengths and the time summary. Supply the complete source to compare every field. A single Iceberg source must be in run order. The Parquet comparison sorts the source in memory. Piece numbers in the low-level tables are local to each part. Query `spans` for reconstructed steps.
