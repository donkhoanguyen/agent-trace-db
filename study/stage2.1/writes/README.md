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

## Repeat the automatic merge comparison

The original commands pass `--no-auto-merge` to keep the published schedule. To test the new default, run the following after `prepare` and before `clean`. Use a separate output folder to preserve the original measurements.

```sh
out=results/stage2.1/writes/auto
mkdir -p "$out"
cp results/stage2.1/writes/batches.tsv "$out/"
python3 -B "$bench" interrupt --auto --data "$data" --out "$out"
python3 -B "$bench" grow --auto --data "$data" --out "$out"
python3 -B "$bench" live --auto --data "$data" --out "$out"
```

The interrupt test targets the third and fourth rename calls. The first two publish the new part and the list. The next two publish the merged part and its list. The test checks ordered keys before and after retry. It assumes Linux uses `renameat` on arm64 and `rename` on x86-64.

The `later_parts` column counts batches sent. Read `grow.tsv` for the actual number of parts after automatic merges. The range test in `bounds.tsv` counts how many parts have the requested run ID outside their minimum and maximum run IDs. It runs outside the timed queries. In the live test, automatic merging replaces the manual merge every 20 batches.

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

By default, `append` groups parts by step count. The groups contain 1–4, 5–24, 25–124, 125–624, 625–3,124 steps and so on. Five parts in one group merge into one in the next group. The smallest full group goes first. The process repeats until each group has at most four parts. A one-step batch cannot force a large part to be rewritten unless enough other parts have accumulated in its group.

The appended steps are visible before the first merge. The command waits for its merges, but releases the writer lock while it builds each replacement. If a merge fails, the command reports a warning and the append remains committed. After an interruption, retry the same batch. A retry can finish pending merges even if it adds no steps. Use `append --no-auto-merge --from a.parquet` to leave scheduling to the caller.

`compact --below 50` selects parts whose steps, pieces and summary together use less than 50,000,000 bytes. Without a limit it selects everything. It needs at least two selected parts to merge. Running it again can reclaim files left for readers.

`verify` checks totals, distinct keys, input lengths and the time summary. Supply the complete source to compare every field. A single Iceberg source must be in run order. The Parquet comparison sorts the source in memory. Piece numbers in the low-level tables are local to each part. Query `spans` for reconstructed steps.
