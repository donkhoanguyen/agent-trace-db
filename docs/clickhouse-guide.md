# Use the ClickHouse tool

`tracedb` is a small Rust program that loads agent runs into ClickHouse and asks questions about them. We used it to measure ClickHouse in [Stage 1](stage-1.md). Start with the [150-session example](../README.md#try-150-real-sessions). It installs ClickHouse, starts the server and loads the sample.

Then try these commands. They search for the word `error`, show one run, print totals and test query speed.

```sh
target/release/tracedb --sample search --token error --limit 3
target/release/tracedb --sample trace d35ef400ff7ca6e2943c4f34e9040e21
target/release/tracedb --sample stats --by model
target/release/tracedb --sample stats --by tool
target/release/tracedb --sample stats --by session --limit 5
target/release/tracedb --sample benchmark --runs 3 --scan
```

Each sample table should contain 15,093 steps. If you move the project folder, build the program again so it can find the scripts.

## Follow a query

- [Load the steps](../sql/import.sql). Each source file stores sessions in Parquet format. ClickHouse uses `ARRAY JOIN` to make one row per step. The [table definition](../sql/spans.sql) lists the fields we keep. Other fields stay in the source files.
- [Read one run](../sql/queries/trace.sql). By default, you see the steps in time order. Add `--full` after the trace ID to get all stored fields as one JSON object per line. We keep steps even if the data omits their parent step.
- [Check costs](../sql/queries/sessions.sql). Each step repeats the session cost. We count it once per session. Model totals include retries, simulated users and judges. Tool totals cover `execute_tool`. Status code 2 marks a step that failed. The session can still succeed.
- [Search for a phrase](../sql/queries/substring.sql). Use `search 'permission denied'` to match the exact text, including case, in a request, response, tool argument or tool result. [Word search](../sql/queries/token.sql) accepts one word made of ASCII letters or digits. The table sorted by run has a text index for all four fields. Both searches show the newest matches first.

## See how much data ClickHouse can skip

Run this command to see how ClickHouse finds the same run in each table. Look for **Granules** under **PrimaryKey**. A granule is a group of rows. The first number tells you how many groups ClickHouse selects. The second tells you how many groups the table has.

```sh
for layout in time trace; do
  { echo 'EXPLAIN indexes = 1'; cat sql/queries/trace.sql; } |
    scripts/ch --param_table="sample_$layout" --param_trace=d35ef400ff7ca6e2943c4f34e9040e21
done
```

When steps from one run sit together, ClickHouse can skip most groups. When steps from many runs share the same time, it has to check more groups.

To check whether ClickHouse uses the [text index](../sql/text_index.sql), look for `payload_tokens` in the output.

```sh
{ echo 'EXPLAIN indexes = 1'; cat sql/queries/token.sql; } |
  scripts/ch --param_table=sample_trace --param_text=error --param_limit=20
```

## Load the full data

The Exgentic team published [Exgentic Traces v2](https://huggingface.co/datasets/Exgentic/traces-v2) under [CDLA-Permissive-2.0](https://cdla.dev/permissive-2-0/). The download script checks all nine files against saved checksums. They total about 479 MB. The input messages alone take up 20.9 GB before compression.

Use at least 16 GB of RAM. Leave extra disk space for ClickHouse to combine files. Keep the server running and load one data set at a time.

```sh
scripts/fetch-exgentic
target/release/tracedb ingest exgentic
target/release/tracedb --layout time stats --by benchmark
scripts/ch < sql/storage.sql
target/release/tracedb benchmark --runs 5 --scan > .local/summary.tsv
```

The import rebuilds both full tables. It checks for 626,278 distinct steps across 10,573 sessions and verifies the total size of the input text. It then replaces each table separately. The sample tables stay unchanged. Wait for the import to finish before you measure query times.

## How the speed test works

The [test](../src/benchmark.rs) reads one run of about 40 steps, calculates model totals, ranks sessions and finds the newest 20 steps with the word `error`. It runs the same SQL on both tables and checks that the answers match.

The test runs each query once before timing it. The tables take turns going first. ClickHouse cannot reuse saved answers or filter decisions. The operating system and storage can still keep data in memory. With `--scan`, the test also searches the table sorted by run without using the text index. Each search can read several gigabytes.

[Query times](../sql/metrics.sql) come from the server log. They exclude the time to start the client. Read counts show how much data ClickHouse processed, which can differ from what it read from disk.

To see individual times and CPU use, copy the run ID from the terminal. Include its final slash. Run this command within seven days.

```sh
scripts/ch --param_run='tracedb-REPLACE_ME/' < sql/measurements.sql
```
