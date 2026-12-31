<img src="assets/icon.svg" width="64" height="64" alt="">

# TraceDB

**TL;DR: our store opens agent runs faster than ClickHouse. ClickHouse is still the better general choice.** We built a trace store in Rust and [tested it against ClickHouse](results/stage2.1/README.md) on all 626,278 Exgentic steps. Every answer matched.

- **Opening a run:** our store was faster on all 15 test runs over a local TCP connection. The median was 8.0 ms, against 11.7 ms for ClickHouse.
- **Word search:** a rare word takes about 7 ms in both. For a common word, ClickHouse took 12 ms and our store took 31 ms.
- **Totals:** ClickHouse is faster. Model totals took 23 ms, against 38 ms for our store.
- **Size:** our store uses 485 MB with its word index. ClickHouse uses 1.31 GB. On [two other data sets](results/stage2.1/proof/README.md#swe-agent-and-agentlogs), ClickHouse was 3% to 5% smaller than our store.
- **New data:** our store can [add steps while queries run](results/stage2.1/writes/README.md). ClickHouse answers faster during those writes.
- **Agent habits:** we [accounted for differences between tasks](results/stage3/validation/README.md). In BrowseCompPlus, runs with repeated calls that gave the same result had a 14 percentage point lower success rate. One model accounted for 137 of those 156 runs. Reading again after an edit had no clear link to fixing SWE-bench bugs. Neither result shows cause. Both need a paired test.
- **Agents checking edits:** in SWE-bench, showing the changed lines after an edit [might replace up to 2.8% of tool calls](results/stage3/edit-audit/README.md). We counted past calls. We still need to test it on new tasks.
- **Repeated searches:** in BrowseCompPlus, agents could [still see the full earlier answer](results/stage3/search-audit/README.md) in 621 of 679 repeats. Gemini 3 Pro made 674 of them. Pointing back to that answer could act on at most 1.9% of searches. We counted past calls. We still need to test it on new tasks.

We used one machine and a local imitation of S3. We still need to test Amazon S3, long loads and power cuts. Next, we want to test these agent changes on new tasks, with and without each change. [Read the Stage 2.1 write-up](docs/stage-2.1.md).

## What can you do with TraceDB?

Use this Rust command-line tool to find an error in an AI agent's output. Then open the run to see which tools the agent called and what happened before the error. You can also check token use and cost.

We call the record of a run a **trace**. Each recorded step, such as a model call, is a **span**. A session can contain several traces.

## The three stages

1. **Test ClickHouse (done).** We loaded three public data sets and tried different ways to store the same steps. We measured query time and disk use. The [first test](results/exgentic/README.md) looked at one run. The [second test](results/study/README.md) included runs with up to 1,214 steps. The [third test](results/swe/README.md) checked whether the speed gain held for coding agents. The [full test](results/full/README.md) used all 526 source files and checked where ClickHouse stored every run.
2. **Build a trace database in Rust (done).** Our store uses Apache DataFusion, a library that runs SQL. [Stage 2](docs/stage-2.md) explains the design and the [first results](results/stage2/README.md). [Stage 2.1](docs/stage-2.1.md) added new data, a word index, S3 and several users. Its [results](results/stage2.1/README.md) show where each program wins.
3. **Compare with SmithDB (optional).** If we can get access and run the same tests at a reasonable cost, publish the results alongside the other two. List any differences in hardware or test conditions.

## Earlier results

- [Stage 1](docs/stage-1.md) tested ClickHouse on three complete data sets. Sorting AgentLogs by model cut one summary from 539.2 to 22.8 ms. Sorting by session made individual lookups faster.
- [Iceberg files](results/iceberg/README.md) used 404 MB. ClickHouse's own table used about 1.05 GB before its word index. ClickHouse opened a full run in 16.2 ms from Iceberg and 10.3 ms from its own table.
- [A small second table for summaries](results/split/README.md) cut ClickHouse's total storage from 3.88 GB to 1.31 GB.
- [Repeated messages](results/context/README.md): saving each one once per run cut the compressed inputs from 852 MB to 155 MB.
- [Repeated tool calls](results/workflows/README.md): 27,160 of 254,992 calls repeated a request. Only 3,574 returned the same result from a read or check with no apparent change in between. We still need to test whether skipping any of them helps.

## Try 150 sessions

Use a Linux machine with an ARM64 or x86-64 processor. Install stable Rust with Cargo, a C linker, Bash, curl, tar, dpkg-deb and sha256sum. The scripts install a fixed version of ClickHouse locally. You can run them without Docker or root access.

Use a machine that only you can access. The server listens on `127.0.0.1:19090`. Anyone on the machine can connect without a password.

From the project folder, start the server. Leave this terminal open.

```sh
scripts/setup-clickhouse
scripts/fetch-exgentic --sample
scripts/ch server
```

Open a second terminal in the same folder. Build the tool and load the sample. The next commands search for the word `error`, show one example run, print totals and test query speed.

```sh
cargo build --locked
target/debug/tracedb --sample ingest exgentic
target/debug/tracedb --sample search --token error --limit 3
target/debug/tracedb --sample trace d35ef400ff7ca6e2943c4f34e9040e21
target/debug/tracedb --sample stats --by model
target/debug/tracedb --sample stats --by tool
target/debug/tracedb --sample stats --by session --limit 5
target/debug/tracedb --sample benchmark --runs 3 --scan
```

Each sample table should contain 15,093 steps. Press Ctrl+C in the first terminal to stop the server. Run `scripts/ch server` to restart it.

Git ignores the `.local/` folder. It holds the database, downloads and logs. If you move the project, build the tool again so it can find the scripts.

## Follow a query

- [Load the steps](sql/import.sql). Each source file stores sessions in Parquet format. ClickHouse uses `ARRAY JOIN` to make one row per step. The [table definition](sql/spans.sql) lists the fields we keep. Other fields stay in the source files.
- [Read one run](sql/queries/trace.sql). By default, you see the steps in time order. Add `--full` after the trace ID to get all stored fields as one JSON object per line. We keep steps even if the data omits their parent step.
- [Check costs](sql/queries/sessions.sql). Each step repeats the session cost. We count it once per session. Model totals include retries, simulated users and judges. Tool totals cover `execute_tool`. Status code 2 marks a step that failed. The session can still succeed.
- [Search for a phrase](sql/queries/substring.sql). Use `search 'permission denied'` to match the exact text, including case, in a request, response, tool argument or tool result. [Word search](sql/queries/token.sql) accepts one word made of ASCII letters or digits. The table sorted by run has a text index for all four fields. Both searches show the newest matches first.

## See how much data ClickHouse can skip

Run this command to see how ClickHouse finds the same run in each table. Look for **Granules** under **PrimaryKey**. A granule is a group of rows. The first number tells you how many groups ClickHouse selects. The second tells you how many groups the table has.

```sh
for layout in time trace; do
  { echo 'EXPLAIN indexes = 1'; cat sql/queries/trace.sql; } |
    scripts/ch --param_table="sample_$layout" --param_trace=d35ef400ff7ca6e2943c4f34e9040e21
done
```

When steps from one run sit together, ClickHouse can skip most groups. When steps from many runs share the same time, it has to check more groups.

To check whether ClickHouse uses the [text index](sql/text_index.sql), look for `payload_tokens` in the output.

```sh
{ echo 'EXPLAIN indexes = 1'; cat sql/queries/token.sql; } |
  scripts/ch --param_table=sample_trace --param_text=error --param_limit=20
```

## Full experiment

The Exgentic team published [Exgentic Traces v2](https://huggingface.co/datasets/Exgentic/traces-v2) under [CDLA-Permissive-2.0](https://cdla.dev/permissive-2-0/). The download script checks all nine files against saved checksums. They total about 479 MB. The input messages alone take up 20.9 GB before compression.

Use at least 16 GB of RAM. Leave extra disk space for ClickHouse to combine files. Keep the server running and load one data set at a time.

```sh
scripts/fetch-exgentic
target/debug/tracedb ingest exgentic
target/debug/tracedb --layout time stats --by benchmark
scripts/ch < sql/storage.sql
target/debug/tracedb benchmark --runs 5 --scan > .local/summary.tsv
```

The import rebuilds both full tables. It checks for 626,278 distinct steps across 10,573 sessions and verifies the total size of the input text. It then replaces each table separately. The sample tables stay unchanged. Wait for the import to finish before you measure query times.

## How the speed test works

The [test](src/benchmark.rs) reads one run of about 40 steps, calculates model totals, ranks sessions and finds the newest 20 steps with the word `error`. It runs the same SQL on both tables and checks that the answers match.

The test runs each query once before timing it. The tables take turns going first. ClickHouse cannot reuse saved answers or filter decisions. The operating system and storage can still keep data in memory. With `--scan`, the test also searches the table sorted by run without using the text index. Each search can read several gigabytes.

[Query times](sql/metrics.sql) come from the server log. They exclude the time to start the client. Read counts show how much data ClickHouse processed, which can differ from what it read from disk.

To see individual times and CPU use, copy the run ID from the terminal. Include its final slash. Run this command within seven days.

```sh
scripts/ch --param_run='tracedb-REPLACE_ME/' < sql/measurements.sql
```

## Tests

```sh
cargo fmt --all --check
cargo clippy --release --workspace --all-targets -- -D warnings
cargo test
cargo test --release -p tracestore
# Compares ClickHouse and tracestore on made-up steps. Needs scripts/setup-clickhouse
cargo build --release -p tracestore
TRACESTORE="$PWD/target/release/tracestore" python3 -B study/stage2/test_stage2.py
# Requires the server and a completed sample import
cargo test -- --ignored --test-threads=1
```
