<img src="assets/icon.svg" width="64" height="64" alt="">

# TraceDB

A Rust CLI for exploring public AI agent runs in ClickHouse. The first experiment asks how query speed and disk usage change when we store spans in time order or cluster them by trace ID.

## Try 150 sessions

Use Linux ARM64 or x86-64, current stable Rust with Cargo, a C linker, Bash, curl, tar, dpkg-deb and sha256sum. The pinned ClickHouse binary runs locally without Docker or root. Use a trusted single-user machine. The native server listens on 127.0.0.1 port 19090 with a passwordless local account. Leave it running in the first terminal.

```sh
scripts/setup-clickhouse
scripts/fetch-exgentic --sample
scripts/ch server
```

In a second terminal, from the same checkout, run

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

Expect 15,093 spans in each sample table. To stop the server use Ctrl+C in its terminal. Restart with `scripts/ch server`. The ignored `.local/` folder holds the database, downloads and logs. The CLI locates scripts via its build-time checkout path. Rebuild after moving the checkout.

## Follow a query

1. [Read the schema](sql/spans.sql). Each [Parquet import](sql/import.sql) uses ARRAY JOIN to turn a session into individual spans. We retain selected fields, including request and response messages, tool arguments and results. The original Parquet files hold the remaining attributes.
2. [Read a trace](sql/queries/trace.sql). Use `trace ID --full` for JSON lines with all stored columns. The default view is chronological metadata. A session may contain multiple trace IDs. Missing parents are preserved.
3. [Compare costs](sql/queries/sessions.sql). Each span repeats the session cost. Take it once per session. Model stats cover chat calls including retries, simulator and judge calls. Tool stats cover execute_tool. Error counts use span status code 2. A failed span can belong to a successful session.
4. [Search](sql/queries/substring.sql). A quoted phrase like `search 'permission denied'` is a case-sensitive substring in any one of the four payload fields. [Token search](sql/queries/token.sql) accepts one ASCII alphanumeric token. The trace layout indexes these fields together. Results show matching spans, newest first.

Run the following to see how ClickHouse retrieves the same trace from each layout. Compare **Granules** under **PrimaryKey**. The time layout puts the timestamp first, so a trace ID alone gives it less information to skip data.

```sh
for layout in time trace; do
  { echo 'EXPLAIN indexes = 1'; cat sql/queries/trace.sql; } |
    scripts/ch --param_table="sample_$layout" --param_trace=d35ef400ff7ca6e2943c4f34e9040e21
done
```

To check the [text index](sql/text_index.sql), look for `payload_tokens` in this plan.

```sh
{ echo 'EXPLAIN indexes = 1'; cat sql/queries/token.sql; } |
  scripts/ch --param_table=sample_trace --param_text=error --param_limit=20
```

## Full experiment

See the [first full results](results/exgentic/README.md) for timings, storage and limitations.

The [follow-up study](results/study/README.md) covers 15 traces per dataset, projections, materialized views, compression and a second corpus.

[Exgentic Traces v2](https://huggingface.co/datasets/Exgentic/traces-v2) by the Exgentic team, licensed under [CDLA-Permissive-2.0](https://cdla.dev/permissive-2-0/). Nine checksum-pinned shards total about 479 MB. The input messages alone expand to 20.9 GB. Plan for temporary disk space while ClickHouse merges parts. The server configuration targets a machine with at least 16 GB RAM.

```sh
scripts/fetch-exgentic
target/debug/tracedb ingest exgentic
target/debug/tracedb --layout time stats --by benchmark
scripts/ch < sql/storage.sql
target/debug/tracedb benchmark --runs 5 --scan > .local/summary.tsv
```

Ingest rebuilds both layouts from scratch. It validates 626,278 distinct span keys across 10,573 sessions, checks the input byte total, then swaps each table individually. The sample uses separate tables. Run one import at a time and wait for it to finish before benchmarking. The final forced merge makes this a static dataset experiment.

The [benchmark](src/benchmark.rs) compares the same SQL on both layouts. It uses one deterministic trace near 40 spans, model summaries, top sessions and the newest 20 spans containing the token `error`. It checks every response against the first, warms each query once, rotates execution order and disables the query result and condition caches. OS and storage caches remain enabled. Add `--scan` to rerun token search on the trace table with index reads disabled. That can read gigabytes per iteration.

[Timings](sql/metrics.sql) come from the server query log and exclude client startup. Read bytes are logical bytes. The CLI prints a run ID on stderr. For per-query timings and CPU counters, use the entire ID including the trailing slash within seven days.

```sh
scripts/ch --param_run='tracedb-REPLACE_ME/' < sql/measurements.sql
```

## Tests

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
# Requires the server and a completed sample import
cargo test -- --ignored --test-threads=1
```
