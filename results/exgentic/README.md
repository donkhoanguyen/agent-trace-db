# What changed when we grouped spans by trace?

On Exgentic v2, the trace-ordered ClickHouse table occupied **1.30 GB** including its text index. The time-ordered table occupied **2.58 GB**. Fetching one 40-span trace with its stored payloads took **10.3 ms** at the median on the trace layout and **53.7 ms** on the time layout.

These are two ClickHouse designs on the same machine. The experiment establishes a baseline for future engines.

## How to read the results

- [Storage](storage.tsv) counts active parts after one final merge per table. The trace table includes 249 MB of compressed secondary index data. Input messages account for most of the storage difference. They compressed to 823 MiB on the trace layout and 2.21 GiB on the time layout. Repeated context placed together is a plausible explanation. Ordering, granule boundaries and merge history all changed.
- [Summary](summary.tsv) reports server timings in milliseconds. For full lookup, EXPLAIN selected 2 of 2,203 granules by trace ID and 1,522 of 1,522 by time. ClickHouse reported 807 vs 626,278 rows read. Column filtering still let the time layout avoid reading most payload bytes.
- For the newest 20 matches of the token `error`, compare **trace** (11.6 ms) with **trace_scan** (36.1 ms). Both read the same table. EXPLAIN confirmed that only the first read the text index. This query has a limit and a dynamic top-K filter, so the scan can skip payloads too.
- Model aggregation saw little change (23.3 ms by trace and 22.6 ms by time). Both read all spans. A small timing difference on one shared machine is weak evidence.
- [Raw measurements](measurements.tsv) contain all 330 timed queries in completion order. The query log counts logical read bytes and server memory. CPU time sums user and system counters across threads. Result bytes reflect ClickHouse blocks and can vary with encoding. The runner compared actual client responses byte for byte.

## Scope and reproduction

Linux ARM64, Ubuntu 24.04, 4 Ampere A1 OCPUs, 24 GB VM RAM, local ext4 storage, ClickHouse 26.12.11.7 and max_threads 4. Both layouts contained 626,278 spans, 10,581 trace IDs and 10,573 sessions. The lookup used `023ef16a03653a5a679e16c1765731c5`.

Follow the [full import instructions](../../README.md#full-experiment). This first build used the SQL directly while developing the CLI, adding the virtual payload column to the time table just before its final merge. The CLI defines that same alias up front. The sample was also loaded twice through the CLI to check replacement.

```sh
target/debug/tracedb benchmark --runs 30 --scan > summary.tsv
# Replace the ID with the new one printed on stderr
scripts/ch --param_run='tracedb-1798581485728602292/' < sql/measurements.sql > measurements.tsv
scripts/ch < sql/storage.sql | grep -v '^sample_' > storage.tsv
```

One warmup per variant, then 30 serial repetitions with rotating order. No concurrent ingestion. The result and condition caches were off. Page caches remained warm. Quantiles use ClickHouse quantileExact. These timings cover one fixed trace and one common token. Repeat with different trace sizes, time windows, token frequencies and concurrent readers before generalizing. No private logs or payload samples are included.
