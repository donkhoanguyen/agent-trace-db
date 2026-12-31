# How long did it take to read one agent run?

ClickHouse took **10.3 ms** to return all 40 steps when we stored them together. It took **53.7 ms** when we sorted the same data by time. These are the middle values (medians) of 30 attempts.

We picked one run for this first test. [The next test](../study/README.md) shows what happened across 15 runs of different sizes.

## Why did the order matter?

ClickHouse groups rows into blocks called granules. Its query plan (`EXPLAIN`) showed how many groups it selected to find the run.

- Sorted by run, ClickHouse selected 2 of 2,203 groups and read 807 rows.
- Sorted by time, it selected all 1,522 groups and read 626,278 rows. It checked the IDs first, so it could still skip most of the text.

## Which table used less space?

The [table sorted by run](storage.tsv) used **1.30 GB**, including 249 MB of compressed index data. The table sorted by time used **2.58 GB**. We measured the files in use after ClickHouse finished combining them.

Input messages accounted for most of the difference. They took 823 MiB when grouped by run and 2.21 GiB when sorted by time. Steps in a run often repeat earlier messages. Putting them together may help compression. The two tables also differed in how ClickHouse grouped rows and combined files, so this test alone can't tell us the cause.

## Did the word index help?

Yes, for the word we tried. We asked for the newest 20 matches for `error` on the same table. The [summary](summary.tsv) shows 11.6 ms with the index (`trace`) and 36.1 ms without it (`trace_scan`). We checked the query plans to confirm which search used the index. Both searches could skip some older text once they found enough recent matches.

Adding up totals by model took about the same time in both tables (23.3 and 22.6 ms). Both queries read every step.

## Repeat the test

We used ClickHouse 26.12.11.7 with up to four threads on an Ubuntu 24.04 virtual machine. It had four Ampere A1 cores (ARM64), 24 GB of RAM and local ext4 storage. Both tables held 626,278 steps, 10,581 runs and 10,573 sessions. We used run `023ef16a03653a5a679e16c1765731c5`.

Follow the [full import instructions](../../docs/clickhouse-guide.md#load-the-full-data). We first built the tables by running SQL directly. We added a name for the combined text column just before ClickHouse combined the files in the time table. The command-line tool now defines that name at the start. We also loaded the sample twice to check that the second import replaced the first.

```sh
target/debug/tracedb benchmark --runs 30 --scan > summary.tsv
# Replace the ID with the new one printed on stderr
scripts/ch --param_run='tracedb-1798581485728602292/' < sql/measurements.sql > measurements.tsv
scripts/ch < sql/storage.sql | grep -v '^sample_' > storage.tsv
```

We ran one query at a time while no one added data. We ran each version once to warm up, then timed it 30 times. We changed the order each round. ClickHouse could keep file data in memory. We disabled its query result and condition caches. We used `quantileExact` to calculate the median and other percentiles.

The [raw results](measurements.tsv) list all 330 timed queries in the order they finished. Read bytes measure data processed. CPU time adds up work across threads. The size of a result can vary with how ClickHouse encodes it. The tool compared the answers byte for byte. We published no private logs or message text.
