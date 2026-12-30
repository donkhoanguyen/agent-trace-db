# How much space and time did Iceberg cost?

On this local disk, grouping each run's steps together gave the smallest table in both formats. Iceberg used **404 MB**. MergeTree, ClickHouse's own format, used **about 1.05 GB** after we subtracted its word index. MergeTree opened a complete run in **10.3 ms** at the median. Iceberg took **16.2 ms**.

For a shared copy that other programs can read, we'd try Iceberg first. For fast interactive searches, we'd keep the indexed MergeTree table. We have yet to measure the cost of keeping both up to date.

## What we stored

ClickHouse 26.12.11.7 read and wrote all four tables on one machine. Each held all 626,278 steps from 10,581 Exgentic traces. We sorted each pair the same way. One pair puts nearby times together. The other keeps each run together.

| First sort key | MergeTree on disk | MergeTree less the word index | Iceberg including metadata |
|---|---:|---:|---:|
| Time | 2,583 MB | 2,583 MB | 1,467 MB |
| Run ID | 1,297 MB | 1,049 MB | 404 MB |

One MB means one million bytes. We subtracted 248,534,109 compressed index bytes from the run table. This is an estimate. We did not rebuild it without the index. The time table has no word index. Each Iceberg table held 21 Parquet files plus a list of files and other table information. That extra information took 2.03 MB for time and 1.12 MB for run ID.

[MergeTree sizes](native.tsv) · [Iceberg sizes, copy times and checksums](load.tsv)

## How long did each question take?

These are median server times in milliseconds. Lower is faster.

| Question | MergeTree by time | Iceberg by time | MergeTree by run | Iceberg by run |
|---|---:|---:|---:|---:|
| Open a run with all its text | 47.0 | 43.9 | 10.3 | 16.2 |
| Show its steps without text | 12.9 | 9.7 | 4.6 | 6.5 |
| Count activity in five minutes | 4.2 | 5.9 | 14.0 | 15.0 |
| Summarize chat calls by model | 23.1 | 40.2 | 23.9 | 39.4 |
| List the 20 most expensive sessions | 18.0 | 20.4 | 16.1 | 18.8 |
| Find the newest 20 steps with the word `error`, index off | 57.3 | 367.7 | 39.4 | 80.9 |

Turning on the word index cut the run-sorted MergeTree search from 39.4 to **11.6 ms**. We checked that ClickHouse used the index. We tried one word, so this says little about rarer words.

Row order mattered more than format for opening a run. Even the slower run-sorted table beat both time-sorted tables. For the five-minute question, both time-sorted tables won. If you need both views, see [what happened when we kept a small second table](../split/README.md).

[Query summaries by run size](queries-summary.tsv) · [Individual measurements](queries.tsv) · [Word search summary](token-summary.tsv) · [Word search measurements](token.tsv)

## How we checked

- Two checksums over all 23 stored fields matched for both copies. The Iceberg files stayed unchanged throughout the test.
- We compared every answer byte for byte using a SHA-256 digest. All matched. We saved timings without message text.
- We opened 15 runs, from 10 to 1,214 steps. We repeated each summary five times with the same filters. We ran one word search per layout, plus one with the index on.
- For each case we warmed the files once, then timed three attempts. We rotated the order and disabled ClickHouse's query and condition caches. We took the median per case, then the median across cases. That gave 555 timed queries. A large run can take much longer. The slowest of the 15 full-run medians was 309 ms on run-sorted MergeTree and 400.6 ms on run-sorted Iceberg.

These numbers compare two complete storage designs. They group and compress data differently. We did not isolate the cause of the size difference. We tested local files with a warm cache. We did not test S3, concurrent users, ongoing writes or DataFusion.

[Run the same tests and see the SQL](../../study/iceberg/README.md)
