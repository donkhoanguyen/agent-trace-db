# Stage 2.1 tests of tracestore and ClickHouse

[Repeat the tests](../../../study/stage2.1/proof/README.md). Both programs ran on the same
four-core Linux ARM64 machine with 23 GiB of RAM and no swap. The clients used HTTP on
loopback. Times include reading the complete tab-separated reply. We compared the bytes
of each answer by digest. ClickHouse had its query and query condition caches off.
The [questions](../../../study/stage2/README.md#questions) use all 626,278 Exgentic steps
unless stated otherwise. We timed the [release build at 9f09d8a](https://github.com/donkhoanguyen/agent-trace-db/commit/9f09d8a46250abdc0d0807caaa7647f91bd51a66).
It predates the separate Stage 2.1 search changes. After adding HTTP statement restrictions,
conditional S3 reads and the step identity check from Writes, we rechecked one example
of each S3 question and both mixes with 64 clients. All answers matched. We did not
repeat the full timing series on that build.

## S3 on one machine

**This is a local imitation of S3.** It measures the effect of request delay. It cannot
predict Amazon S3 throughput, variability or cost. VersityGW 1.12.0 served local files.
A proxy added a fixed wait to each request and counted requests and response body bytes.
Parallel requests can overlap. The proxy and both servers shared the same CPU and disk.

[Raw S3 readings](remote.tsv) include one warm-up per example (repeat 0). The table
shows medians in milliseconds over the next three replies per example. The last three
columns all use 20 ms delay. ClickHouse read its own tables on an S3 disk, those tables
with a 4 GiB local disk cache, or the store's Parquet files through its S3 function.
The disk cache persisted between delays. We wrote no search over the two Parquet files
in ClickHouse. Its native tables have a word index.

| Question | Store 0 ms | Store 20 ms | Store 50 ms | Native 20 ms | Cached 20 ms | Same files 20 ms |
|---|---:|---:|---:|---:|---:|---:|
| Full run | 19.80 | 81.33 | 170.10 | 215.88 | 14.92 | 179.87 |
| Run without text | 9.80 | 50.41 | 110.52 | 59.43 | 5.69 | 73.64 |
| Five minutes | 8.88 | 49.42 | 109.63 | 30.62 | 4.85 | 73.00 |
| Model totals | 117.40 | 499.81 | 1104.71 | 145.80 | 27.00 | 337.53 |
| Costliest sessions | 70.94 | 261.52 | 562.32 | 94.87 | 18.25 | 540.71 |
| Find error | 798.15 | 1389.39 | 2452.05 | 92.19 | 15.59 | — |
| Find walrus | 3621.90 | 4728.53 | 6399.54 | 110.10 | 10.08 | — |

At 20 ms a full run took a median of 4 GETs and 1,811,651 bytes in tracestore.
ClickHouse used 55 GETs and 764,998 bytes from native tables. It used 3 GETs, 4 HEADs
and 10,284,434 bytes from the same files. A GET reads data. A HEAD asks about a file.
The store remembers file sizes and reads ranges of the message file. Repeated lookups
needed no HEAD. The cached native design usually needed no remote reads at all.

Fewer requests did not always mean faster answers. For model totals, tracestore made
78 GETs for 7,518,318 bytes. ClickHouse made 143 for 6,870,999 bytes and finished sooner.
The rare word took 261 GETs and 366,100,199 bytes in tracestore. The native index needed
57 GETs and 7,710,406 bytes. Counts cover the proxy during each query. Background reads
can overlap, especially while opening. A cancelled transfer can leave uncounted bytes.

A [small trial](readers.txt) at 20 ms raised DataFusion's partition count from 4 to 16.
Model totals fell from 501.2 to 180.6 ms on the second pass. Peak resident memory across
the five questions rose from 749 to 1880 MiB. At 64 partitions it reached 3263 MiB.
The same process ran each setting in turn, so later peaks can include retained memory.
We kept the default of four here because several clients can run searches together.

## Several clients

Each client kept an HTTP connection and asked its next question after the previous answer.
The same seeded list ran three times per design and client count. We rotated design order,
warmed every distinct question and compared each reply with its ClickHouse digest.
[All 27,648 measured requests](users.tsv) succeeded and matched. See also the
[breakdown by question](by-question.tsv).

The first list had 512 requests. It included run lookups with and without text, five-minute
periods, model totals and session costs. It excluded the three largest full replies.
The second list had 256 requests including 12 searches for error. ClickHouse used four
threads per query by default. Giving each query one thread usually improved throughput
once several clients were active. The store ran up to four queries at once.

Each cell gives **queries per second / median ms / 95th percentile ms / peak MiB**.
The 95th percentile is the time that about 95% of replies met. Each figure is the median
of three rounds. Peak memory is the server process's high-water mark for resident memory.
We reset it through Linux `clear_refs` before each client count.

| Mix | Clients | Store | ClickHouse | ClickHouse one thread |
|---|---:|---:|---:|---:|
| Lookups | 1 | 96.00 / 5.69 / 37.78 / 201 | 117.11 / 5.06 / 23.59 / 806 | 95.16 / 5.09 / 35.90 / 760 |
| Lookups | 4 | 221.43 / 10.85 / 56.90 / 271 | 246.22 / 11.55 / 45.95 / 922 | 298.77 / 7.80 / 44.86 / 860 |
| Lookups | 16 | 226.84 / 64.62 / 128.65 / 283 | 248.44 / 47.06 / 164.54 / 1246 | 299.75 / 38.08 / 141.48 / 1106 |
| Lookups | 64 | 212.23 / 276.43 / 368.59 / 307 | 226.08 / 193.13 / 644.32 / 1850 | 267.89 / 153.56 / 539.16 / 1728 |
| With search | 1 | 26.69 / 6.09 / 52.73 / 713 | 115.97 / 5.03 / 23.33 / 759 | 94.29 / 5.12 / 34.18 / 758 |
| With search | 4 | 34.71 / 26.22 / 244.95 / 1859 | 249.77 / 11.43 / 45.51 / 880 | 295.71 / 8.29 / 39.85 / 835 |
| With search | 16 | 36.16 / 191.65 / 1941.36 / 2026 | 251.30 / 48.64 / 148.77 / 1131 | 287.13 / 43.77 / 142.22 / 1036 |
| With search | 64 | 34.83 / 1142.21 / 3137.60 / 2042 | 204.39 / 218.48 / 654.78 / 1621 | 232.96 / 191.00 / 600.22 / 1530 |

At 64 clients, the store had a shorter 95th percentile for lookups than either ClickHouse
setting. ClickHouse completed more requests per second. Adding searches cut store throughput
from 212.23 to 34.83 queries per second and pushed its 95th percentile above three seconds.

In a separate [burst of 64 requests](burst.tsv), both servers returned all three largest
runs repeatedly without errors. Peak memory was 2,125,438,976 bytes for the store and
8,819,982,336 for ClickHouse. A second burst sorted all tool results and discarded the
output. This was a survival test only. ClickHouse hit its 12,000,000,000-byte server limit
and failed 63 requests. The store completed all 64 in 38.516 seconds, with a peak of
4,988,379,136 bytes. Its 4096 MiB pool covers only tracked allocations. With just 16
waiting places and 4 running queries it refused 44 of 64 in each burst. Every server
answered the next small query.

## SWE-agent and AgentLogs

[Every field matched](verify.txt) in the shared-message and whole-input stores for each
sorted export. SWE-agent has 4,311,283 steps across 80,036 attempts. Its numeric run ID
became decimal text. It has no step timestamps or span IDs, so the order uses step number.
AgentLogs has 4,800,000 events across 38,297 sessions in the **32-file sample**. We did
not test all 75.6 million events. Its time can be missing. We used the entry index and
preserved nullable millisecond times. The summary in each layout starts with model.
These stores support SQL reads. Append and compaction require the original layout.

[Disk bytes](sizes.tsv) include all store files. The ClickHouse comparison adds a small
model table to the full run or session table. The separate full model table is an
alternative ordering.

| Data | Shared messages | Whole inputs | ClickHouse full + small | Full model alone |
|---|---:|---:|---:|---:|
| SWE-agent | 554,659,301 | 573,117,218 | 524,478,828 | 520,614,403 |
| AgentLogs | 1,401,030,559 | 1,404,476,096 | 1,353,084,067 | 1,631,248,346 |

Saving messages once cut disk use by only 3.22% and 0.25%. Both whole-input stores
answered single-run questions faster. ClickHouse won every model comparison. Rebuilding
the text to sum its length was especially expensive.

[Median ms](other.tsv) over three repeats after warm-up. We used 15 attempts, 15 sessions,
three SWE-agent models and five repetitions of the same AgentLogs model. Counts use the
same store summary regardless of how the text is saved.

| Question | Shared | Whole | ClickHouse run or session | Full model | Small model |
|---|---:|---:|---:|---:|---:|
| SWE attempt | 4.14 | 3.65 | 8.27 | 8.91 | — |
| SWE counts and text bytes by role | 869.92 | 353.41 | 44.13 | 9.94 | — |
| SWE counts by role | 13.55 | same | — | 6.30 | 6.63 |
| AgentLogs session | 5.22 | 4.61 | 12.19 | 16.27 | — |
| AgentLogs model events | 13.27 | same | 36.84 | 6.87 | 6.88 |

## Five copies and server memory

We prefixed each run and session ID with the copy number. We shifted both timestamps
by 120 days per copy. [All 3,131,390 rows matched](verify.txt). The text repeats, so
the copies tell us nothing about compression on new data. We asked for the same runs
and periods in the middle copy. Model totals, session ranking and searches cover all
copies. The rare word now fills the 20-row limit. One copy returns only 12 rows.

Cells show [median ms](memory.tsv) over three repeats after warm-up / [peak resident
MiB](peaks.tsv). Each question and size got a new process. We read Linux VmHWM after
all its examples, including warm-ups. This includes the server itself and any retained
memory. ClickHouse started around 550 MiB and tracestore around 37 to 46 MiB. The
separate ClickHouse query log measures tracked allocations and excludes server overhead.

| Question | Store 1× | Store 5× | ClickHouse 1× | ClickHouse 5× |
|---|---:|---:|---:|---:|
| full | 10.33 / 949 | 9.73 / 842 | 12.20 / 970 | 13.60 / 1123 |
| trace | 4.95 / 73 | 5.11 / 83 | 4.85 / 565 | 4.86 / 581 |
| window | 4.38 / 69 | 4.33 / 79 | 4.04 / 560 | 4.08 / 565 |
| stats | 39.80 / 98 | 169.00 / 180 | 29.40 / 588 | 109.80 / 645 |
| sessions | 22.27 / 76 | 85.71 / 99 | 19.24 / 586 | 75.38 / 613 |
| token | 622.54 / 694 | 1247.04 / 650 | 12.07 / 571 | 34.79 / 573 |
| rare | 3048.88 / 737 | 14682.92 / 805 | 5.95 / 557 | 10.73 / 564 |

Run and time lookups changed little. Model totals took about four times as long in
both programs. The store's rare-word scan took nearly five times as long. Peaks include
the largest example and can vary with scheduling. The lower full-run peak on five
copies does not establish a memory saving.

## Cold file reads

[Median ms after dropping cached pages](cold.tsv) use the first five examples each for
full runs, traces and windows, plus one example per other question. Each ran three
times per condition. Warm means we just asked the same question. Files means we asked
Linux to evict the data with `POSIX_FADV_DONTNEED`. Restart also reopened the server
before timing the query. Startup time is excluded.

| Question | Store warm | Files | Restart | ClickHouse warm | Files | Restart |
|---|---:|---:|---:|---:|---:|---:|
| Full run | 13.32 | 24.35 | 33.88 | 12.65 | 47.15 | 60.07 |
| Run without text | 6.25 | 12.17 | 15.78 | 5.28 | 16.45 | 23.32 |
| Five minutes | 4.76 | 8.82 | 10.57 | 4.85 | 9.76 | 12.03 |
| Model totals | 38.28 | 93.49 | 103.79 | 32.70 | 41.31 | 52.03 |
| Costliest sessions | 21.81 | 45.32 | 48.03 | 21.47 | 26.47 | 33.20 |
| Find error | 611.00 | 1849.97 | 824.36 | 12.40 | 25.08 | 38.26 |
| Find walrus | 3727.61 | 5162.38 | 3984.57 | 6.88 | 12.28 | 24.39 |

Linux `mincore` reported at most 0.36% of the files resident before the 114 file
tests and 0.44% before the 114 restart tests. The process disk counters also rose.
The virtual disk can still cache data. These numbers describe Linux file cache
eviction only. Search varied enough that restarting sometimes appeared faster.
