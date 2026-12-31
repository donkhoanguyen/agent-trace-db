# Stage 2.1 tests of tracestore and ClickHouse

[Repeat the tests](../../../study/stage2.1/proof/README.md). Both programs ran on the same
four-core Linux ARM64 machine with 23 GiB of RAM and no swap. The clients used HTTP on
loopback. Times include reading the complete tab-separated reply. We compared the bytes
of each answer by digest. ClickHouse had its query and query condition caches off.
The [questions](../../../study/stage2/README.md#questions) use all 626,278 Exgentic steps
unless stated otherwise. The store here predates the separate Stage 2.1 search changes.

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
