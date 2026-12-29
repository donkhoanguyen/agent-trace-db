# Where does ClickHouse get slow on agent traces?

The [first experiment](../exgentic/README.md) timed one trace. This one times 15 traces of different sizes, then tests a projection, a materialized view, compression and a second dataset.

**Short answer.** Sort order matters most. ClickHouse handled nearly every query here in under 50 ms when the table was sorted for it. The weak spot is wanting two sort orders at once, and it gets worse as traces get bigger.

## Fetching a whole trace

Exgentic, 626,278 spans, all stored payloads returned. Each number is the median over the traces in that group.

| Trace size | Sorted by time | Time + projection | Sorted by trace |
|---|---:|---:|---:|
| All 15 traces | 40.1 ms | 32.2 ms | **10.4 ms** |
| 10 to 19 spans | 20.9 ms | 14.8 ms | **9.8 ms** |
| 77 to 154 spans | 83.1 ms | 78.0 ms | **11.7 ms** |
| 805 to 1,214 spans | 626.6 ms | 618.2 ms | **111.4 ms** |

Trace order won on all 15 traces, by 1.8x to 9.0x (median 3.3x).

**Why the projection barely helped.** It is a small index (about 1 MiB) from trace ID to row position. It cut the rows checked from 626,278 to a median of 1,986. But the time layout already found matching rows cheaply by reading only the ID column. The expensive part is the payloads. One trace's spans are scattered across the table, and ClickHouse decompresses the blocks around each one. For the largest traces both time layouts read about 2.7 GB. The projection cannot move the payloads closer together.

By default ClickHouse did not use this projection. The table is under the 1,000,000-row threshold (`min_table_rows_to_use_projection_index`), and reading in time order was preferred. The timings above lower that threshold and turn off `optimize_read_in_order` for all three layouts.

## The cost of choosing one order

| Query | Order that suits it | Other order |
|---|---:|---:|
| Whole trace (Exgentic) | trace, **10.4 ms** | time, 40.1 ms |
| Five-minute window (Exgentic) | time, **4.2 ms** | trace, 13.0 ms |
| One session (AgentLogs) | session, **11.2 ms** | model, 15.0 ms |
| Filter by one model (AgentLogs) | model, **6.4 ms** | session, 35.5 ms |

No order wins both queries in a pair. Keeping both full Exgentic tables takes 3.88 GB, against 1.30 GB for trace order alone.

AgentLogs has 4.8 million events with smaller payloads, so its lookup gap is narrower. Session order won 14 of 15 lookups.

## Daily totals

A materialized view keeps running totals as rows arrive. It answered in 2.3 ms, against 8.4 ms from the raw rows, and all 72 day/model totals matched. The raw side is a narrow table of 360,705 calls, so the view saves only a few milliseconds at this size.

## Compression

Same 39,289 rows (1.53 GB of input messages), written in both orders with both codecs.

| Codec | Sorted by time | Sorted by trace | Saved by sorting |
|---|---:|---:|---:|
| LZ4 | 437.0 MB | 408.5 MB | 7% |
| ZSTD(3) | 101.8 MB | **69.5 MB** | 32% |

Agent calls resend earlier context, so neighbouring spans in a trace probably share long stretches of text. That would explain why sorting helps ZSTD more than LZ4, but we did not test the cause.

## What this means for Stage 2

A new engine has little to gain on daily totals, model filters or small trace lookups. Those already take milliseconds.

The target worth trying is **fast trace lookups and fast time windows without storing payloads twice**, especially for traces with 800+ spans. Success would mean matching 111 ms and 4.2 ms together, in less than 3.88 GB.

There is a fair ClickHouse rival to test first. Keep a narrow time-ordered table for filtering and one trace-ordered table for payloads. We have not measured it. If it hits the target, a new engine needs a different justification.

## Limits

- One shared 4-core ARM VM, warm caches, one query at a time, no writes during the test. Nothing here says how ClickHouse behaves under load or from cold storage.
- 15 traces per dataset. Each size group has three, so read those rows as examples.
- Large traces vary a lot. Trace order took 28.5 to 247.7 ms on the biggest three. Response size also differs, up to about 340 MB.
- AgentLogs is 32 of 505 files. Some sessions continue in files we did not load. Its events are not spans.
- Exgentic compression used one load per case. Load times in `codecs.tsv` include reading the source, so do not use them to compare codec speed.

## Files and rerunning

[Summary](summary.tsv), [raw timings](measurements.tsv) (315 queries), [compression](codecs.tsv), [storage](storage.tsv). The raw `iteration` column is the item number times 10, plus the repeat (1 to 3). Every layout had to return identical rows, checked by hash, or the run stopped. ClickHouse 26.12.11.7.

Load the [full Exgentic dataset](../../README.md#full-experiment) first, keep the server running, then

```sh
scripts/load-agentlogs
scripts/prepare-study
python3 -B study/run.py > results/study/measurements.tsv
python3 -B study/codecs.py > results/study/codecs.tsv
.local/bin/clickhouse local --input-format TSVWithNames \
  --queries-file study/summary.sql < results/study/measurements.tsv > results/study/summary.tsv
```

AgentLogs is by [RISEN Lab](https://huggingface.co/datasets/risenlab/agentlogs), CC BY 4.0. No payloads or IDs are published here.
