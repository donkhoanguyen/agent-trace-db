# Is the finished trace store faster than ClickHouse?

**For opening a run, yes. For totals and common words, no.** Our store opened all 15 test runs faster than ClickHouse when both sent the answer over a local TCP connection. It uses 485 MB with its word index. ClickHouse uses 1.31 GB with its own.

We merged the four parts of Stage 2.1, built a new store from the combined code and ran the Stage 2 questions again. `verify` matched every field of all 626,278 steps with the source. All answers were the same, byte for byte.

## Times

Median milliseconds, up to the last byte of the answer. Lower is better.

| Question | ClickHouse, own tables | ClickHouse, Iceberg files | Our store in Stage 2 | Our store now |
|---|---:|---:|---:|---:|
| Open a full run, 15 runs | 11.70 | 21.24 | 8.8 | **8.03** |
| Open a full run, the 3 from the group of largest runs | 87.10 | 206.95 | 381.8 | **60.89** |
| List the steps of a run | 4.90 | 11.07 | 5.2 | 5.24 |
| Summarize five minutes | 4.71 | 19.05 | 4.4 | 4.94 |
| Summarize each model | **23.15** | 44.88 | 37.2 | 38.07 |
| Find the 20 most expensive sessions | **16.11** | 22.96 | 22.2 | 22.59 |
| Find the newest 20 steps with `error` | **12.14** | 90.38 | 606.0 | 31.14 |
| Find the 12 steps with `walrus` | 6.56 | 5,028.45 | 3,335.8 | 6.96 |

Treat differences below one millisecond as equal. So the two programs are equal on lists of steps, five-minute summaries and `walrus`.

The Stage 2 column comes from the [earlier test](../stage2/README.md), which sent our answers through a pipe. The other columns come from one new test over TCP. For a before and after comparison over the same connection, read the [speed test](speed/README.md).

The connection matters for large answers. Through a pipe, our store won 13 of 15 runs and lost the two largest. The 271 MB run took 305.2 ms through a pipe and 159.0 ms over TCP. ClickHouse took 246.1 ms in the TCP test.

## Disk space

| | ClickHouse, own tables | Our store |
|---|---:|---:|
| Data | 1,064,984,929 | 362,799,277 |
| Word index | 248,534,109 | 122,643,927 |
| Total bytes | 1,313,519,038 | 485,443,204 |

The plain Iceberg copy uses 402,404,665 bytes and has no word index. Most of our saving over ClickHouse's own tables comes from the file format.

This saving did not repeat on other data. ClickHouse used 5% less space than our store on SWE-agent and 3% less on a sample of AgentLogs. See the [other data sets](proof/README.md#swe-agent-and-agentlogs).

## The other tests

| Test | What it covers |
|---|---|
| [Writes](writes/README.md) | New steps, automatic merges, queries during writes, stopped writers |
| [Speed](speed/README.md) | Word index, large answers, 64 clients with searches |
| [Proof](proof/README.md) | S3, several clients, other data sets, five copies, memory, cold files |

These tests ran on earlier commits. Each page names its commit. We did not repeat the S3, cold file and five-copy tests with the new search code.

## How we checked

- Commit `9302263`, with every Stage 2.1 change merged. We built a new store in 88 seconds.
- `cargo fmt`, clippy with warnings as errors, 58 release tests and 28 Python tests passed.
- The test timed 15 runs, 16 five-minute periods, five rounds of each summary and one word per search. Each question ran once to warm the files, then three times.
- One client asked one question at a time on 4 ARM cores. All files were local.

[TCP summary](final/tcp/summary.tsv) · [Pipe summary](final/pipe/summary.tsv) · [Disk use](final/tcp/sizes.tsv) · [Test conditions](final/tcp/environment.json)

To repeat the test, build a store at `.local/input/stage21_final` and run:

```sh
for c in tcp pipe; do
  flock .local/stage2-build.lock python3 -B study/stage2/bench.py --store stage21_final \
    --connection $c --out .local/stage21-final/$c \
    --designs clickhouse_split clickhouse_iceberg datafusion_store
done
```
