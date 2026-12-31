# Finding the ClickHouse design to beat

[Stage 1](stage-1.md) left us with a poor choice. Sort the table by run, and opening a run is fast. Sort it by time, and questions about a short period are fast. Keep both, and you store everything twice.

It would be easy to beat a wasteful ClickHouse setup, and it would prove nothing. So before we built our own database, we looked for a better ClickHouse design. We ran four small experiments on all 626,278 steps of the Exgentic data. A step is one action in an agent run, such as a model call.

**The best design keeps the full text once, sorted by run, and adds a small table sorted by time.** It uses 1.31 GB instead of 3.88 GB and stays fast for both questions.

## A small second table is enough

Questions about a period need times, model names, errors and token counts. They do not need the messages. So we copied only eight short fields into the second table. It takes 16.3 MB.

| Design | Disk space | Open a run | Summarize five minutes |
|---|---:|---:|---:|
| Full table by time | 2.58 GB | 38.3 ms | 4.1 ms |
| Full table by run | 1.30 GB | 10.7 ms | 12.8 ms |
| Both full tables | 3.88 GB | 10.7 ms | 4.1 ms |
| **Full table by run, small table by time** | **1.31 GB** | **10.7 ms** | **4.2 ms** |

Our database had to compete with that last row. [See the test](../results/split/README.md).

## Iceberg saves space but opens runs more slowly

Apache Iceberg describes a table made of ordinary Parquet files. Other programs can read the same files, so you are not tied to one database. MergeTree is ClickHouse's own format.

| Sorted by run | MergeTree | Iceberg |
|---|---:|---:|
| Disk space, without the word index | about 1,049 MB | 404 MB |
| Open a run | 10.3 ms | 16.2 ms |
| Summarize each model | 23.9 ms | 39.4 ms |
| Find the newest 20 steps with `error` | 11.6 ms with its index | 80.9 ms |

Iceberg used less than half the space. That surprised us, and it matters for reading [Stage 2](stage-2.md): our store also uses Parquet files, so much of its size advantage comes from the format and not from our own ideas. We did not find out which part of the format saves the most. [See the test](../results/iceberg/README.md).

## Most of the text is a repeat

Many agents send the whole conversation again with every request. We cut each input between its messages and counted the pieces. **95% of the input text had already appeared earlier in the same run.**

Compression removes much of that, but not all. Complete inputs sorted by run took 852 MB after compression. Saving each message once per run took 155 MB. We rebuilt all 335,077 inputs from the pieces, and every one matched the original.

Sharing messages between different runs saved only another 13 MB. So we kept the simpler rule: save each message once per run. This became the main idea of our store.

This test measured one column, without the cost of opening a run. In a full Parquet store the saving was smaller: [19%](stage-2.md#what-we-found). [See the test](../results/context/README.md).

## Repeated text is not repeated work

A prompt that contains old messages is normal. An agent that runs the same search twice might be wasting a step. We looked for the second kind.

A simple rule finds far too much. It flagged about one tool call in ten, but many of those were retries, or checks after a change. Only 3,574 of 254,992 calls returned the same result with no visible change in between. The clearest group was 679 repeated searches.

We also found a common routine in coding tasks: read, change, read again.

We could not yet say whether the repeats were wasteful or the routine was useful. We also made mistakes here. Some logs had lost the search text, so different searches looked the same. And the success flag we used does not mean that the bug was fixed. [Stage 3](stage-3.md) found both problems and corrected them. [See the corrected study](../results/workflows/README.md).

## What this changed

We went into [Stage 2](stage-2.md) with a stronger opponent and one idea to test. The opponent was the 1.31 GB ClickHouse design. The idea was to save each message once per run.

All of these tests used one machine, local files already in memory and one query at a time. They did not cover new data arriving during a query.

Next: [building our own store](stage-2.md)
