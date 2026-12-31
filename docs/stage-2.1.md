# Finishing the trace store

**Our store now accepts new data, searches with an index and opens runs faster than ClickHouse. ClickHouse is still the better general choice.** It is faster for totals, for common words and while new data arrives. It also used slightly less space on two of our three data sets.

[Stage 2](stage-2.md) ended with a list of gaps. Large runs and word searches were slow. The store could not add steps. We had not tested S3, several users or other data. Stage 2.1 closed those gaps or measured them.

## Where each program wins

Times are median milliseconds on all 626,278 Exgentic steps. The [results](../results/stage2.1/README.md) list the test conditions.

| Task | ClickHouse | Our store | Faster |
|---|---:|---:|---|
| Open a full run, 15 runs | 11.70 | 8.03 | Ours |
| Open a 271 MB run | 246.1 | 159.0 | Ours |
| Find a rare word | 6.56 | 6.96 | Equal |
| Find a common word | 12.14 | 31.14 | ClickHouse |
| Summarize each model | 23.15 | 38.07 | ClickHouse |
| Find the 20 most expensive sessions | 16.11 | 22.59 | ClickHouse |
| Open a run while new steps arrive | 13.83 | 14.90 | ClickHouse |

## What we changed

### Search

The old search rebuilt every input and then looked for the word. The new search looks at each saved message once and finds the steps that use it.

Each part of a store also gets a word index. This is a sorted list of words with the messages that contain them. It uses 123 MB, about half the size of ClickHouse's index. A search for `walrus` went from 3,080 to 6.3 ms in the [speed test](../results/stage2.1/speed/README.md).

The index has a cost. It adds 13 seconds to a 77-second build and makes appends slower. If you leave it out, a search for `the` takes about twice as long as it did in Stage 2.

### Large runs

The old code copied the rebuilt text again when it sorted the steps. The new code sorts first and joins the messages last. It prepares each repeated message once and uses several cores. The largest run went from 1,184 to 159 ms over TCP.

### New steps

`append` adds a batch as a new part. A part is one complete folder of files. A step that is already stored is skipped if it is identical. If any field differs, the store refuses the whole batch.

Many small parts make queries slow. With 127 parts, a full run took 170 ms. So `append` now merges small parts by itself. After the same 126 batches, the store had 3 parts and a full run took 10.8 ms.

We stopped the writer 65 times at different points in the [write tests](../results/stage2.1/writes/README.md). No stored step was lost, and every retry worked. We did not test a power cut.

An append waits for the merges that it starts. Most appends of 1,000 steps took about 0.26 seconds. The one with the longest chain of merges took 3.75 seconds.

### S3 and several users

The program can read a store on S3 and answer questions over HTTP. We used a local copy of the S3 service with a delay on each request. This is not a test of Amazon S3.

- With a 20 ms delay, a full run took 81 ms. ClickHouse took 216 ms from its tables on S3, and 15 ms when it kept a local cache. Our store has no such cache.
- Searches on S3 do not use the word index yet. A search for `walrus` took 4.7 seconds. ClickHouse took 0.1 seconds.
- With 64 users and some searches, our store answered 206 questions per second. ClickHouse answered 192, or 212 with its best setting. Our store used 0.24 GB of memory at its peak and ClickHouse used 1.6 GB.
- With 64 users and no searches, ClickHouse answered more: 268 against 212.

### Other data

Saving each message once is our main idea. It depends on the data:

| Data | Space saved by saving messages once | Our store, bytes | ClickHouse, bytes |
|---|---:|---:|---:|
| Exgentic | 19% | 362,798,494 | 1,064,984,929 |
| SWE-agent | 3.2% | 554,659,301 | 524,478,828 |
| AgentLogs, sample | 0.25% | 1,401,030,559 | 1,353,084,067 |

None of these sizes includes a word index. The AgentLogs sample has 4.8 million of the 75.6 million events. In Exgentic, each request repeats the conversation so far. The other two sets repeat much less text within a run, so there is little to save.

Our store still opened single runs faster on both: 4.14 against 8.27 ms for SWE-agent and 5.22 against 12.19 ms for AgentLogs.

## Should you use it?

Use ClickHouse if you need one database for many kinds of questions. Our store can help if you mostly open single runs, your agents resend the whole conversation and you want small files and low memory use.

It is a research program. The HTTP server has no login and accepts connections from the same machine only.

## Try it

First [load the data, make the Iceberg copy and build a store](stage-2.md#try-it). A new build includes the word index. For a store from Stage 2, run `index` once to add it. In the `append` command, use your own Parquet file with the same fields.

```sh
cargo build --release --locked -p tracestore
T="target/release/tracestore --store .local/input/store"
$T index
$T search walrus
$T append --from new-steps.parquet
$T verify
$T http --listen 127.0.0.1:8080
```

## What is still missing

- Search on S3 with the word index, and a local cache for S3.
- Appends to S3 stores and to stores with other columns.
- Merges in the background, so that an append does not wait.
- Faster totals. One reader setting cut model totals from about 39 to 29 ms, but made small runs three times slower.
- Tests on Amazon S3, on more than one machine, over many hours and with a power cut.
- All 75.6 million AgentLogs events.

We chose the questions ourselves. We have not checked them with people who investigate agent runs. We think that matters more now than a few milliseconds. The next useful step is to use the traces to find [repeated work and good routines](../results/workflows/README.md), and then test whether that helps agents.
