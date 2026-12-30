# Is our trace store faster than ClickHouse?

**For small runs, yes. For large runs and word searches, no.** Our store uses 363 MB for all 626,278 Exgentic steps. The best ClickHouse design uses 1.31 GB, or 1.07 GB without its word index. ClickHouse still opens very large runs and answers summaries faster. Its word index makes searches far faster.

`tracestore` is our Rust program. It uses DataFusion, a library that runs SQL. Our store saves each repeated message once per run. The ClickHouse design is the one from [Stage 1.5](../split/README.md): a full table sorted by run and a small table sorted by time.

## Our store and ClickHouse's own tables

Times are medians in milliseconds, up to the last byte of the answer. The program and the storage both differ here.

| Question | ClickHouse | Our store |
|---|---:|---:|
| Open a full run, 15 runs | 11.7 | 8.8 |
| Open a full run, the 3 from the group of largest runs | 94.2 | 381.8 |
| List the steps of a run | 5.2 | 5.2 |
| Summarize five minutes | 4.8 | 4.4 |
| Summarize each model | 23.7 | 37.2 |
| Find the 20 most expensive sessions | 16.1 | 22.2 |
| Find the newest 20 steps with `error` | 13.1 | 606.0 |
| The same search without ClickHouse's word index | 57.5 | 606.0 |
| Find the 12 steps with `walrus` | 6.6 | 3,335.8 |
| The same search without ClickHouse's word index | 4,369.6 | 3,335.8 |

Our store opened 8 of the 15 runs faster. Each of those answers was smaller than 0.7 MB. ClickHouse won on all 7 answers of 1.2 MB or more. The largest answer was 271 MB: 278 ms in ClickHouse and 1,222 ms in our store.

Much of that gap comes from sending the answer. For the run with 1,214 steps, our store took 77 ms to run the query and 382 ms to run it and send 93 MB of text. ClickHouse took 23 and 94 ms.

Treat differences below one millisecond as equal. The two programs send answers in different ways.

## The same Iceberg files in both programs

An Iceberg snapshot is a fixed list of Parquet data files. Here only the program that reads them changes.

| Question | ClickHouse | DataFusion's Parquet reader | iceberg-rust library |
|---|---:|---:|---:|
| Open a full run, 15 runs | 22.5 | 22.5 | 20.6 |
| List the steps of a run | 11.3 | 7.6 | 5.7 |
| Summarize five minutes | 18.8 | 17.4 | 57.4 |
| Summarize each model | 46.1 | 49.0 | 137.3 |
| Find the 20 most expensive sessions | 23.7 | 25.7 | 76.2 |
| Find the newest 20 steps with `error` | 154.3 | 975.5 | 35,869.4 |
| Find the 12 steps with `walrus` | 5,163.1 | 5,197.2 | 37,058.1 |

ClickHouse and DataFusion's own reader were close on most questions. The iceberg-rust library was much slower when a question needed many rows.

ClickHouse stores UTC times in these files, but its Iceberg metadata says the times have no zone. iceberg-rust would then skip files that it needs. `tracestore` corrects the type and lets DataFusion filter by time. So iceberg-rust cannot skip files in the five-minute question.

## What does storing each message once save?

We built a second store with the same settings that keeps every input whole.

| | Whole inputs | Shared messages |
|---|---:|---:|
| Files | 446 MB | 363 MB |
| Largest memory use of `tracestore` | 1.78 GB | 0.85 GB |
| Open a full run, 15 runs | 10.1 ms | 8.8 ms |
| Open a full run, without sending it | 6.7 ms | 7.7 ms |
| Find the newest 20 steps with `error` | 2,598.3 ms | 606.0 ms |
| Find the 12 steps with `walrus` | 2,708.0 ms | 3,335.8 ms |

Sharing saved 19% of the disk space. Most of the space saved over ClickHouse comes from the Parquet files: the plain Iceberg copy is already 402 MB.

## What to improve next

1. **Search the shared messages directly.** The search now rebuilds every input and then looks for the word. A trial that only checked the shared messages for `walrus` took about 0.29 seconds. It did not find the steps that use them or search the other text fields, so it is not a complete answer.
2. **Send large answers faster.** Try more than one thread to write the text.
3. **Try a word index.** It gives ClickHouse most of its lead in searches. It uses 249 MB.

## How we checked

- All designs gave the same answers, byte for byte, in every comparison. The test stops if one differs. It also checks the number of steps in each run.
- All designs held 626,278 rows from snapshot 676963377427671072. File checksums and ClickHouse's table parts were the same before and after each test.
- We used 15 runs from 10 to 1,214 steps, 16 five-minute periods, five rounds of each summary and one word per search. We asked each question once to warm the files, then timed it three times. We changed which design went first.
- We took the median of the three repeats, then the median of the examples. There are 2,436 timed queries.
- We ran one query at a time on 4 ARM cores and 23 GB of memory. No build ran at the same time.

`error` is common. ClickHouse stops reading text when newer matches fill the list of 20. With that feature off, the search without the index took 4.6 seconds. We added `walrus` after we saw this. It appears in only 12 steps, so the list never fills.

## Limits

- One data set, one machine, local files, warm caches and one user. We did not test S3, new data that arrives during a query, or several users.
- Each search uses one word, and there are only three runs in the group of largest runs.
- ClickHouse answers over local HTTP. `tracestore` answers over pipes.
- We used ClickHouse's default query settings, with its query cache and query condition cache off.
- We measured memory in a separate short run for each `tracestore` design. We did not measure ClickHouse's memory, so do not compare the two.
- ClickHouse can also read our files (`clickhouse_store` in the tables). We did not write a word search for that.

[Summary](summary.tsv) · [Every measurement](measurements.tsv) · [Disk use](sizes.tsv) · [Memory use](memory.tsv) · [Main test conditions](environment.json) · [`walrus` test conditions](environment-rare.json) · [Run the test](../../study/stage2/README.md)
