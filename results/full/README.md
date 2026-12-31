# What changed when we used every file?

The clearest trade-off came from AgentLogs. To read one session, it helped to keep that session's events together. To answer a question about one model, it helped much more to keep that model's events together. The same model query took **539.2 ms** in session order and **22.8 ms** in model order.

We checked how ClickHouse stored **every run**. We timed individual lookups for **15 examples from each data set**. The times below describe those examples.

## How often did one run fit in one group of rows?

ClickHouse uses an index to skip groups of rows. It calls each group a granule. We used the [actual group boundaries](../../study/groups.sql) in each table to count how many groups held steps from each run.

| Data set | Files | What we counted | Run or session first | Other order |
|---|---:|---|---:|---:|
| Exgentic | 9 of 9 | 10,581 traces with 626,278 steps | 84.66% | 35.51% by time |
| AgentLogs | 505 of 505 | 624,668 sessions with 75,631,136 events | 88.33% | 5.33% by model |
| SWE-agent | 12 of 12 | 80,036 attempts with 4,311,283 messages | 99.36% | 99.35% by model |

On SWE-agent, each attempt used one model. Sorting by model and then by attempt still kept the messages together. Only eight more attempts fit in one group when we put the attempt ID first.

On AgentLogs, the model field belongs to each event. Some events have no model name. Putting the model first can split one session across several groups.

The [counts](groups.tsv) describe where the steps are. ClickHouse may check extra groups to find them. Group sizes also vary between tables. Compare the two orders within each data set.

## How long did the queries take?

These are median server times. For each lookup we took the middle of three times, then the middle across 15 examples.

| Question | Run or session first | Other order |
|---|---:|---:|
| Read a full Exgentic trace | 10.5 ms | 43.9 ms by time |
| Read one of the three largest Exgentic traces | 110.9 ms | 628.6 ms by time |
| Summarize five minutes of Exgentic steps | 12.7 ms | 4.2 ms by time |
| Read an AgentLogs session | 5.3 ms | 9.0 ms by model |
| Summarize AgentLogs events for `gpt-5.3-codex` | 539.2 ms | 22.8 ms by model |
| Read a SWE-agent attempt, first round | 7.5 ms | 8.3 ms by model |

The model query checked all 75,631,136 events in session order. In model order it checked 1,507,328. That explains much of the [difference in time](study-summary.tsv). Other models can have different results, especially when they account for most events.

The small SWE-agent advantage held across [round one](swe-1-summary.tsv), [round two](swe-2-summary.tsv) and [round three](swe-3-summary.tsv). We used the same 15 attempts each time. The [first-file test](../swe/README.md) showed no clear advantage. The larger tables and the selected attempts both changed.

## Did the other ClickHouse features help?

- An extra index on run ID cut the median Exgentic lookup from 43.9 to 30.7 ms in time order. For the three largest traces it took 645.1 ms. The index tells ClickHouse where to look, but the text stays in place.
- Saving daily totals as calls arrived cut the query from 8.5 to 2.2 ms. All 72 day and model totals matched.
- The [original speed test](exgentic-summary.tsv) used one 40-step trace. Reading it took 10.14 ms in run order and 51.902 ms in time order. Finding the newest 20 matches for `error` took 11.289 ms with the word index and 36.261 ms without it on the same table.

## How much space did we save?

We compressed all 20,898,018,014 bytes of Exgentic input messages. The [smaller test](codecs.tsv) used 39,289 steps. The [full test](codecs-all.tsv) included all 626,278 steps, including those without input text.

| Method | Time order | Run order | Saved on full data | Saved on sample |
|---|---:|---:|---:|---:|
| LZ4 | 6.00 GB | 5.16 GB | 14% | 7% |
| ZSTD at level 3 | 2.38 GB | 0.85 GB | 64% | 32% |

Those sizes cover one column. The [complete AgentLogs tables](storage.tsv) took 20.01 GB in session order and 24.89 GB in model order. Each SWE-agent table took about 0.52 GB. The two original Exgentic tables took 1.30 GB in run order and 2.58 GB in time order. The extra index table shares files with the time table, so adding up every row in the storage report would double-count some files.

## What we checked

We compared the answers for all 969 timed queries. We also [checked every run](all.tsv) separately from the speed tests. For each run we counted its rows and combined two checksums of all stored fields. We sorted these results by run ID and compared the output across tables. This checks the fields we imported. It cannot detect a field that both imports left out.

We picked three examples from each quarter of the size ranking and added the three largest. Timing a lookup for every AgentLogs session with the same warmup and repeats would take 4,997,344 queries. The group counts cover every session without making that many requests.

We used ClickHouse 26.12.11.7 on one four-core ARM machine with 24 GB of RAM. We ran one timed query at a time after the imports and merges finished. We let files stay in memory. We didn't measure simultaneous users or writes. The compression jobs overlapped with imports, so use their sizes only.

For the final AgentLogs merges we reduced `merge_max_block_size` to 1,024 rows and `merge_max_block_size_bytes` to 1 MiB. We set `vertical_merge_algorithm_min_columns_to_activate` to 3. Both orders ended up with about 1,024 rows per group. The smaller study used different settings. Changes from the earlier timings can reflect these settings, the selected sessions and the machine's workload as well as the amount of data.

## Repeat the tests

Start with the [full Exgentic import](../../docs/clickhouse-guide.md#load-the-full-data). Keep the server running. Use Python 3.11 or later. Leave room for temporary copies while ClickHouse combines files. On our machine, the last model table merge needed over 46 GiB free.

```sh
scripts/load-all-agentlogs
scripts/load-all-swe
scripts/prepare-study
mkdir -p .local/full-results
python3 -B study/codecs.py > .local/full-results/codecs.tsv
python3 -B study/codecs.py --full > .local/full-results/codecs-all.tsv
scripts/benchmark-full
```

The AgentLogs loader checks each download and deletes new files after it verifies the batch row count. It keeps files you already had. The SWE-agent loader keeps the downloads and rebuilds the two full SWE-agent tables. The earlier sample tables stay separate.

Raw timings are in [Exgentic](exgentic.tsv), [the follow-up study](study.tsv) and SWE-agent rounds [one](swe-1.tsv), [two](swe-2.tsv) and [three](swe-3.tsv). We kept the [earlier results](../study/README.md) for comparison.

Sources are [Exgentic Traces v2](https://huggingface.co/datasets/Exgentic/traces-v2) by the Exgentic team (CDLA-Permissive-2.0), [AgentLogs](https://huggingface.co/datasets/risenlab/agentlogs) by RISEN Lab and [SWE-agent trajectories](https://huggingface.co/datasets/nebius/SWE-agent-trajectories) by Nebius (both CC BY 4.0). We converted the data into rows for ClickHouse and published counts and measurements.
