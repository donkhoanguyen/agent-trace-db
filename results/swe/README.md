# Did sorting by run help on a third data set?

**No clear speed gain.** ClickHouse checked 75% fewer rows when we put the run ID first. Reading all the messages in a run still took about 6 ms either way.

We used the first of 12 files from [Nebius SWE-agent trajectories](https://huggingface.co/datasets/nebius/SWE-agent-trajectories) (CC BY 4.0). It contains 6,670 attempts to fix GitHub issues. We treated each attempt as a run and split the conversations into 356,301 messages. We kept the role and text of each message.

## What changed between tables?

One table sorts messages by run and step number. The other sorts by model, then run and step number. Each attempt uses one model. **Both orders keep a run's messages together.** In the [earlier Exgentic test](../study/README.md), sorting by time could scatter one run's steps across the table.

We read the same 15 runs in three rounds. Each number below is the median time across those runs.

| First sort field | [Round 1](measurements.tsv) | [Round 2](repeat-2.tsv) | [Round 3](repeat-3.tsv) |
|---|---:|---:|---:|
| Run | 6.4 ms | 6.0 ms | 5.7 ms |
| Model | 5.5 ms | 5.5 ms | 5.7 ms |

With the run ID first, ClickHouse read a median of 8,192 rows instead of 32,768. But it processed 3.89 MB instead of 2.58 MB. Checking fewer rows doesn't guarantee less work when the text varies in size. We didn't isolate the cause of the timing differences.

## When did sorting by model help?

We asked for message counts, run counts and text size by role for each model. The [first round](summary.tsv) shows why the share of messages matters.

| Model | Share of messages | Run first | Model first |
|---|---:|---:|---:|
| Llama 405B | 2% | 9.0 ms | 3.6 ms |
| Llama 8B | 10% | 7.3 ms | 4.7 ms |
| Llama 70B | 88% | 7.9 ms | 8.9 ms |

Sorting by model helped the two smaller groups in all three rounds. For the largest group, ClickHouse still had to check most rows. Neither order won every round for that model.

## Repeat the test

Start [ClickHouse](../../README.md#try-150-real-sessions). Run these commands from the project folder. The loader replaces only the two SWE test tables.

```sh
scripts/load-swe
python3 -B study/swe.py > .local/swe.tsv
.local/bin/clickhouse local --input-format TSVWithNames --queries-file study/summary.sql < .local/swe.tsv
```

Repeat the last two commands for each new round. The [selection query](../../study/cohort.sql) picks three attempts from each of four size groups plus the three longest. The sample ranges from 7 to 797 messages.

We ran each query once to warm up, then timed it three times per table. We alternated which table went first and checked that the answers matched. We used the middle time for each run before taking the median across runs. The three rounds cover 324 timed queries on one machine. They repeat the same sample, so the results cover only 15 distinct attempts.
