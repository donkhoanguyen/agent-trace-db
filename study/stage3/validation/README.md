# Check two Stage 1.5 patterns on the same tasks

This study repeats two session comparisons from [Stage 1.5](../../workflows/README.md). It adds the task, the real SWE-bench score and error ranges. [Read the results](../../../results/stage3/validation/README.md).

## Run it

You need Python 3.11 or later, ClickHouse and the nine public Exgentic files. You do not need a server or any Python packages. Run this from the project folder.

```sh
scripts/setup-clickhouse
scripts/fetch-exgentic
python3 -B study/stage3/validation/validate.py
python3 -B study/stage3/validation/test.py
```

It takes about five minutes on our 4-core ARM machine and uses one core. If the files are elsewhere, pass `--input` and `--clickhouse`. For the test, set `CLICKHOUSE=/path/to/clickhouse`.

The script works in `.local/validation` and deletes that folder when it ends. The folder holds tool text, IDs and hashes. The reports hold only totals and the names of benchmarks, programs and models. Add `--keep` to reuse the folder while you change the statistics. Delete it when you finish.

## How it works

1. [load.sql](load.sql) reads the fields we need, including the task ID and score that the main import drops.
2. The Stage 1.5 rules label the calls. We use those files unchanged. The script then checks that all five old reports come out the same.
3. [features.sql](features.sql) writes one row per session and replaces run and task IDs with plain numbers.
4. [validate.py](validate.py) makes the reports. [stats.py](stats.py) has the statistics.

## How we compare sessions

`points` is the difference in success rate between sessions with and without the pattern, inside matched groups. `usable` counts sessions with the pattern that had a match.

With one kind of group, this is the Stage 1.5 formula. With two kinds, such as run and task, we remove the average of each group from both the pattern and the outcome. Then we fit one line. This is a linear model with one constant per group. The main check uses the Stage 1.5 groups (program, model and rough number of calls) and the task.

Sessions on the same task are not independent. We add up the errors for each task before we compute the range. We also draw whole tasks again at random 1,000 times, and we group by run for the two main results.

| Report | What it holds |
|---|---|
| [reproduce.tsv](../../../results/stage3/validation/reproduce.tsv) | Whether each Stage 1.5 report came out the same |
| [coverage.tsv](../../../results/stage3/validation/coverage.tsv) | Sessions, tasks, outcomes and pattern counts |
| [estimates.tsv](../../../results/stage3/validation/estimates.tsv) | Every comparison we made, including those that disagree |
| [by-group.tsv](../../../results/stage3/validation/by-group.tsv) | The main check in each model and program, and without it. Blank if fewer than 10 sessions had a match. |
| [prevalence.tsv](../../../results/stage3/validation/prevalence.tsv) | Raw counts for each run |
| [difficulty.tsv](../../../results/stage3/validation/difficulty.tsv) | Whether the pattern sits on harder tasks |
| [ranges.tsv](../../../results/stage3/validation/ranges.tsv) | Ranges from drawing tasks again |
| [plan.tsv](../../../results/stage3/validation/plan.tsv) | Pairs needed for a test |

In `estimates.tsv`, "within first 10 calls" uses only sessions with more than 10 calls and ignores the pattern if it came later. Nothing after call 10 can affect the label. "Next step" compares what agents did right after their first read and change.
