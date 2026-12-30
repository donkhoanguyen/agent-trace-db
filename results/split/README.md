# Can ClickHouse give us both speeds with one copy of the text?

**Yes, for the two questions we tested.** We kept the full Exgentic table sorted by run. We added a 16.3 MB table sorted by time. Together they used **1.31 GB**, about **66% less** than two full copies. Opening a run took 10.7 ms. Summarizing five minutes took about 4 ms.

## What goes in each table?

The full table contains the prompts, responses and tool results. To open a run we read that table directly. There is no second lookup or join.

The [small table](../../study/split/schema.sql) holds a time, run and step IDs, operation, model, status and token counts for each step. These fields can answer questions such as “How many tool calls failed in these five minutes?” You need the full table to read the error text.

## What did we measure?

| Design | Active files | Read one run | Original five minutes | 15 other intervals |
|---|---:|---:|---:|---:|
| Full table by time | 2.58 GB | 38.3 ms | 4.1 ms | 4.4 ms |
| Full table by run | 1.30 GB | 10.7 ms | 12.8 ms | 12.9 ms |
| Both full tables | 3.88 GB | 10.7 ms | 4.1 ms | 4.4 ms |
| Full table by run plus small table by time | 1.31 GB | 10.7 ms | 4.2 ms | 4.1 ms |

The designs share tables. We timed each distinct query once per test sequence and reused that measurement wherever the same table serves the same query. The [disk report](disk.tsv) counts each file once per design, even when two names point to it. These are alternative designs. The experiment keeps the original tables for comparison.

The original interval had 651 steps. We ranked the other nonempty five-minute intervals by step count, divided them into 15 groups and chose one interval from each. The selected intervals had 6 to 1,886 steps. We timed the same totals for each operation, including errors and input tokens.

On those 15 intervals the small table checked a median of 8,192 rows. The full time table checked 901. Both answered in about 4 ms. ClickHouse reads only the columns it needs, so the full time table can skip the text too. We see no reason to prefer either one on a fraction of a millisecond.

## What did we check?

We compared counts and checksums for all eight copied fields across 626,278 steps. We checked every five-minute interval with data. All 3,384 combinations of interval and operation matched across the three tables. There were 1,340 distinct intervals.

The speed tests used the same 15 runs as Stage 1. We ran each query once before measuring, then three more times, rotating which table went first. We repeated the original interval in five rounds. The table shows median server times. All 270 timed queries returned matching answers across designs.

See the [original test summary](summary.tsv), [additional intervals](interval-summary.tsv), raw times for the [original test](measurements.tsv) and [additional intervals](intervals.tsv), and [instructions](../../study/split/README.md).

## What changes for Stage 2?

Keeping a second complete copy is unnecessary for this summary. A new database should compete with the 1.31 GB design. This test used a fixed data set, one query at a time and warm caches. We still need to measure what it costs to keep the tables in sync as new steps arrive.

The [message storage experiment](../context/README.md) is separate. We used the original full table here. We haven't measured the speed or total size of a design that combines the two changes.
