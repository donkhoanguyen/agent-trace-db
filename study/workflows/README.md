# Which repeated tool actions deserve a closer look?

This study counts repeated tool calls in Exgentic. It also finds common tool sequences and compares session outcomes. It does not prove that a call was wasted or that a sequence helps.

These scripts reproduce the original 27,160 flags. [Read the correction](../../results/workflows/README.md) before using that count. Missing search queries caused false matches. We also tested the rules on made-up traces.

## Run it

You need Python 3.11 or later and the [full Exgentic import](../../docs/clickhouse-guide.md#load-the-full-data). The server must be running. Run this from the project folder.

```sh
python3 -B study/workflows/test.py
python3 -B study/workflows/run.py
```

If ClickHouse is elsewhere, set `CLICKHOUSE=/path/to/clickhouse` for the test. Pass `--clickhouse /path/to/clickhouse` to `run.py`. For the small import, add `--table sample_trace --out .local/workflows-sample`.

The script only reads from the server. It uses one thread and limits each query to 4 GB of memory. It writes a temporary copy under the output folder, then deletes it. That copy holds session IDs and hashes of the text. A hash is a short value computed from the text. The reports contain totals and tool names. By default, the tool and pattern reports hide names seen in fewer than 20 sessions.

Do these steps in order.

1. Read `coverage.tsv`. Check that `sessions` is 10,573, `traces` is 10,581 and `spans` is 626,278. Look for missing results, unknown actions and overlapping calls.
2. Read `tools.tsv`. Check the kind given to each common tool. If one is wrong, fix the rule in [calls.sql](calls.sql), add a test and run the study again.
3. Then read the other reports.

## What counts as a repeat?

A repeat has the same tool and exactly the same arguments as an earlier call in the same trace. We exclude calls without a tool name or arguments. We compare each repeat with the last matching call. We first sort each call into one of four kinds: read, check, change or unknown. A check runs tests. If a shell command is unclear, we call it unknown.

| Category in `repeats.tsv` | What we saw | What it may mean |
|---|---|---|
| `possible_redundant` | A read or check returned the same result. We saw no change or unknown action in between. | A place to look for savings |
| `verification_after_change` | The agent ran the same check after a change. | Usually good practice |
| `may_be_required` | A retry after an error, a repeated change, a read after a change, or a new result | Often part of the task |
| `cannot_judge` | An unknown action, overlapping calls, a failed call or missing data | Not enough evidence |

Each repeat gets one category. The `reason` column gives the exact rule. [prepare.sql](prepare.sql) lists the rules in order.

## Read the outcomes with care

`redundant-tools.tsv` shows which tools have the most possible redundant calls. `outcomes.tsv` compares sessions with and without each repeat category or sequence.

A sequence has two to four steps. We join back-to-back calls to the same tool into one step. We list the five most common sequences of each length in each benchmark. Look for one that appears with several models and has a clear purpose. That makes it a candidate for a reusable workflow. It is not a recommendation yet.

`matched_difference_points` is a success rate difference in percentage points. It compares sessions in the same benchmark with the same agent program, model and rough number of calls. The report gives more weight to groups with more sessions on both sides. For group sizes a and b, the weight is a × b / (a + b). A `\N` means there was no match. Check `compared_with` and `compared_without` before you use it. Small numbers give weak evidence.

## What can go wrong?

- Task difficulty can explain a difference. This import leaves out task IDs. [Stage 3](../stage3/validation/README.md) reads them from the source and checks the SWE-bench test scores separately from the success flag.
- Agents that struggle make more calls and more repeats. The repeats may follow from the trouble, not cause it. Matching on call count can also hide a real effect.
- Something outside the tool log can change state. Examples are a simulated user, a background job or the clock.
- An agent may read text again because it no longer has the first copy in its context.
- A tool can report an error in its text while its status says it worked. We count that as a normal result.
- A check can write files, such as caches. A tool named like a read can also change state.
- We miss repeats with reordered arguments, and results that differ only by a time or random ID.
- We look at many sequences. Some differences will appear by chance.
- `tool_seconds` covers recorded tool time. It is not a measure of time, tokens or money we could save.

## Test a recommendation

1. Pick one pattern. Write down the change you want to test. For example, return the saved result when a file has not changed.
2. Inspect at least 30 cases in private. Take them at random from different models. Record how many repeats were really unnecessary. Drop the idea if many were needed.
3. Choose the main measure, the smallest useful gain and the largest acceptable loss in success before you start. Use them to set the number of tasks.
4. Use new tasks. Run each task with and without the change. Keep the model, prompt, tools and limits the same. Assign the order at random and repeat each task.
5. Compare success, total cost and elapsed time for each task. Include the cost of the change itself. Show the uncertainty, not only the average.
6. Keep the change only if it meets the limits you set. Then try it on another model or benchmark before you claim it works more widely.

For a candidate workflow, give one group the sequence as a tool or instruction. Give the other group the normal setup. Never skip required checks, policy steps or repeated actions that the user asked for.
