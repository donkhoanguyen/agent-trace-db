# Which repeated actions should we investigate?

Start with repeated searches. In BrowseCompPlus, **679 searches in 140 sessions** sent the same arguments and got the same answer again. We saw no intervening change or unclear tool action. [Stage 3](../stage3/search-audit/README.md) found the full earlier answer in 621 of those prompts.

## How often did agents repeat a request?

We checked [254,992 tool calls](coverage.tsv) across all 10,573 Exgentic sessions. A repeat means the same tool received the same recorded arguments earlier in that trace. Three identical calls count as two repeats. We compared hashes, which are short values computed from the recorded text.

**Correction from Stage 3.** The original rules flagged 27,160 calls. Some search logs lost the query and stored `{}` instead. That made different searches look identical. The [search audit](../stage3/search-audit/reconcile.tsv) removed 2,136 false matches and added 3 missed repeats. Replacing just those BrowseCompPlus search counts gives **25,027 flags out of 254,992 calls (9.81%)**. We have not checked the remaining tools for this error. We do not know how many calls were unnecessary.

The table below preserves the original counts so readers can reproduce Stage 1.5. The 2,136 false matches came from the first two rows. The original 679 repeated searches in the third row still matched.

| What we observed | Calls |
|---|---:|
| A retry, another change, a read after a change or a different result | 16,065 |
| Too little evidence to judge | 7,179 |
| Same result from a read or check with no apparent change in between | 3,574 |
| Same check after a possible change | 342 |

The last group includes rerunning tests after an edit. Skipping those calls could hide a bug. Even the 3,574 calls deserve a closer look. A tool may have changed state outside the log. We could not classify 52,989 tool calls, and 26,069 had no recorded result. These groups can overlap.

[Counts by reason](repeats.tsv) · [Tool classifications](tools.tsv) · [Most common candidates](redundant-tools.tsv)

## What routine might be worth copying?

In SWE-bench, **1,273 of 1,960 sessions with tool calls** included a read, a possible change and another read in that order. The pattern appeared across seven models. We grouped consecutive shell commands of the same kind. We did not check whether they touched the same file.

Sessions with this pattern had a 5.2 percentage point lead on the `success` flag. We originally took that to mean more bugs were fixed. [Stage 3 checked the test scores](../stage3/validation/README.md) and found no clear link to fixing bugs after accounting for the task and call count. We compared 1,156 sessions with the pattern and 659 without it. We grouped sessions by benchmark, agent program, model and similar numbers of calls. Groups needed examples on both sides. We gave more weight to groups with many examples on both sides.

The [outcomes table](outcomes.tsv) also shows why a common routine needs a test. In BrowseCompPlus, sessions with a possibly unnecessary repeat succeeded 16.4 percentage points less often in comparable groups. Hard tasks could explain both the repeats and the failures. Our first import left out the task IDs. Stage 3 recovered them from the source files. We checked many patterns, so some differences may occur by chance.

## What to test next

1. Inspect 30 repeated searches. Check whether the earlier answer was still available and whether the search source could have changed.
2. For coding tasks, check how often the second read inspected the edit. If common, try showing the changed lines as part of the edit result.
3. Run the same new tasks with and without each change. Compare success, cost and time. Keep required checks in both groups.

[Run the study and inspect the rules](../../study/workflows/README.md)
