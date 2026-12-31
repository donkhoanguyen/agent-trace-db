# Do two Stage 1.5 patterns hold when we compare the same tasks?

One holds, mostly for a single model. We cannot confirm the other.

[Stage 1.5](../../../docs/stage-1.5.md#repeated-text-is-not-repeated-work) [found](../../workflows/README.md) two patterns that went with success or failure. We rebuilt both comparisons from the public Exgentic files. This time we adjusted for differences between tasks and between groups of runs. Each agent tried each task once, so we could not compare two attempts by the same agent on the same task. A "point" below is one percentage point of success rate. The ranges are 95% confidence intervals. They reflect uncertainty across tasks.

| Pattern | Stage 1.5 | After adjusting for task and run group | What we conclude |
|---|---:|---:|---|
| BrowseCompPlus: the same call gives the same result again | -16.4 | **-14.0** (-24.7 to -3.3) | Holds for Gemini 3 Pro. We have too little data on other models. |
| SWE-bench: read, change, read. Did the run **finish**? | +5.2 | +3.6 (1.0 to 6.2) | About finishing a run. It is 0.0 among runs that finished. |
| SWE-bench: read, change, read. Did the run **fix the bug**? | not tested | **+2.5** (-2.0 to 6.9) | Not shown. The range includes zero. |

None of this shows cause. An agent that is stuck may repeat a search because it is stuck.

## Two corrections to Stage 1.5

**Task IDs exist.** Stage 1.5 said we had none. Our import drops them, but the source files have one for all 1,950 BrowseCompPlus and 1,960 SWE-bench sessions. There are 200 questions and 100 bugs. Each question was tried by 8 to 12 runs, and each bug by 15 to 20. A run is one agent program with one model. In BrowseCompPlus, two questions sometimes share an ID, so we use a hash of the question text.

**SWE-bench "success" does not mean the bug was fixed.** Stage 1.5 used the `success` column. It is true in 1,804 sessions, but only 1,196 passed the hidden tests. The two disagree in 612 sessions. The `score` column agrees with the test grader in all 1,715 sessions that have a grader summary. Use `score` for SWE-bench. In BrowseCompPlus the two columns are the same.

All five Stage 1.5 reports came out [byte for byte the same](reproduce.tsv) when we ran the old rules on the source files. The counts were right. The outcome column and the missing task IDs were the problems.

## BrowseCompPlus: repeated calls

The pattern is in [156 of 1,950 sessions](coverage.tsv), on 79 questions.

- **It is mainly one model.** Gemini 3 Pro made 137 of the 156 sessions. In that model the difference is -20.8 points (-32.5 to -9.1). Without it, 19 sessions remain and the difference is -5.2 (-25.5 to 15.1). DeepSeek V3.2 and Kimi K2.5 never did it. [See each model and program](by-group.tsv).
- **Harder questions do not seem to explain it.** We rated each question by how often the other runs solved it. In comparable sessions the rating differed by [-3.0 points (-11.6 to 5.6)](difficulty.tsv).
- **Many of these runs never finished.** 92 of the 156 finished, against 1,606 of the other 1,794. Among finished runs the difference is still -12.7 (-24.0 to -1.4).
- **The size depends on the match.** Estimates run from -5.4 to -36.5. All are negative, but three of the ten ranges include zero.
- **We cannot tell if it warns early.** If we use only the first 10 calls, the difference is -10.4 (-22.8 to 1.9).

The opposite case is a useful check. Sessions that repeated a call and got a *new* result did better, by 9.5 points (2.1 to 16.9). Do not treat every repeat as a bad sign.

## SWE-bench: read, change, read

The pattern is in [1,273 of 1,960 sessions](coverage.tsv), in all 20 runs and on all 100 bugs.

- **For finishing, the result is almost circular.** A run that stops early has less chance to complete the pattern and no patch to submit. Among the 1,808 finished runs the difference is 0.0 (-0.7 to 0.7).
- **For fixing the bug, the Stage 1.5 groups give +8.0 points (2.0 to 14.0).** Part of that is task mix. The pattern appears more often on [easier bugs, by 5.5 points (1.4 to 9.7)](difficulty.tsv). With the same bug in the match, +2.5 is left.
- **A fairer group shows no gain.** An agent must read and then change something before it can read again. Among the 1,741 sessions that got that far, the difference is -0.7 (-5.6 to 4.2).
- **The next step may still matter.** After the first read and change, 894 sessions read next and 843 did something else. Reading next went with +3.8 points (-0.9 to 8.5). This uses only what was known at that step.
- **No model or program stands out.** For fixing the bug, all nine ranges include zero.

Some checks do favor the pattern. Without a match on the number of calls, the difference is +6.9 (2.7 to 11.1). Using only the first 30 calls, it is +7.4 (1.5 to 13.3), but the first 10 and 20 calls show +0.4 and +0.7. We cannot rule out a gain of up to about 7 points.

[All 69 estimates](estimates.tsv) · [Counts for each run](prevalence.tsv)

## What can still go wrong?

- **We chose the patterns after seeing the data.** Stage 1.5 compared 107 patterns and we tested two that stood out, on the same sessions. The BrowseCompPlus result would not pass a strict correction for 107 looks.
- **The number of calls comes after the pattern.** Matching on it can hide a real effect. Not matching on it favors whatever happens in long runs. We show both. Neither is clean.
- **"Finished only" also uses something learned at the end.** Read those rows as a check on the meaning of the outcome.
- **Each run tried each task once.** We cannot separate a hard task from bad luck for one model. We match on the task and on the run, but no pair shares both.
- **Ranges cover new tasks, not new models.** We tested five models and four programs. Drawing tasks again 1,000 times gave [similar ranges](ranges.tsv).
- **The rules are the Stage 1.5 rules.** They do not check whether the second read looks at the edited file, or whether the agent could still see the first search result.
- **50 BrowseCompPlus and 40 SWE-bench sessions are missing** from the expected 2,000 sessions per benchmark. 49 of the 50 come from Claude Code with Claude Opus 4.5.

## How to test each idea

We have not run these tests. Do not use the tasks above to confirm the result. Use tasks that nobody looked at while choosing the pattern.

Both tests use pairs. Save the agent's state at the trigger. Continue it twice from there, once as normal and once with the change. Keep the model, prompt, tools, limits and budget the same. Pick at random which copy runs first. The person who scores the runs must not know which copy is which.

| | Repeated calls | Read after an edit |
|---|---|---|
| Trigger | The agent is about to repeat a read with the same arguments, with no change since the last one | The agent makes its first change after a read |
| Normal copy | The tool runs again | The tool replies as usual |
| Changed copy | The tool returns the saved result and says which step it came from | Each edit reply also shows the changed lines |
| Start with | Gemini 3 Pro in Claude Code and smolagents. 53 and 63 of 100 sessions had the pattern. | All five models, in equal numbers. 1,741 of 1,960 sessions reached the trigger. |
| Main measure | Correct answer (`score`) | Hidden tests pass (`score`, never `success`) |
| Also record | Total cost, time, calls, runs that hit a limit | The same, plus how often the agent reads the file again |
| Pairs to find a 10-point gain | 196 | 177 |
| Pairs to find a 5-point gain | 808 | 731 |
| Pairs to rule out a 5-point loss | 643 | 582 |

Each pair is two runs. [The pair counts](plan.tsv) give an 80% chance of finding the effect. They assume that two attempts at one task disagree 26.0% or 23.5% of the time. We got those shares from different programs that use the same model. Run 30 pairs first to measure the real share, then set the final number. If you use one task in more than one pair, treat those pairs as one group.

If you run every task from the start instead, many runs never repeat a call. Even with 63% of runs reaching the trigger, a 10-point gain needs 506 pairs instead of 196.

**Keep the saved-result change** if both of these are true:

1. The low end of the 95% range for total cost shows a saving of at least 5%.
2. The success rate falls by less than 5 points at the low end of a one-sided 95% range.

Drop it if either fails. Drop it before the paid test if more than 20% of 30 randomly chosen repeats were needed, for example because the first result had left the agent's context. If it passes, claim it for Gemini 3 Pro only. Other models rarely repeat calls, so test them separately.

**Keep the changed-lines reply** if both of these are true:

1. The 95% range for tests passed is above zero, and the gain is at least 5 points.
2. Total cost rises by less than 10%.

If the gain is smaller but success does not fall by 5 points, keep the change only if it cuts cost by at least 5%. A 2.5-point gain, like the one we saw, needs about 2,900 pairs. We do not recommend paying for that. Never remove a required test or check from either copy.

[Run it yourself](../../../study/stage3/validation/README.md)
