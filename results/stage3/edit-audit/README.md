# Do coding agents check their own edits?

**Often, yes. An edit tool that shows the changed lines could replace up to 2,274 calls, or 2.8% of SWE-bench tool calls.** We saw new text from the edit in 1,079 of those calls (1.3%). No one has tested whether agents would skip the second read, or whether tasks would still succeed.

We read the recorded commands from 1,960 public SWE-bench sessions. They hold 81,187 tool calls. We did not run any command. A "project file" is a file in the repository that the agent did not create.

## What were the 1,273 sessions?

An [earlier study](../../workflows/README.md) found 1,273 sessions with a read, a possible change and another read. It did not check the files. We got the same 1,273 sessions with the same rule. Then we checked the files.

| What happened | Sessions |
|---|---:|
| Read a changed project file again | 919 |
| Changed only files the agent had made, such as test scripts | 173 |
| No file edit, such as a delete or a git command | 129 |
| Changed a project file, then read other files | 20 |
| The change reported an error | 16 |
| Too unclear to judge | 16 |

So 72% of the sessions fit the idea of an agent checking its edit. The new text was visible in 627 of the 919. In 878, the agent had also read the file just before the change. [All groups](pattern.tsv)

## What happened after an edit?

We found 5,676 edits to project files. Of these, 4,859 ended without an error. One edit means one file changed by one call. We followed each edit to the first later look at the same file.

| First event for that file | Edits | Share |
|---|---:|---:|
| Looked in the next call | 2,298 | 47% |
| Looked later, often after a test | 1,155 | 24% |
| Edited it again before looking | 856 | 18% |
| Never looked | 310 | 6% |
| Undid the edit | 151 | 3% |
| Looked in the same call | 89 | 2% |

In 2,274 of the 2,298 cases, the next call did nothing except look at that file. Those are the calls a preview might replace. The habit depends on the model. It followed 75% of Claude Opus 4.5 edits and 20% of GPT-5.2 edits. GPT-5.2 more often ran something else first. [Counts by model and agent](models.tsv)

## Where might a preview help?

Try it on small edits to one known file, when the edit ends without an error. Use the real file after the edit, not the text the agent asked for.

- **Show enough lines.** The usual second read showed 21 lines. Of the 917 plain reads that showed new text, a preview with 10 lines on each side would hold 451 in full. With 20 lines, it would hold 741.
- **Say when nothing changed.** `sed` and `perl` can exit normally without changing the file. We saw this in 3 of 40 quick looks we checked by hand.
- **Keep the check.** In 9 of those 40, the look exposed a broken or missing change. Across all 2,274 quick looks, 425 were followed by another change to the same file in the very next call. The value may come from seeing the mistake, so a preview must show the mistake too.

## When is a preview unreliable?

- **The edit reports an error.** This happened for 817 edits. Many called `apply_patch` or `ed`, which were not installed. A joined command can also fail after its edit has worked.
- **The file is unknown.** For 701 edit actions, the command did not name a file we could read. A tool that compares files before and after would handle these. A tool that reads the command would not.
- **More edits are coming.** In 856 cases, the agent edited the file again before it looked. A preview after each edit would add text the agent may not need.
- **The agent wants other lines.** Some looks go to another part of the file or check that old text is gone.
- **The agent runs a test first.** A preview does not replace a test.

## Can we trust these counts?

We checked 80 edits and 48 sessions by hand, in two draws. An AI agent did the review, and no second reviewer checked it. Each draw took two edits from each of 20 model and agent pairs, plus three sessions from each group above. [Tallies](hand-check.tsv)

- The rules found the right file and the right next look in all 80 edits.
- The change was in view in 34 of 40 quick looks.
- When the rules said they saw new text, they were right in 18 of 19 cases. The other match was a common line elsewhere in the file. Treat 1,079 as an estimate.
- Four of 48 sessions were in the wrong group, and two files were wrongly called project files. We fixed the rules after each draw and added tests. We did not check a third draw after the last fixes.

The sample gives each pair equal weight. Do not use its rates as rates for the full data.

Other limits:

- We guess file names from shell text. We miss reads through scripts and searches across folders, so some "never looked" cases are wrong.
- One log entry can hide a failed step inside a longer command.
- The data covers 100 tasks with repeated runs and five models. Agents had a shell, not a separate edit tool. Results may differ with a real edit tool.
- We counted calls. We did not measure tokens, time or cost. A preview also adds text to every edit.
- We did not compare success rates. A [separate check](../validation/README.md) found no clear link between this pattern and fixing the bug.

## Next test

Run the same new tasks with and without a preview. Show the changed lines from the saved file with 20 lines on each side. Show a clear message when nothing changed. Measure task success first, then calls, tokens and cost. Stop if success drops.

[Run the study and read the rules](../../../study/stage3/edit-audit/README.md) · [Edit counts](edits.tsv) · [Preview counts](preview.tsv) · [Counts by edit method](methods.tsv)
