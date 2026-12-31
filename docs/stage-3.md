# Stage 3. Which repeated actions are worth changing?

An agent searches twice for the same thing. Another reads a file immediately after editing it. Both look like wasted work in a list of tool calls. In the first case, the answer was often still in the prompt. In the second, the agent sometimes caught a mistake.

**We would test an edit preview first.** Show the agent what the tool actually saved. Let it read the file again. We have no evidence yet that either change saves money or improves task success.

## When agents checked their edits

We examined 81,187 tool calls from 1,960 SWE-bench sessions. The [first study](../results/workflows/README.md) found 1,273 sessions where an agent read something, made a possible change and read again. We checked the file names this time. In 919 sessions the agent read a project file it had just tried to change. In 627 we could also identify new text from the edit.

The difference matters. A command can finish without an error even when it replaces nothing. In a manual check of 40 immediate reads, nine revealed a broken or missing change. We chose examples across different setups, so that fraction cannot tell us how often this happens overall.

Of 4,859 project file edits that reported no error, 2,274 were followed by a call devoted to inspecting that file. That puts **2.8% of all tool calls** in scope for a preview. Some checks looked elsewhere in the file. We could identify text from the edit in only 1,079 of those calls.

**What to try.** For a small edit to one file, show the changed lines from the saved file with up to 20 lines on each side. Say explicitly when nothing changed. A preview this size would have covered 741 of 917 plain reads where we identified new text. Extra text on edits that need no check could cost more than the reads it replaces.

[File matching rules](../study/stage3/edit-audit/README.md) · [Edit results and manual checks](../results/stage3/edit-audit/README.md)

## When agents searched twice

BrowseCompPlus asks agents to answer questions from a fixed collection of documents. We checked 34,159 searches in 1,950 sessions. We looked at the prompt for the response that requested the search, before the new answer arrived.

| Which searches did we check? | Full earlier answer in the recorded prompt |
|---|---:|
| The original 679 repeats with matching answers | 621 (91.5%) |
| All 788 repeated requests after correcting the logs, including retries | 663 (84.1%) |

The first group is part of the second. Gemini 3 Pro made 674 of the original 679 calls. Some prompts were reconstructed from logs. We often had to link calls by their order. Seeing an answer in a recorded prompt cannot tell us whether the model noticed it.

**What to try.** If the query matches exactly and the full earlier answer is still available, point to it and offer a fresh search. Keep retries after failures. In one example an agent repeated a working query to check whether the service had recovered.

That rule would have applied to **663 of 34,159 searches (1.9%)**. Of those, 651 returned the same answer and 12 had no recorded result. This estimate applies to a fixed collection. A live search can return new information.

[How we linked searches to prompts](../study/stage3/search-audit/README.md) · [Search results and limits](../results/stage3/search-audit/README.md)

## Did these habits help agents succeed?

We corrected three problems in our earlier analysis.

- Some logs stored an empty object instead of the query. Recovering queries removed 2,136 false matches and added three missed repeats. [The revised total](../results/workflows/README.md) still includes tools we have not audited.
- Our import dropped task IDs. The source files let us account for differences between questions and between bugs.
- The SWE-bench success flag disagreed with the bug-fix score in 612 sessions. We used the score to check whether the agent solved the task.

After accounting for the task, agent setup and approximate number of calls, the read/change/read pattern went with a 2.5 percentage point increase in bug fixes. The 95% confidence interval ran from −2.0 to +6.9 points. Leaving out call count changed the estimate to +6.9 points. Call count can itself change because of the pattern. We cannot establish a benefit.

In BrowseCompPlus, sessions with a repeated call that returned the same result had a 14 percentage point lower success rate after adjustment. This comparison includes other tools as well as searches. One model accounted for 137 of 156 sessions with the pattern. Without that model, the evidence was inconclusive. Getting stuck may explain both the repeat and the failure.

## How to decide

Use new tasks. At the first eligible action, save the agent's state and run two copies. Give one the usual tool response and the other the preview or reminder. Keep the model, tools and budget the same. Randomize which copy runs first.

Check task success first, then total cost, tokens, calls and elapsed time. Start with 30 pairs to estimate how many more tests we need. We have not run this experiment.

[Validation results and proposed test criteria](../results/stage3/validation/README.md) · [How to reproduce the comparisons](../study/stage3/validation/README.md)
