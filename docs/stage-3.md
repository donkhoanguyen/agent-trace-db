# Which repeated actions are worth changing?

An agent runs the same search twice. Another reads a file right after it edits that file. In a list of tool calls, both look like wasted work.

We looked closer. In the first case, the earlier answer was often still in the prompt. In the second, the agent sometimes caught a mistake.

**The change we would test first is an edit preview:** after each edit, show the agent what the tool actually saved. It can still read the file again. We have not run that test. We have no evidence yet that this saves money or helps agents finish more tasks.

We used public runs from the [Exgentic](https://huggingface.co/datasets/Exgentic/traces-v2) data. SWE-bench asks agents to fix bugs in real code. BrowseCompPlus asks them to answer hard questions from a fixed collection of documents.

## When agents checked their edits

We examined 81,187 tool calls from 1,960 SWE-bench sessions. The [first study](../results/workflows/README.md) found 1,273 sessions where an agent read something, made a possible change and read again. We checked the file names this time. In 919 sessions the agent read a project file it had just tried to change. In 627 we could also identify new text from the edit.

The difference matters. A command can finish without an error even when it replaces nothing. An AI agent reviewed 40 of the reads that came right after an edit. Nine of them revealed a broken or missing change. No second reviewer checked this. We chose examples across different setups, so that fraction cannot tell us how often this happens overall.

Of 4,859 project file edits that reported no error, 2,274 were followed by a call devoted to inspecting that file. That puts **2.8% of all tool calls** in scope for a preview. Some checks looked elsewhere in the file. We could identify text from the edit in only 1,079 of those calls.

**What to try.** For a small edit to one file, show the changed lines from the saved file with up to 20 lines on each side. Say explicitly when nothing changed. A preview this size would have covered 741 of 917 plain reads where we identified new text. Extra text on edits that need no check could cost more than the reads it replaces.

[File matching rules](../study/stage3/edit-audit/README.md) · [Edit results and reviewed examples](../results/stage3/edit-audit/README.md)

## When agents searched twice

We checked 34,159 searches in 1,950 sessions. We looked at the prompt for the response that requested the search, before the new answer arrived.

| Which searches did we check? | Full earlier answer in the recorded prompt |
|---|---:|
| The original 679 repeats with matching answers | 621 (91.5%) |
| All 788 repeated requests after correcting the logs, including retries | 663 (84.1%) |

The first group is part of the second. Gemini 3 Pro made 674 of the original 679 calls. Some prompts were reconstructed from logs. We often had to link calls by their order. Seeing an answer in a recorded prompt cannot tell us whether the model noticed it.

**What to try.** If the query matches exactly and the full earlier answer is still available, point to it and offer a fresh search. Keep retries after failures. In one example an agent repeated a working query to check whether the service had recovered.

That rule would have applied to **663 of 34,159 searches (1.9%)**. Of those, 651 returned the same answer and 12 had no recorded result. This estimate applies to a fixed collection. A live search can return new information.

[How we linked searches to prompts](../study/stage3/search-audit/README.md) · [Search results and limits](../results/stage3/search-audit/README.md)

## Did these habits help agents succeed?

To answer this, we first had to correct three problems in our [earlier analysis](stage-1.5.md#repeated-text-is-not-repeated-work).

- Some logs stored an empty object instead of the query. Recovering queries removed 2,136 false matches and added three missed repeats. [The revised total](../results/workflows/README.md) still includes tools we have not audited.
- Our import dropped task IDs. The source files let us account for differences between questions and between bugs.
- The SWE-bench success flag disagreed with the bug-fix score in 612 sessions. We used the score to check whether the agent solved the task.

After accounting for the task, agent setup and approximate number of calls, the read/change/read pattern went with 2.5 percentage points more bug fixes. The 95% confidence interval ran from −2.0 to +6.9 points. Leaving out call count changed the estimate to +6.9 points. Call count can itself change because of the pattern. We cannot establish a benefit.

In BrowseCompPlus, sessions with a repeated call that returned the same result had a 14 percentage point lower success rate after adjustment. This comparison includes other tools as well as searches. One model accounted for 137 of 156 sessions with the pattern. Without that model, the evidence was inconclusive. Getting stuck may explain both the repeat and the failure.

## How to test it

Use new tasks. At the first eligible action, save the agent's state and run two copies. Give one the usual tool response and the other the preview or reminder. Keep the model, tools and budget the same. Randomize which copy runs first.

Check task success first, then total cost, tokens, calls and elapsed time. Start with 30 pairs to estimate how many more tests we need. We have not run this experiment.

[Validation results and proposed test criteria](../results/stage3/validation/README.md) · [How to reproduce the comparisons](../study/stage3/validation/README.md)
