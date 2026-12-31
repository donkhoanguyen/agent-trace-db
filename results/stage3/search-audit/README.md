# Could the agent still see the first answer?

**Usually, yes. In 621 of the 679 repeated searches (91%), the full earlier answer was in the prompt when the agent asked again.** Almost all of them came from one model, Gemini 3 Pro. A tool that points back to the earlier answer could act on at most 663 of 34,159 searches (1.9%). We have not tested whether agents would use it well.

We read 1,950 public BrowseCompPlus sessions from Exgentic. The agent answers a hard question by searching a fixed set of documents.

## Where the 679 came from

We ran the [earlier rules](../../workflows/README.md) again and got the same 679 searches in 140 sessions. They cover 76 of the 200 questions. All 679 sent the same query as an earlier search and got the same answer.

The earlier study missed two things:

- **Lost queries.** In 2,344 searches the tool record says `{}` where the query should be. Different searches then look the same. We found the real query for 2,341 of them in the model's own output. This removes 2,136 of the 2,242 other searches that the study counted as repeats. [Before and after](reconcile.tsv)
- **Hidden repeats.** Some records store a new call ID beside each answer, so equal answers looked different.

After both fixes there are 788 exact repeats: the 679 and 109 more.

## What the agent could see

A decision is one model response. We found the response that asked for each repeated search. Then we read only the prompt recorded with that response, so nothing from later in the run could leak in.

| Earlier answer in that prompt | Of the 679 | Share | 95% range |
|---|---:|---:|---:|
| All of it, word for word | 621 | 91.5% | 87.3 to 95.3 |
| Part of it | 27 | 4.0% | 1.9 to 6.3 |
| Every document, but not as one answer | 17 | 2.5% | 1.0 to 4.2 |
| Cannot link the search to one decision | 12 | 1.8% | |
| Asked twice in the same response | 2 | 0.3% | 0.0 to 0.8 |

The range draws whole questions again, because runs of one question are alike. [All repeats](visibility.tsv)

One agent program cuts printed text at 50,000 characters. That explains 26 of the 27 partial answers.

**Gemini 3 Pro made 674 of the 679.** The other five came from GPT-5.2. Two agent programs made 652 of them. This is mostly a habit of one model in this test, not of agents in general. [Counts by model](programs.tsv)

## What happened in between

Agents often repeated a search soon: 239 of the 679 came in the very next decision and 230 came two or three decisions later. In 304 cases the agent made 6 to 20 other calls first. In only 2 cases did it open a document in between. [All distances](between.tsv)

The answers were stable. We found 940 queries that returned documents more than once, in the same or different sessions. In 939 the documents were identical. The other one returned the same five documents in a different order.

## When a repeat made sense

The agent that wrote this report read 48 repeats from 37 sessions in private. It read the query, the start of the model's next two responses and the link result. No one else has checked them. The sample takes turns between agent programs, models and outcomes, so rare cases appear more often than in real use. Do not read rates from it. These cases argue against blocking every repeat:

- **The first try failed.** The agent retried after a time-out. This covers 44 of the 788 repeats.
- **The log and the prompt disagreed.** In three cases the tool record held a good answer, but the agent had been shown a time-out.
- **The agent tested the search tool.** After several time-outs, it sent a query that had worked before to see if the tool was back. Its earlier answer was still visible, so our rule would fire here.
- **The code printed too little.** The agent printed only the type of the answer, or its first characters, then searched again to see the rest.

## One change to test

**When a search exactly matches an earlier one, and that full answer is still in the prompt, return a short note in place of the answer.** The note says which earlier call holds the answer. The agent can ask again to force a real search. Do nothing if the earlier search failed, was cut short or came from the same response.

This rule uses only what is known before the search runs. In the records it fires 663 times, in 150 sessions. The answer was the same in 651 cases and was not recorded in 12. We saw no changed answer.

[The most it could remove](bound.tsv), if every later step stayed the same:

| | Limit |
|---|---:|
| Searches | 663 of 34,159 (1.9%) |
| Prompt text, all models | 1.45% |
| Prompt text, Gemini 3 Pro only | 7.3% |
| Decisions that asked only for such repeats | 167 of 35,613 (0.5%) |

The prompt figure assumes that each repeated answer stays in every later prompt. We found the extra copy in nearly all of them (1.43%). The 167 decisions hold another 1.12% of prompt text. The note cannot save the decision that asked for the search, so count that text only if the agent also learns to stop asking.

**These are limits, not savings.** A real agent would change its next steps. It might search less, or lose its place and search more. Many providers charge less for prompt text they have already stored, so 1.45% of text is not 1.45% of cost. We cannot estimate time: many search times in these files, including all 679, are filled in as 1 ms.

### How to test it

1. Use new questions and Gemini 3 Pro with the two agent programs that repeat most. Add one model that rarely repeats, to check for harm.
2. Run each question with and without the note, several times, in random order.
3. Before you start, choose the largest acceptable drop in correct answers and the smallest useful cut in cost.
4. Compare correct answers first, then total cost. Also count forced searches and near-copies of the same query.
5. Drop the change if correct answers fall by more than the limit.

## How sure are we?

- Only two of the four agent programs record matching call IDs for most models. For the rest we matched searches to responses by order. Where we could check that method against IDs, it was right for 14,952 of 14,981 calls and for all 71 repeats. The programs we checked are not the ones with most of the 679.
- Many prompts were rebuilt from the agent program's own log when the data set was made. The token counts reported by the model fit the prompt text in 621 of the 625 cases we could check. The four that did not fit were not Gemini. Another 38 had no count.
- "In the prompt" does not mean "noticed". The median distance from the earlier answer to the end of the prompt was about 26,000 letters and digits.
- We only count exact repeats. Rephrased queries are not included.
- One data set, one fixed document set, and mostly one model. A live web search could change between calls.
- [Another check](../validation/README.md) found lower success in sessions with these repeats. It does not show that repeats cause failure.

[Run it yourself](../../../study/stage3/search-audit/README.md) · [All checks](checks.tsv)
