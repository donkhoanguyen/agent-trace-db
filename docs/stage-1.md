# What we learned from 80 million agent records in ClickHouse

We wanted to build a trace database in Rust. First we had to answer an awkward question. What would our database do better than a well-configured ClickHouse?

One way to find out was to give ClickHouse two jobs. Help a developer work out why one agent failed. Then help the same developer find out whether the problem affected other runs.

The first job rewards keeping a run together. The second can reward keeping a model's events together. On AgentLogs, the difference between the two arrangements was **3.7 milliseconds** for opening a session and **over half a second** for summarizing one model. If you spend most of your day comparing models, you might happily pay those extra 3.7 milliseconds.

The surprise was how much the order changed the size of the text. On Exgentic, the same compressor took **2.38 GB** to store the input messages in time order and **852 MB** in run order. That result raised another question. When an agent repeats itself, are we looking at wasted work, a useful habit, or just another copy of the conversation?

## What we built

A trace records what happened during an agent run. A step in that record is called a span. If an agent reads a file, edits it and runs a test, we might see three tool calls surrounded by several model calls. A session can contain more than one trace.

Our [Rust command-line tool](../src/main.rs) loads Exgentic into ClickHouse. It can show the steps of a run, search messages and summarize cost and token use. Python and SQL handle the other two imports and the wider experiments. ClickHouse stores the data and runs the queries. We built the DataFusion version later, in [Stage 2](stage-2.md).

We used all 526 source files selected for these three collections. We kept the fields needed for each test. The units differ across collections.

| Source | What we loaded | Why we chose it |
|---|---|---|
| [Exgentic](https://huggingface.co/datasets/Exgentic/traces-v2) | 626,278 steps in 10,581 traces | Detailed model inputs, tool results and times across coding, shopping, travel and other tasks |
| [AgentLogs](https://huggingface.co/datasets/risenlab/agentlogs) | 75,631,136 events in 624,668 sessions | Real coding activity from public GitHub repositories, including failed attempts |
| [SWE-agent](https://huggingface.co/datasets/nebius/SWE-agent-trajectories) | 4,311,283 messages in 80,036 attempts | Several agents can try the same issue. Each attempt uses one model. |

Our 24 GB ARM machine had four cores and a 150 GiB disk. The AgentLogs files alone took about 59 GiB to download. We [loaded ten files at a time](../scripts/load-all-agentlogs), checked their contents against the published file hashes and checked the row counts after each batch. Then we removed the new downloads. The last merge needed over 46 GiB of free space while ClickHouse combined the files.

## Which questions did we actually ask?

Suppose a developer reports that an agent keeps failing to run tests. The following is an example investigation. The queries are real. We didn't establish that these particular failures occurred.

| Question | What the query returns | What you might do next |
|---|---|---|
| [Where did this run go wrong?](../sql/queries/trace.sql) | Step names, parent IDs, times, status and tokens in order | Find the first failed step. A failed step can occur in a successful run. |
| [What did the agent see?](../sql/queries/full.sql) | All stored fields for the run, including prompts and tool results | Check whether the agent saw the error and changed its approach. |
| [Where else does this word occur?](../sql/queries/token.sql) | The newest 20 steps containing the word `error` | Pick other runs to inspect. A text match alone doesn't establish a failure. |
| [Was there a spike during this interval?](../study/queries.py) | Counts of operations, errors and input tokens in a fixed five-minute window | Compare with nearby windows before attributing it to a release. We timed one window. |
| [Which sessions cost the most?](../sql/queries/sessions.sql) | The 20 most expensive sessions, with step counts and outcomes | Inspect expensive failures. Session cost repeats on each step, so we count it once. |
| [Which models account for the work?](../sql/queries/stats.sql) | Calls, errors, token totals and the duration below which about 99% of calls finish | Identify a model worth investigating. The totals include retries, judges and simulated users. |
| [Did the problem persist across days?](../study/daily.sql) | Calls, errors and input tokens for each day and model | Decide whether to investigate a particular period. |
| [What happened on one model?](../study/queries.py) | AgentLogs event counts, distinct sessions and recorded prompt tokens by event type | Check the scale of a model-specific issue before opening individual sessions. |
| [How much text did each role produce?](../study/swe.py) | Message counts, attempts and text bytes by role for each SWE-agent model | Check whether tool output or another role accounts for most of the text. |

Here is the AgentLogs query behind our largest speed difference. We ran it on two copies of the same events, changing only the table name.

```sql
SELECT event_type, count(), uniqExact(session_id), sum(prompt_tokens)
FROM tracedb.full_model
WHERE model = 'gpt-5.3-codex'
GROUP BY event_type
ORDER BY event_type
```

Only events that carry that model name qualify. Some have no model recorded. This query cannot tell us the entire cost of every session that used the model.

**How do we know these questions are useful?** We know what they cost to answer. We chose them ourselves, so we don't know how often people ask them or whether the answers change a decision. A good test would start with a real incident. Ask a developer to diagnose it, record the questions they ask in order, and check which answer led to a fix. Repeat for a cost review. Use the observed mix of questions to decide which queries deserve the most attention.

## What a different sort order buys you

ClickHouse stores each column separately. It can count errors without reading long prompts. Within each table it sorts rows by the fields in the table's `ORDER BY` rule. We changed that order and kept the same records. We didn't test different ways to partition a table into batches such as calendar months.

Imagine two agents working at the same time. In time order their steps might be `A1 B1 A2 B2 A3 B3`. In run order they become `A1 A2 A3 B1 B2 B3`. Now imagine that each step carries a long conversation.

| Question | Run or session first | Other order |
|---|---:|---:|
| Read a complete Exgentic trace | 10.5 ms | 43.9 ms by time |
| Read one of the three largest traces | 110.9 ms | 628.6 ms by time |
| Summarize five minutes of activity | 12.7 ms | 4.2 ms by time |
| Read an AgentLogs session | 5.3 ms | 9.0 ms by model |
| Summarize events for one AgentLogs model | 539.2 ms | 22.8 ms by model |
| Read a SWE-agent attempt, first round | 7.5 ms | 8.3 ms by model |

These are median server times. The [AgentLogs model query](../results/full/study-summary.tsv) checked 75.6 million rows in session order and 1.5 million in model order. The model it selected matters. On [SWE-agent](../results/full/swe-1-summary.tsv), putting the model first cut one model's summary from 35.0 to 6.1 ms. For the most common model, it cut 51.6 to 46.5 ms. There was little data to skip.

When we asked for totals across all Exgentic models, both arrangements took about 23 ms. Both had to check every step.

## Why SWE-agent barely changed

ClickHouse can skip groups of rows called granules. We [counted the groups](../study/groups.sql) that contained each run's steps. This part covered every run in both arrangements.

| Share of runs that fit in one group | Run or session first | Other order |
|---|---:|---:|
| Exgentic | 84.66% | 35.51% by time |
| AgentLogs | 88.33% | 5.33% by model |
| SWE-agent | 99.36% | 99.35% by model |

For SWE-agent, each attempt uses one model. Sorting by model and then by attempt still keeps the messages together. Out of 80,036 attempts, putting the attempt ID first helped just **eight more attempts** fit in one group.

AgentLogs records the model on each event. Some events have no model name. Sorting by that field can split one session across groups. The two data sets look similar on paper because both describe coding agents. They behave differently on disk.

Group sizes vary. These counts show where the steps sit. A query can still check other groups to find them.

## Could an index solve this?

We added a small index to the time-sorted Exgentic table. ClickHouse calls it a projection. It records where each trace's rows are. We lowered the size threshold for using it and turned off a preference for reading in time order. We used the same settings for all three lookup tests.

The median number of rows checked fell from 626,278 to 1,986. The median time fell from 43.9 to 30.7 ms. Keeping the steps together still won at 10.5 ms.

The three largest traces help explain the gap. With or without the index, ClickHouse processed about 2.7 GB of data in time order. In run order it processed about 94 MB. The index could point to the right rows, but ClickHouse still had to unpack the surrounding text. These counts measure data processed inside ClickHouse. Physical disk reads can differ.

Two other features helped with narrower questions.

- A word index cut the search for the newest 20 matches of `error` from 36.3 to 11.3 ms on the same table. We didn't time arbitrary phrases or semantic search.
- A materialized view kept daily totals up to date as rows arrived. Reading those totals took 2.2 ms. Adding up the original 360,705 calls took 8.5 ms. All 72 totals matched. We haven't measured the extra cost of maintaining them during continuous writes.

## What does repeated text tell us?

We took the same 20.9 GB of input messages and compressed them in two orders. The [first test](../results/full/codecs.tsv) included 39,289 steps. The [full test](../results/full/codecs-all.tsv) included all 626,278.

| Compression method | Time order | Run order | Saving on sample | Saving on full data |
|---|---:|---:|---:|---:|
| LZ4 | 6.00 GB | 5.16 GB | 7% | 14% |
| ZSTD level 3 | 2.38 GB | 0.85 GB | 32% | 64% |

These figures cover one column. The [whole tables](../results/full/storage.tsv) used 1.30 vs 2.58 GB for Exgentic, 20.01 vs 24.89 GB for AgentLogs and about 0.52 GB either way for SWE-agent. The Exgentic table sorted by run also includes the word index.

An agent often sends earlier messages again with its next request. Storing those requests together may let the compressor reuse more text. We haven't measured how much of the saving comes from that effect. **A 64% saving on disk tells us nothing by itself about how many agent actions we could remove.**

Consider three cases.

| What repeats | What it might mean | Evidence to look for |
|---|---|---|
| The same instructions appear in every prompt | The application sends conversation history again | Compare message content and check whether the provider reports cached input tokens. |
| An agent runs the same failing test six times | It may be stuck, or the test may fail intermittently | Check for code changes, different outputs, changed dependencies and retries required by policy. |
| Many agents reproduce a bug, edit a file, then run a focused test | This may be a useful procedure worth turning into a tool | Compare similar tasks with and without the sequence. Test it on new tasks. |

Prior work gives us a starting point. [Analyzing and Mitigating Cost-Inefficient Behaviors in Coding Agents](https://arxiv.org/abs/2609.30725) studies repeated retrieval, scripts and tests. [Agent Workflow Memory](https://arxiv.org/abs/2409.07429) extracts common routines from past runs and supplies them to agents on later tasks.

A first experiment could record a content ID for each file version, tool input and result. A content ID is a short value computed from the contents. It lets us recognize an unchanged file even when the agent reads it in two different runs. We'd also need to record which actions changed the working state and how the task ended. Our current tables don't consistently capture that information.

Then ask which repeated calls returned the same result without any relevant change, and which sequences recur across successful attempts. Review examples before automating anything. A successful team may simply have easier tasks. Try the proposed shortcut or tool on new, comparable tasks and measure success, cost and time together.

## What would we build next?

The first ClickHouse design to beat keeps the full text once, sorted by run. A second, smaller table holds the times, IDs, model names, errors and token counts needed for summaries. Keeping two full Exgentic copies cost 3.88 GB. Can the smaller table match the 4.2 ms time summary while preserving fast lookups?

The output could be a saved SQL query, a small result file and an HTML report generated when someone asks a question. A permanent dashboard makes sense if someone needs to watch the same numbers repeatedly. Either way, the report should show which data and query produced it.

[ClickHouse can also read Iceberg tables](https://clickhouse.com/docs/reference/engines/table-engines/integrations/iceberg). Iceberg gives us a way to describe a shared collection of data files. We could have ClickHouse and DataFusion read the same snapshot to compare how they execute a query. We'd separately compare the best complete storage design each can offer. Those experiments answer different questions.

This stage tested only ClickHouse's native MergeTree tables. We tested [Iceberg](../results/iceberg/README.md) and [DataFusion](stage-2.md) later. We still haven't shown a reason to replace ClickHouse, and SmithDB remains untested.

## How much confidence should we have?

We ran **969 timed queries** on ClickHouse 26.12.11.7. We warmed each query first, rotated the order, disabled query result and condition caches, and compared the answers. Files could stay in memory. We ran one timed query at a time with no imports in progress.

We timed 15 individual examples per data set. We picked three from each quarter of the size ranking and included the three largest. The SWE-agent rounds repeated the same attempts. These times don't predict the experience of every user.

We checked [counts and checksums for every run](../results/full/all.tsv) across the tables. They matched. Those checks can't detect fields omitted from both imports. We also changed merge settings for the large AgentLogs import, so the earlier sample and full timings differ in more than data volume.

For the commands, settings and raw measurements, see the [full experiment](../results/full/README.md). To try the tool with 150 sessions, start with the [small example](../README.md#try-150-sessions).
