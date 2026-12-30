# How much of each model input repeats?

An agent often sends the whole conversation again with each request. This experiment counts how much recorded input text repeats, inside one run and across runs. One `trace_id` is one run.

It measures text. It can't tell you whether an action was wasted. A repeated input could be a retry, a normal request or the same call recorded twice.

There are no results here yet. We have only checked the code on small made-up inputs.

## What we count

`measure.py` cuts each input between messages. It keeps every byte, including spaces and punctuation. It then counts repeats in three ways.

| Name in the output | A repeat means |
|---|---|
| `whole_input` | The complete input matches an earlier one, byte for byte. |
| `shared_start` | Everything from the first byte to the end of this message matches an earlier input. |
| `message_anywhere` | This message matches an earlier one, even if the messages before it differ. |

Each count has three parts.

- `same_run`: this run already contained the text.
- `other_run`: only another run contained it.
- `new`: the first copy.

**Do not add the three kinds of repeat together.** A repeated input also has a repeated start and repeated messages.

`new_bytes` is the text left after removing repeats, before compression. `same_run_bytes + other_run_bytes` is the most text you could remove at that level. It excludes the space needed to put the inputs back together. Don't compare it with a compressed size.

`shared_start` stops at the last complete matching message. The two inputs may share a few more bytes. For the last two levels, `units` are messages plus one closing piece per input. `facts.inputs_kept_whole` counts inputs that weren't valid JSON lists. We treat each one as a single piece.

The quartiles show the share of input bytes with a `same_run` shared start in each run. Every run counts equally there, so a few huge runs can't dominate.

## Before you start

Load the [full Exgentic data](../../README.md#full-experiment) and start the server. Use Python 3.11 or later. Wait until other experiments finish. Run these commands from the repository root in Bash.

The scripts read `tracedb.spans_trace`. They don't change it.

## Check the code

This uses made-up text. It doesn't contact the server.

```sh
python3 -B study/context/test_context.py
```

## Count the repeats

Start with the sample. It has the same rows as the smaller [compression test](../../results/full/codecs.tsv).

```sh
set -o pipefail
mkdir -p .local/context
scripts/ch --param_table=spans_trace --param_parts=16 < study/context/inputs.sql |
  python3 -B study/context/measure.py --expect 39289 21299 1530795100 > .local/context/sample.json
```

Then read every run.

```sh
scripts/ch --param_table=spans_trace --param_parts=1 < study/context/inputs.sql |
  python3 -B study/context/measure.py --expect 626278 335077 20898018014 > .local/context/full.json
```

`--expect` gives the number of steps, inputs and input bytes. The script fails if any total differs, so a query that stops early can't produce a result. The output contains counts, operation names and roles. It has no prompts or run IDs.
