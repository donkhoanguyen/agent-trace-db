# How much of each model input repeats?

An agent often sends the whole conversation again with each request. This experiment counts how much recorded input text repeats, inside one run and across runs. One `trace_id` is one run.

It measures text. It can't tell you whether an action was wasted. A repeated input could be a retry, a normal request or the same call recorded twice.

See the [results and limits of the comparison](../../results/context/README.md).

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

Load the [full Exgentic data](../../docs/clickhouse-guide.md#load-the-full-data) and start the server. Use Python 3.11 or later. Wait until other experiments finish. Run these commands from the repository root in Bash.

The scripts read `tracedb.spans_trace`. They don't change it.

## Check the code

This uses made-up text and temporary files. It doesn't contact the server.

```sh
CLICKHOUSE="$PWD/.local/bin/clickhouse" python3 -B study/context/test_context.py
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

## Store repeated text once

`prototype.py` tests whether removing repeats still helps after compression. It stores the sample in three ways.

| Layout | What it stores |
|---|---|
| `raw` | Every complete input, in run order |
| `per_run` | Each distinct message once per run, plus a list of messages for each input |
| `shared` | Each distinct message once across the sample, plus the same kind of list |

It then rebuilds every input from both smaller layouts. It compares each one with a SHA-256 hash of the original. It prints sizes only if every hash matches.

```sh
scripts/ch --param_table=spans_trace --param_parts=16 < study/context/inputs.sql |
  python3 -B study/context/prototype.py --expect 39289 21299 1530795100 \
    --work .local/context > .local/context/sizes.tsv
```

Compare `total_bytes` for the same codec. A codec is a compression method. `total_bytes` includes the compressed text and the data needed to rebuild the inputs. `column_bytes_before_compression` includes ClickHouse's string lengths, so it is slightly larger than the input text.

As a check, the two `raw` totals should be close to the `trace` rows in [codecs.tsv](../../results/full/codecs.tsv): 408,513,364 bytes for LZ4 and 69,464,268 for ZSTD level 3.

The script uses `clickhouse local` in a temporary folder and removes the folder on exit. Sample mode accepts up to 2 GB of input. It checks for at least four times the input size in free space, or about 6.1 GB for this sample.

## Rebuild all recorded inputs

Full mode requires the exact totals below and at least 20.9 GB free. It skips writing a second copy of the original text. Compare the output with the two `trace` rows in the [Stage 1 full compression test](../../results/full/codecs-all.tsv). To repeat that baseline, run `python3 -B study/codecs.py --full`.

```sh
set -o pipefail
mkdir -p .local/context
scripts/ch --param_table=spans_trace --param_parts=1 < study/context/inputs.sql |
  python3 -B study/context/prototype.py --full --expect 626278 335077 20898018014 \
    --work .local/context > .local/context/full-sizes.tsv
```

Both modes count compressed column bytes. The message lists use differences between consecutive IDs before compression. Both methods use ZSTD for the ID columns. The presence flag uses the ClickHouse default. Small pieces can fill larger compression blocks than they would with default settings. The comparison measures the combined effect of these choices.

## What the results can't show

- **Useful work.** Repeated text doesn't mean an agent repeated an action, or that the action was unnecessary.
- **What the provider received.** We compare recorded inputs. The source format has fields for inputs that the publisher rebuilt. Our tables don't keep those fields, so we can't separate rebuilt inputs from original recordings.
- **Provider cache savings.** Token caches follow their own rules. Shared bytes don't prove a cache hit.
- **The same saving on all data.** The full test covers one data set. Other agents may send less history.
- **A finished database design.** We don't time reads or writes, or test deletes. The totals exclude run IDs, indexes, marks and the hashes used for checking. Finding repeats while loading also uses memory.
