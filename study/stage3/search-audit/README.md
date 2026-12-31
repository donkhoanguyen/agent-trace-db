# Check repeated searches

This study asks if an agent could still see an earlier answer when it sent the same search again. [Read the results](../../../results/stage3/search-audit/README.md).

## Run it

You need Python 3.11 or later, the ClickHouse binary and the nine Exgentic files. You do not need a server. From the project folder:

```sh
scripts/setup-clickhouse
scripts/fetch-exgentic
(cd .local/input && sha256sum -c ../../datasets/exgentic.sha256)
python3 -B study/stage3/search-audit/test_audit.py
python3 -B study/stage3/search-audit/run.py --out results/stage3/search-audit
```

If the files are elsewhere, pass `--clickhouse` and `--input`. For the tests, set `CLICKHOUSE=/path/to/clickhouse`. The run took about 3 minutes and 3.3 GB of memory for Python on our machine. ClickHouse uses one thread and at most 5 GB. The run needs about 5 GB of free disk.

The script keeps a working copy of the trace text in a private folder and deletes it at the end. The reports hold totals and model names only. To inspect cases yourself, add `--sample 48`. This writes trace text to `.local/search-audit-private/`. Git ignores that folder. Do not share it.

## How it works

1. [extract.sql](extract.sql) reads the BrowseCompPlus steps. The unchanged [earlier rules](../../workflows/prepare.sql) then find the 679 searches.
2. [audit.py](audit.py) links each search to the model response that asked for it. It uses the call ID if there is one. If not, it matches both lists in order. If more than one response fits, it keeps all of them and reports the case as unclear when they disagree.
3. It looks for the earlier answer in the prompt recorded with that response. It compares letters and digits only, because logs wrap lines and nest quotes.
4. [run.py](run.py) adds up the results and the limits.

We cannot use time to decide what came first. Most tool steps have filled-in times, one second apart from the start of the run.

## Words in the reports

| `earlier_result_in_prompt` | Meaning |
|---|---|
| `full` | The whole earlier answer is there |
| `all_documents` | Each document's text is there, but not the answer as one block |
| `part` | Some of the documents are there |
| `none` | None of them are there |
| `earlier_failed` | No earlier search returned a document |
| `same_response` | One response asked for both searches |
| `no_link` | We cannot find the response that asked |
| `link_unclear` | Several responses fit and they disagree |

The proposed rule fires only on `full`. The `repeat_result` column describes what came back later. It never affects the rule.
