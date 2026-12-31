# Check whether agents look at their own edits

This study reads the SWE-bench shell commands in Exgentic. It finds the files each command changed or read, then follows each edit to the next look at the same file. It never runs a recorded command. [Results](../../../results/stage3/edit-audit/README.md)

## Run it

You need Python 3.11 or later, ClickHouse and all nine Exgentic files. You do not need a server. Run this from the project folder.

```sh
scripts/setup-clickhouse
scripts/fetch-exgentic
python3 -B -m unittest discover -s study/stage3/edit-audit
python3 -B study/stage3/edit-audit/run.py
```

If the files are elsewhere, pass `--clickhouse /path/to/clickhouse --input /path/to/folder`.

The script checks the file hashes. It stops unless it finds 626,278 steps, 10,581 traces and 10,573 sessions. It uses one ClickHouse thread and at most 4 GB of memory. The first run takes about three minutes.

It saves the recorded commands in `.local/edit-audit/calls.jsonl`, which Git ignores. Do not publish that file. Later runs reuse it. Delete it to start again. The reports hold only totals, model names and agent names.

## Check a sample by hand

```sh
python3 -B study/stage3/edit-audit/sample.py --draw 3
```

This writes 40 edits and 24 sessions to `.local/edit-audit/sample-3.txt`. It holds trace text, so keep it private. The same draw number and rules always give the same cases. We used draws 1 and 2 to check and fix the rules. The rules have changed since, so those numbers may now give some different cases. Use a new number for a fresh check.

## Rules

[shell.py](shell.py) lists what a command does. It splits the text into separate commands and follows `cd`. Each recorded call starts in `/testbed`.

- **Edits:** `sed -i`, `perl -i`, patches, `>` and `>>`, `tee`, `cp`, `mv` and Python that writes to a named file. It also follows scripts the agent saved with a redirect and then ran.
- **Looks:** `cat`, `sed`, `head`, `tail`, `nl` and `awk` on a named file, `grep` on a named file, and `git diff` when it shows that file.
- **Unclear:** variables, wildcards and broken quotes give an unknown file. A search across a folder is not a look at one file.

[audit.py](audit.py) follows each edit.

- An edit worked if its call returned exit code 0. This does not prove the file changed.
- A file is the agent's own if the agent's first recorded use of it was to write, copy or append to it. Other files under `/testbed` are project files.
- We stop at the first look, the next edit to that file, or an undo.
- New text means a line from the edit that no earlier output in the trace held. A short or repeated line can match by chance.
- A preview covers a read if every line shown is within 3, 10 or 20 lines of a line of new text.
- For the 1,273 sessions, we reuse [the first study's rule](../../workflows/calls.sql) for reads and changes. A session can fit several groups. We use the first match in the order shown in `pattern.tsv`.
