# Repeat the Stage 2.1 comparisons

[Results and limits](../../../results/stage2.1/proof/README.md)

Use Linux on ARM64 for the pinned S3 server. Start with the [Stage 2 store](../../stage2/README.md).
Use the ClickHouse server on port 19091 with the database `tracedb`. It must contain
`spans_trace`, `split_time`, `full_swe_run`, `full_swe_model`, `study_session` and
`study_model`. The last two tables contain the 32-file sample.
The scripts copy the tables into a private server. They must be able to read the server's files.
Install Python 3 with boto3. Leave ports 19092, 19095, 19096, 19190 and 19191 free.

Run from the repository root. Use a fresh output directory. The private files go under
`$TRACEDB_LOCAL/input/stage21_proof_*`. Use an empty set of these directories for a new test.
Preparation skips tables and verified stores that already exist.

```bash
export TRACEDB_LOCAL="$PWD/.local"
p=study/stage2.1/proof
out="$TRACEDB_LOCAL/proof-results"
mkdir "$out"
cargo build --release -p tracestore --bins --examples
bash "$p/setup" "$TRACEDB_LOCAL/bin"
python3 -B "$p/prepare.py" base other > "$out/build.log"
python3 -B "$p/remote.py" > "$out/remote.tsv"
python3 -B "$p/users.py" --requests 512 --rounds 3 --by-question "$out/by-question.tsv" > "$out/users.tsv"
python3 -B "$p/burst.py" > "$out/burst.tsv"
python3 -B "$p/other.py" --sizes "$out/sizes.tsv" > "$out/other.tsv"
python3 -B "$p/prepare.py" more > "$out/more.log"
python3 -B "$p/memory.py" --peaks "$out/peaks.tsv" > "$out/memory.tsv"
python3 -B "$p/cold.py" > "$out/cold.tsv"
```

Run one command at a time on an otherwise idle machine. Check free disk space before
making five copies. After the S3 test, you can remove `s3`, `db_s3` and `cache` inside
`stage21_proof_lab`. After the checks, you can remove the two Parquet exports there.
Keep the original Stage 2 store. The cold test asks Linux to drop its cached pages.

## Use the server

```bash
target/release/tracestore --store .local/input/store http --queries 4 --waiting 1024 --memory-mb 4096
```

In a second terminal, send one JSON request. The reply contains tab-separated rows.

```bash
curl --fail-with-body http://127.0.0.1:19092/ --data '{"sql":"SELECT count(*) FROM spans"}'
```

Only use trusted clients on the same machine. There is no login. The server binds to
loopback. It rejects changes to the database and settings. A full queue returns HTTP 503.
Read the entire reply. An error after the first row breaks the connection.
The memory limit applies to reservations for operations such as sorting, grouping and
rebuilding messages. Parquet readers and response buffers can use additional memory.

For S3, copy a complete store to an immutable prefix. Set `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and `AWS_REGION`. Set `AWS_ENDPOINT_URL` for a compatible service.
Use `--store s3://bucket/prefix`. Restart the reader to change snapshots. It remembers the
list of parts and file sizes. Each part has its own message numbers.

To use another schema, sort the input Parquet files by run and then by step.
Pass `--layout` to `build`. See [SWE-agent](layouts/swe.json) and
[AgentLogs](layouts/agentlogs.json). Use `verify --sorted --from` with the original
file or folder. Use SQL for these layouts. Append and compaction require Exgentic columns.
