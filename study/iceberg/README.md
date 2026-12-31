# Can ClickHouse query agent traces in Iceberg files?

Yes. [All six questions gave the same answers](../../results/iceberg/README.md) on the complete Exgentic data set. Iceberg used less space. ClickHouse opened a run faster from its own run-sorted table.

Apache Iceberg describes a table made of ordinary data files. Here the data files use Parquet, a format that stores each column separately. Each change to the table creates a snapshot, which is a fixed list of files. Another program can read the same snapshot.

MergeTree is ClickHouse's own table format. Our [Stage 1 tests](../../results/full/README.md) used it.

## Two separate comparisons

| Question | What stays the same | What changes |
|---|---|---|
| How does storage affect ClickHouse? | ClickHouse, rows, fields, row order and questions | MergeTree or Iceberg |
| How do ClickHouse and DataFusion run a query? | One Iceberg snapshot and its files | The program that reads them |

`compare.py` runs the first comparison. For the second one, give DataFusion the same snapshot. Do not compare DataFusion on Iceberg with ClickHouse on MergeTree and call the difference engine speed. That test changes the engine and the storage together.

## Check it on made-up rows

You need Python 3.11 or later and the ClickHouse program. Run this from the repository root:

```sh
scripts/setup-clickhouse
python3 -B study/iceberg/smoke.py
```

The test makes 2,000 rows in 40 traces. It uses a temporary directory and one thread. It starts no server. Every check must print `ok`.

The test compares two checksums over all 23 stored fields. It runs six queries on both formats and both row orders. It adds a row and checks that the old snapshot still gives the old answers.

To check the files with a second reader, install PyIceberg in a separate Python environment. We used PyIceberg 0.12.0 and PyArrow 27.0.0. Both tables gave the same 2,000 rows for the five fields we checked.

```sh
python3 -m venv .local/pyiceberg
.local/pyiceberg/bin/pip install 'pyiceberg[pyarrow]==0.12.0' pyarrow==27.0.0
.local/pyiceberg/bin/python -B study/iceberg/smoke.py
```

## Copy the full Exgentic tables

Load [all Exgentic files](../../docs/clickhouse-guide.md#load-the-full-data) first. Keep the server running. Stop other imports. Keep 10 GB of disk space free.

```sh
mkdir -p .local/iceberg-results
scripts/ch < sql/storage.sql | grep -E '^table|^spans_(time|trace)[[:space:]]' > .local/iceberg-results/native.tsv
python3 -B study/iceberg/load.py > .local/iceberg-results/load.tsv
```

This reads `spans_time` and `spans_trace`. It does not change them. It writes `iceberg_time` and `iceberg_trace` below `iceberg/` in the server's input directory. Then it compares every stored field with the source and records the file checksums.

Do not write to the Iceberg tables after this step. Do not move their directory. The table description contains full file paths.

## Time the queries

```sh
python3 -B study/iceberg/compare.py full trace window stats sessions > .local/iceberg-results/queries.tsv
python3 -B study/iceberg/compare.py token --repeats 1 > .local/iceberg-results/token.tsv
for name in queries token; do
    .local/bin/clickhouse local --input-format TSVWithNames --queries-file study/summary.sql \
        < ".local/iceberg-results/$name.tsv" > ".local/iceberg-results/$name-summary.tsv"
done
sha256sum --quiet -c .local/iceberg-results/*.sha256
```

The last command prints nothing if the Iceberg files did not change.

| Name | Question |
|---|---|
| `full` | What are all the stored fields of this trace? |
| `trace` | What are the steps, times and token counts of this trace? |
| `window` | What happened in one five-minute period? |
| `stats` | How many calls, errors and tokens did each model have? |
| `sessions` | Which 20 sessions cost the most? |
| `token` | Which are the newest 20 steps that contain `error`? |

The first two use 15 traces of different sizes. The script warms each query once and times it three times. It changes which table goes first. It stops if two tables give different answers.

The word search runs alone because Iceberg may need to read most of the message text. `native_trace_index` uses the ClickHouse word index. The other results do not. Compare `native_trace` with `iceberg_trace` to see the storage difference without that index.

## What this comparison can tell you

Both formats use the same two row orders. Some differences remain because they are part of each format:

- MergeTree uses `LowCardinality` for repeated labels. This stores each label once and uses short references. ClickHouse 26.12.11.7 rejected this type in Iceberg.
- MergeTree and Parquet group and compress rows differently. We use the default Parquet settings, which compress every column with ZSTD.
- Compare the time and the answers. Do not compare `read_rows` or `read_bytes` as disk reads. Each format counts them in its own way.
- Compare Iceberg `data_bytes` plus `metadata_bytes` with MergeTree `disk_bytes`. For `spans_trace`, subtract the word index first.

These tests use one local disk, with files in memory. They do not tell us about cloud storage, a catalog service, simultaneous users or frequent small writes.

## Limits we found

We checked these on 26.12.11.7 unless a link says otherwise.

- Iceberg writes are a [beta feature](https://clickhouse.com/docs/reference/functions/table-functions/iceberg#writes-into-iceberg-table). They need `allow_insert_into_iceberg=1`. The scripts set it only for their own writes.
- ClickHouse reads Iceberg versions 1 and 2. [Version 3 support is partial](https://clickhouse.com/docs/reference/functions/table-functions/iceberg). Our tables use version 2.
- Iceberg has no 8-bit integer, so [`status_code` becomes `Int32`](https://clickhouse.com/docs/reference/engines/table-engines/integrations/iceberg#schema-and-write-compatibility-limitations). The values do not change.
- ClickHouse [writes times without a time zone](https://clickhouse.com/docs/reference/engines/table-engines/integrations/iceberg#schema-and-write-compatibility-limitations). The scripts read them as UTC. The Parquet files mark the same times as UTC, so another reader may see two different types. PyIceberg read them.
- ClickHouse rejected a calculated (`ALIAS`) column. The failed command still left a metadata file, which blocked the next attempt. Delete a failed table's directory before you try again.
- ClickHouse stores the smallest and largest value of each column for each file. It uses them to skip files. In the made-up test, one trace lookup skipped 19 of 20 files.
- Those values can contain a whole message. Twenty rows with messages of about 1 MB each made a 2 MB metadata file next to a 36 KB data file. Check `metadata_bytes` after the full copy. Treat metadata as private data. Do not commit it.

## Give the snapshot to another program

Use `.local/input/iceberg/iceberg_trace/metadata/v2.metadata.json`. The `iceberg_time` table has the same file name. Version 1 is the empty table. Version 2 holds the copied rows.

Check that the program reports the snapshot number from `load.tsv`. Run it on the same machine because the file paths are absolute. Compare the answers before you compare times.

## Remove the copies

These commands delete only the Iceberg copies. The table command alone leaves the files on disk.

```sh
scripts/ch -q "DROP TABLE IF EXISTS tracedb.iceberg_time SYNC; DROP TABLE IF EXISTS tracedb.iceberg_trace SYNC"
rm -r .local/input/iceberg
```
