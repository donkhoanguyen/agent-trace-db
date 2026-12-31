"""Make the data for the tests. Run it under the machine lock. Each step runs once.

  python3 -B study/stage2.1/proof/prepare.py base   # copy the ClickHouse tables, put the Exgentic files on S3
  python3 -B study/stage2.1/proof/prepare.py other  # SWE-agent and AgentLogs in both programs
  python3 -B study/stage2.1/proof/prepare.py more   # five copies of the Exgentic steps in both programs
"""
import json
import shutil
import subprocess
import sys
import time

import lab
from engines import ClickHouse

COPIES = 5
# Row groups stay small, so the export and the build use little memory.
PARQUET = dict(output_format_parquet_row_group_size=8192, output_format_parquet_compression_method='zstd',
               max_threads=2, engine_file_truncate_on_insert=1)
SMALL = {
    'swe': 'model, run_id, step, role',
    'agentlogs': 'model, session_id, entry_index, event_type, created, prompt_tokens, completion_tokens',
}
SOURCES = {
    # A run ID is a name, not an amount. Our format needs text, so sort it as text.
    'swe': """SELECT toString(run_id) AS run_id, step, toString(model) AS model, role, message
              FROM tracedb.full_swe_run ORDER BY run_id, step""",
    'agentlogs': """SELECT session_id, entry_index, toString(event_type) AS event_type, toString(model) AS model,
              created, prompt_tokens, completion_tokens, messages
              FROM tracedb.study_session ORDER BY session_id, entry_index""",
}


def run(sql, **settings):
    return b''.join(ClickHouse(lab.PRIVATE).send(sql, {}, **settings)[1]).decode()


def exists(table):
    return run(f'EXISTS TABLE tracedb.{table}').strip() == '1'


def timed(name, action):
    start = time.monotonic()
    result = action()
    print(json.dumps({'step': name, 'seconds': round(time.monotonic() - start, 1), 'result': result}), flush=True)
    return result


def build(name, source, *flags):
    """Build a store and compare every field with the source."""
    store = lab.INPUT / f'stage21_proof_{name}'
    checked = lab.LAB / f'{name}.checked'
    if checked.exists():
        return
    # A store that failed its check is not worth keeping.
    shutil.rmtree(store, ignore_errors=True)
    command = [lab.TRACESTORE, '--store', store]
    built = timed(f'build {name}', lambda: json.loads(
        subprocess.check_output([*command, 'build', '--from', source, *flags])))
    timed(f'verify {name}', lambda: subprocess.check_output(
        [*command, 'verify', '--sorted', '--from', source], text=True).strip())
    checked.touch()
    return built


def one_part(table):
    run(f'OPTIMIZE TABLE tracedb.{table} FINAL')
    return run(f"""SELECT count(), sum(rows), sum(bytes_on_disk), sum(secondary_indices_compressed_bytes)
                   FROM system.parts WHERE active AND database='tracedb' AND table='{table}'""").strip()


def base():
    with lab.clickhouse():
        lab.copy_tables(['spans_trace', 'split_time'])
    with lab.gateway(), lab.delay():
        client = lab.s3()
        for path in sorted((lab.INPUT / 'store').resolve().iterdir()):
            client.upload_file(str(path), 'lab', f'store/{path.name}')
        # The same tables on an S3 disk, read directly or through a cache on the local disk.
        with lab.clickhouse('db_s3'):
            shared = ClickHouse(lab.SHARED)
            for prefix, policy in (('s3', 's3'), ('cached', 's3_cached')):
                for table, name in (('spans_trace', f'{prefix}_trace'), ('split_time', f'{prefix}_time')):
                    if exists(name):
                        continue
                    ddl = shared.query(f'SHOW CREATE TABLE tracedb.{table} FORMAT TSVRaw')
                    run(ddl.replace(f'tracedb.{table}', f'tracedb.{name}').replace(
                        'index_granularity = 8192', f"index_granularity = 8192, storage_policy = '{policy}'"))
                    timed(name, lambda: run(
                        f"INSERT INTO tracedb.{name} SELECT * FROM remote('127.0.0.1:19090', tracedb.{table})",
                        max_threads=2, max_insert_threads=1))
                    timed(f'{name} merge', lambda: one_part(name))
                    # Delete the small parts now. ClickHouse would do it later, during the test.
                    run(f'ALTER TABLE tracedb.{name} MODIFY SETTING old_parts_lifetime = 1')
            while run("SELECT count() FROM system.parts WHERE NOT active AND database='tracedb'").strip() != '0':
                time.sleep(2)
            time.sleep(5)


def other():
    lab.copy_tables(['full_swe_run', 'full_swe_model', 'study_session', 'study_model'])
    for name, source in SOURCES.items():
        path = lab.LAB / f'{name}.parquet'
        if not path.exists():
            target = path.relative_to(lab.INPUT)
            timed(f'export {name}', lambda: run(f"INSERT INTO FUNCTION file('{target}', Parquet) {source}", **PARQUET))
        layout = f'--layout={lab.HERE / "layouts" / name}.json'
        build(name, path, layout)
        build(f'{name}_whole', path, layout, '--whole-inputs')
        # The design that won on Exgentic: one full table, and a small table in another order.
        table = {'swe': 'full_swe_run', 'agentlogs': 'study_session'}[name]
        small = f'small_{name}'
        if not exists(small):
            fields = SMALL[name]
            keys = ', '.join(fields.split(', ')[:3])
            run(f'CREATE TABLE tracedb.{small} ENGINE=MergeTree ORDER BY ({keys}) AS '
                f'SELECT {fields} FROM tracedb.{table}')
            timed(small, lambda: one_part(small))


def more():
    folder = lab.LAB / 'more'
    folder.mkdir(exist_ok=True)
    # A digit in front keeps the copies apart and keeps their order. Each copy starts 120 days later.
    change = """* REPLACE (concat('{k}', trace_id) AS trace_id, concat('{k}', session_id) AS session_id,
        start_time + INTERVAL {days} DAY AS start_time, end_time + INTERVAL {days} DAY AS end_time)"""
    if not exists('more_trace'):
        for table, source in (('more_trace', 'spans_trace'), ('more_time', 'split_time')):
            run(run(f'SHOW CREATE TABLE tracedb.{source} FORMAT TSVRaw').replace(source, table))
        # Release obsolete parts before exporting the five copies.
        run('ALTER TABLE tracedb.more_trace MODIFY SETTING old_parts_lifetime = 1')
        for k in range(COPIES):
            fields = change.format(k=k, days=120 * k)
            timed(f'insert copy {k}', lambda: run(
                f'INSERT INTO tracedb.more_trace SELECT {fields} FROM tracedb.spans_trace',
                max_threads=2, max_insert_threads=1))
        run('INSERT INTO tracedb.more_time SELECT start_time, trace_id, span_id, operation, model, status_code, '
            'input_tokens, output_tokens FROM tracedb.more_trace', max_threads=1)
        for table in ('more_trace', 'more_time'):
            timed(f'{table} merge', lambda: one_part(table))
    plain = """* REPLACE (toString(benchmark) AS benchmark, toString(harness) AS harness, toString(operation) AS operation,
        CAST(actor_role AS Nullable(String)) AS actor_role, CAST(model AS Nullable(String)) AS model,
        CAST(tool AS Nullable(String)) AS tool)"""
    for k in range(COPIES):
        path = folder / f'{k}.parquet'
        if not path.exists():
            timed(f'export copy {k}', lambda: run(
                f"""INSERT INTO FUNCTION file('{path.relative_to(lab.INPUT)}', Parquet) SELECT {plain}
                    FROM tracedb.more_trace WHERE startsWith(trace_id, '{k}')
                    ORDER BY trace_id, start_time, span_id""", **PARQUET))
    build('more', folder)


if __name__ == '__main__':
    lab.LAB.mkdir(exist_ok=True)
    for step in sys.argv[1:]:
        if step == 'base':
            base()
            continue
        with lab.clickhouse():
            {'other': other, 'more': more}[step]()
