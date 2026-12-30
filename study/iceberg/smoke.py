"""Check the Iceberg copy on made-up rows. No server or download is needed.

Run python3 -B study/iceberg/smoke.py from the repository root.
"""
import argparse
import json
import re
import subprocess
import tempfile
from pathlib import Path

from tables import (ANALYTICS, ICEBERG, LOOKUPS, NATIVE, ORDER, ROOT, WRITE, create, snapshot, sql,
                    variants)

# 40 traces of 50 steps that overlap in time. Include NULL, empty text, tabs, new
# lines and non-ASCII text.
ROWS = """INSERT INTO tracedb.{table:Identifier}
SELECT concat('session-', toString(t)), if(t % 2, 'code', 'shop'), 'made-up',
       if(t % 3 = 0, NULL, t % 3 = 1), if(t % 5 = 0, NULL, t / 7),
       leftPad(toString(t), 4, '0'), leftPad(toString(number), 6, '0'),
       if(s = 0, NULL, leftPad(toString(number - 40), 6, '0')),
       if(s % 2, 'execute_tool', 'chat'), if(s % 2, 'execute_tool', 'chat'),
       if(s % 4 = 0, NULL, 'agent'), if(s % 2, NULL, concat('model-', toString(t % 3))),
       if(s % 2, 'shell', NULL),
       toDateTime64('2026-01-28 14:58:00.123456', 6, 'UTC') + toIntervalMillisecond(number * 300),
       if(s = 49, NULL, start + toIntervalMicrosecond(1000 + number * 7)),
       if(s % 11 = 10, 2, 1), if(s % 11 = 10, 'failed', NULL),
       if(s % 2, NULL, 100 + s), if(s % 2, NULL, s),
       if(s % 2, NULL, concat('caf\\u00e9\\t', repeat('history\\n', s))), if(s % 2, NULL, ''),
       if(s % 2, '{"cmd": "test"}', NULL), if(s % 11 = 10, NULL, if(s % 13 = 1, 'an error here', 'ok'))
FROM (SELECT number, number % 40 AS t, intDiv(number, 40) AS s,
             toDateTime64('2026-01-28 14:58:00.123456', 6, 'UTC') + toIntervalMillisecond(number * 300) AS start
      FROM numbers(2000))"""


def check(ok, message):
    if not ok:
        raise SystemExit(f'FAILED: {message}')
    print(f'ok: {message}')


def main(binary, tmp):
    def local(text, flags=(), /, **params):
        if not any(f.startswith('--max_threads') for f in flags):
            flags = ['--max_threads=1', *flags]
        cmd = [binary, 'local', '--path', f'{tmp}/db', '-q', text, *flags,
               *(f'--param_{k}={v}' for k, v in params.items())]
        done = subprocess.run(cmd, capture_output=True, text=True)
        if done.returncode:
            raise RuntimeError(done.stderr)
        # local prints profile events with the other messages.
        return done.stderr if '--print-profile-events' in flags else done.stdout

    print(local('SELECT version()').strip())
    local('CREATE DATABASE tracedb ENGINE = Atomic')
    for layout, table in NATIVE.items():
        local((ROOT / 'sql/spans.sql').read_text() + (ROOT / f'sql/by_{layout}.sql').read_text(),
              table=table)
        if layout == 'trace':
            local((ROOT / 'sql/text_index.sql').read_text(), table=table)
        local(ROWS, table=table)
        # Small blocks and a tiny sort buffer give several files, as the full copy should.
        # Reading in order would return this small table as one block.
        totals = create(local, layout, f'{tmp}/{ICEBERG[layout]}',
                        iceberg_insert_max_sort_buffer_bytes=20000, max_block_size=100,
                        min_insert_block_size_bytes=0, optimize_read_in_order=0)
        check(totals.startswith('2000\t40\t'), f'{ICEBERG[layout]} has the same rows as {table}')
    pins = {layout: snapshot(local, layout) for layout in ORDER}

    queries = {name: variants(name, pins, trace='0007') for name in LOOKUPS}
    queries |= {name: variants(name, pins, **params) for name, params in ANALYTICS.items()}

    def answers(name):
        return [local(text, flags, **params) for text, params, flags in queries[name].values()]

    before = {name: answers(name) for name in queries}
    for name, results in before.items():
        check(results[0] and len(set(results)) == 1, f'{name} gives {len(results)} equal answers')

    text, params, flags = queries['full']['iceberg_trace']
    events = local(text, [*flags, '--print-profile-events'], **params)
    skipped = re.search(r'IcebergMinMaxIndexPrunedFiles: (\d+)', events)
    files = int(local(sql('files.sql'), table=ICEBERG['trace']).split()[2])
    check(files > 1 and skipped and int(skipped[1]) > 0,
          f'the trace lookup skips {skipped and skipped[1]} of {files} files')

    # Prove that the checksum sees one changed field, and that the pin holds.
    base = local(sql('check.sql'), table=ICEBERG['trace'])
    changed = local(sql('check.sql').replace(
        'tuple(* REPLACE (', "tuple(* REPLACE (if(span_id='000007', 'x', name) AS name, "),
        table=ICEBERG['trace'])
    check(base != changed, 'the checksum changes when one field changes')
    for table in ICEBERG.values():
        local("""INSERT INTO tracedb.{table:Identifier}
                 SELECT * REPLACE ('999999' AS span_id) FROM tracedb.spans_time LIMIT 1""",
              WRITE, table=table)
        count = local('SELECT count() FROM tracedb.{table:Identifier}', table=table)
        check(int(count) == 2001, f'{table} accepts one more row')
    check(all(answers(name) == old for name, old in before.items()),
          'queries pinned to the first snapshot still give the first answers')
    try:
        snapshot(local, 'time')
    except ValueError:
        check(True, 'the comparison refuses a table with a second snapshot')
    else:
        check(False, 'the comparison refuses a table with a second snapshot')

    try:
        from pyiceberg.table import StaticTable
    except ImportError:
        print('skipped: PyIceberg is not installed, so no other reader checked the files')
        return
    for layout, table in ICEBERG.items():
        # v1 is the empty table. The copy writes v2. The extra row writes v3.
        other = StaticTable.from_metadata(f'{tmp}/{table}/metadata/v2.metadata.json')
        check(str(other.current_snapshot().snapshot_id) == pins[layout],
              f'PyIceberg finds the same {table} snapshot')
        fields = ['trace_id', 'span_id', 'status_code', 'input_tokens', 'input_messages']
        rows = other.scan(selected_fields=tuple(fields)).to_arrow().to_pylist()
        ours = local(f"""SELECT {', '.join(fields)} FROM tracedb.{table}
                         ORDER BY span_id FORMAT JSONCompactEachRow""",
                     [f'--iceberg_snapshot_id={pins[layout]}',
                      '--output_format_json_quote_64bit_integers=0'])
        check(sorted(([r[f] for f in fields] for r in rows), key=lambda r: r[1])
              == [json.loads(line) for line in ours.splitlines()],
              f'PyIceberg reads the same {len(rows)} rows and {len(fields)} fields from {table}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--clickhouse', default=str(ROOT / '.local/bin/clickhouse'))
    with tempfile.TemporaryDirectory(prefix='tracedb-iceberg-') as directory:
        main(str(Path(parser.parse_args().clickhouse).resolve()), directory)
