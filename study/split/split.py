"""Test one full table in run order plus one small table in time order.

Run from the repo root: python3 -B study/split/split.py build|disk|bench
"""
import argparse
import os
import sys
from itertools import chain
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from queries import LOOKUP, QUERIES, analytics, cohort
from run import measure, query as server_query

STEPS = 626278
ORIGINALS = {'time': 'spans_time', 'trace': 'spans_trace'}
# "split" is the design under test. spans_trace is the original table, not a copy.
DESIGNS = {
    'time': ['spans_time'],
    'trace': ['spans_trace'],
    'both_full': ['spans_time', 'spans_trace'],
    'split': ['spans_trace', 'split_time'],
    'split_small_table_only': ['split_time'],
    'time_plus_projection': ['spans_time', 'study_projection'],
}


def check(query):
    """Compare every copied field and every five-minute answer with both originals."""
    for name in ['rows.sql', 'windows.sql']:
        sql = (HERE / name).read_text()
        expected = query(sql, table='split_time')
        for table in ORIGINALS.values():
            if query(sql, table=table) != expected:
                raise ValueError(f'{name}: split_time does not match {table}')
    # expected holds the last result: one line per window and operation.
    return len(expected.splitlines())


def build(query, steps=STEPS):
    for table in ORIGINALS.values():
        found = int(query('SELECT count() FROM tracedb.{table:Identifier}', table=table))
        if found != steps:
            raise ValueError(f'{table} has {found} steps, expected {steps}')
    query('DROP TABLE IF EXISTS tracedb.split_time SYNC')
    query((HERE / 'schema.sql').read_text())
    return check(query)


def part_files(path):
    """Map each file's identity to its size. Hard links have the same identity."""
    def fail(error):
        raise error

    files = {}
    for folder, _, names in os.walk(path, onerror=fail):
        for name in names:
            info = os.stat(os.path.join(folder, name))
            files[info.st_dev, info.st_ino] = info.st_size
    if not files:
        raise ValueError(f'No files in {path}')
    return files


def disk(query):
    """Yield the size of each design. Count a file once even if two tables use it."""
    data = query("""SELECT table, path, bytes_on_disk FROM system.parts
                    WHERE active AND database='tracedb' ORDER BY table, name""")
    tables = {}
    for table, path, size in (line.split('\t') for line in data.splitlines()):
        if any(table in names for names in DESIGNS.values()):
            tables.setdefault(table, []).append((int(size), part_files(path)))
    for design, names in DESIGNS.items():
        if missing := [name for name in names if name not in tables]:
            print(f'Skipped {design}: no {", ".join(missing)}', file=sys.stderr)
            continue
        parts = [part for name in names for part in tables[name]]
        reported = sum(size for size, _ in parts)
        separate = sum(sum(files.values()) for _, files in parts)
        unique = {}
        for _, files in parts:
            unique.update(files)
        total = sum(unique.values())
        yield design, '+'.join(names), len(parts), reported, total, separate - total


def cases(query):
    """Use the Stage 1 lookups and time window. Add the small table to the window."""
    sql = (QUERIES / 'full.sql').read_text()
    for i, (key, count, bucket) in enumerate(cohort(query, 'spans_time', 'trace_id', 3)):
        # Split lookups read spans_trace, so "trace" is also the split result.
        yield 'full', bucket, i, int(count), {
            label: (sql, dict(table=table, trace=key), LOOKUP)
            for label, table in ORIGINALS.items()
        }
    for case, bucket, i, count, variants in analytics(5):
        if case == 'window':
            window, _, flags = variants['time']
            yield case, bucket, i, count, variants | {
                'split': (window, dict(table='split_time'), flags)}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('step', choices=['build', 'disk', 'bench'])
    step = parser.parse_args().step
    if step == 'build':
        print(f'All rows match. All {build(server_query)} window answers match.')
    elif step == 'disk':
        header = 'design', 'tables', 'parts', 'reported_bytes', 'unique_file_bytes', 'shared_file_bytes'
        for row in chain([header], disk(server_query)):
            print(*row, sep='\t')
    else:
        measure(cases(server_query))
