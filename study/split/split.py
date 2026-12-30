"""Test one full table in run order plus one small table in time order.

Run from the repo root: python3 -B study/split/split.py build
"""
import argparse
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from run import query as server_query

STEPS = 626278
ORIGINALS = {'time': 'spans_time', 'trace': 'spans_trace'}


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


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('step', choices=['build'])
    parser.parse_args()
    print(f'All rows match. All {build(server_query)} window answers match.')
