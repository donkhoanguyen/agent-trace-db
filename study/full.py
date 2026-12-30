"""Repeat the original lookup tests or check every saved row, one group per run."""
import argparse
from itertools import chain

from queries import EXG, analytics, lookups
from run import measure, query
from swe import cases

LOGS = {'session': 'full_session', 'model': 'full_model'}
SWE = {'run': 'full_swe_run', 'model': 'full_swe_model'}


def check_all():
    # Reading each table once keeps this feasible on one machine. Include every
    # stored column in each row hash, then compare per-run totals in ID order.
    # The two layouts can return rows within a run in different orders.
    sql = """SELECT {key:Identifier}, count(), sum(cityHash64(tuple(*))),
                    groupBitXor(sipHash64(tuple(*)))
             FROM tracedb.{table:Identifier} GROUP BY {key:Identifier}
             ORDER BY {key:Identifier}"""
    for name, key, tables in [('exgentic', 'trace_id', EXG),
                              ('agentlogs', 'session_id', LOGS),
                              ('swe', 'run_id', SWE)]:
        count = int(query('SELECT uniqExact({key:Identifier}) FROM tracedb.{table:Identifier}',
                          key=key, table=next(iter(tables.values()))))
        yield name, 'all', 0, count, {
            label: (sql, dict(table=table, key=key), [])
            for label, table in tables.items()
        }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('test', choices=['study', 'swe', 'all'])
    mode = parser.parse_args().test
    if mode == 'study':
        measure(chain(lookups(query, 3, LOGS), analytics(5, LOGS)))
    elif mode == 'swe':
        measure(cases(SWE))
    else:
        measure(check_all())
