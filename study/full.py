"""Repeat the original lookup tests or check every saved row, one group per run."""
import argparse
import time
from itertools import chain

from queries import EXG, analytics, lookups
from run import digest, measure, query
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
    print('dataset\tlayout\truns\trows\tsha256_of_ordered_run_checks')
    tag = f'check-{time.time_ns()}'
    for name, key, tables in [('exgentic', 'trace_id', EXG),
                              ('agentlogs', 'session_id', LOGS),
                              ('swe', 'run_id', SWE)]:
        expected = None
        for label, table in tables.items():
            counts = query('SELECT uniqExact({key:Identifier}), count() FROM tracedb.{table:Identifier}',
                           key=key, table=table).strip()
            result = digest(sql, dict(table=table, key=key), ['--max_local_read_bandwidth=62914560', '--receive_timeout=3600'], f'{tag}/{name}/{label}').hex()
            if expected is not None and (counts, result) != expected:
                raise ValueError(f'Run mismatch in {table}')
            expected = counts, result
            print(name, label, counts, result, sep='\t', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('test', choices=['study', 'swe', 'all'])
    mode = parser.parse_args().test
    if mode == 'study':
        measure(chain(lookups(query, 3, LOGS), analytics(5, LOGS)))
    elif mode == 'swe':
        measure(cases(SWE))
    else:
        check_all()
