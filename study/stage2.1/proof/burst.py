"""Send 64 large answers at once and check that each server survives."""
import argparse
import csv
import sys

import lab
import questions
from users import clickhouse_line, load, report, store_line

FIELDS = ['design', 'clients', 'question', 'requests', 'seconds', 'per_second', 'median_ms', 'p95_ms', 'max_ms',
          'refused', 'other_errors', 'wrong_answers', 'peak_memory_bytes', 'survived']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clients', type=int, default=64)
    args = parser.parse_args()
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    largest = [params for bucket, _, params in questions.examples('full') if bucket == 'tail']
    # A sort that holds every tool result in memory. 64 at once need more memory than we have.
    sort = 'SELECT tool_result FROM {} ORDER BY tool_result DESC, span_id LIMIT 1000000'
    cases = {
        'three largest runs': [('full', p) for p in largest] * 22,
        'sort all tool results': None,
    }
    designs = {
        'clickhouse': (lab.clickhouse, clickhouse_line, 'spans_trace'),
        'store': (lambda: lab.tracestore(lab.INPUT / 'store'), store_line, 'spans'),
        'store_short_line': (lambda: lab.tracestore(lab.INPUT / 'store', '--waiting', '16'), store_line, 'spans'),
    }
    reference = []
    for params in largest:
        url, body = lab.native(questions.native('full'), params, lab.SHARED)
        reference.append(dict(name='full', url=url, body=body))
    expected, _ = load(reference, 1)
    for design, (start, line, table) in designs.items():
        for question, requests in cases.items():
            if requests:
                lines = [line(name, params) for name, params in requests[:args.clients]]
            elif line is store_line:
                lines = [(f'http://127.0.0.1:{lab.STORE}/', lab.request(sort.format(table), {}, False).decode())]
            else:
                url, body = lab.native(sort.format(table), {})
                lines = [(url.replace('TabSeparated', 'Null'), body)]
            lines = [dict(name=question, url=url, body=body) for url, body in lines]
            if requests:
                for i, item in enumerate(lines):
                    item['digest'] = expected[i % len(expected)]['digest']
            if len(lines) == 1:
                lines *= args.clients
            with start() as program:
                found, seconds = load(lines, args.clients)
                peak = program.memory()
                # The next small query must still work.
                again, _ = load([dict(name='check', url=line('window', PERIOD)[0], body=line('window', PERIOD)[1])], 1)
                alive = program.alive() and 'error' not in again[0]
            out.writerow([design, args.clients, question, *report(found, seconds), peak, alive])
            sys.stdout.flush()


PERIOD = dict(start='2026-01-28 14:58:00', end='2026-01-28 15:03:00')

if __name__ == '__main__':
    main()
