"""Time the questions on S3 with a fixed wait per request, and count requests and bytes.

This is a local imitation. The S3 server, the counter and both programs share one machine.
"""
import argparse
import csv
import sys

import lab
import questions
from engines import ClickHouse

FIELDS = ['delay_ms', 'question', 'design', 'item', 'bucket', 'rows', 'repeat', 'ms', 'answer_bytes',
          'gets', 'heads', 'lists', 'bytes']


def start_store():
    # Exclude requests from ClickHouse startup from the store opening count.
    lab.counts()
    return lab.tracestore('s3://lab/store')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--delays', type=int, nargs='+', default=[0, 20, 50])
    parser.add_argument('--questions', nargs='+', default=questions.ALL)
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    with lab.gateway(), lab.delay():
        for wait in args.delays:
            lab.control(f'delay/{wait}')
            # Restart both processes. The local ClickHouse disk cache persists.
            with lab.clickhouse('db_s3'), start_store():
                opened = lab.counts()
                out.writerow([wait, 'open', 'store_s3', 0, 'all', '', 0, '', '', *numbers(opened)])
                native, store, shared = ClickHouse(lab.PRIVATE), lab.Store(), ClickHouse(lab.SHARED)
                for name in args.questions:
                    designs = {
                        'store_s3': (store, questions.ours(name)),
                        'clickhouse_s3_tables': (native, questions.native(name, 's3_trace', 's3_time')),
                        # The second read of the same block comes from a copy on the local disk.
                        'clickhouse_s3_tables_cached': (native, questions.native(name, 'cached_trace', 'cached_time')),
                        'clickhouse_s3_our_files': (native, questions.on_s3(name, 'store')),
                    }
                    examples = questions.examples(name)
                    for i, (bucket, rows, params) in enumerate(examples):
                        expected = shared.run(questions.native(name), params)
                        for repeat in range(args.repeats + 1):
                            for design, (engine, sql) in designs.items():
                                if sql is None:
                                    continue
                                lab.counts()
                                found = engine.run(sql, params)
                                used = lab.counts()
                                if found[1:] != expected[1:]:
                                    raise ValueError(f'{design} gives another answer to {name} {i}')
                                # Repeat 0 fills the caches for footers and indexes. Keep it, but apart.
                                out.writerow([wait, name, design, i, bucket, found.rows, repeat, f'{found.ms:.3f}',
                                              found.size, *numbers(used)])
                    sys.stdout.flush()
                    print(wait, name, 'done', file=sys.stderr, flush=True)
                native.close()
                store.close()
                shared.close()


def numbers(used):
    return [used[key] for key in ('gets', 'heads', 'lists', 'bytes')]


if __name__ == '__main__':
    main()
