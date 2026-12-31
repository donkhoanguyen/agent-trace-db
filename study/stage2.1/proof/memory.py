"""Time each question and read the peak memory of a new process for each one.

`more` holds five copies of the Exgentic steps. Copies repeat the text, so compare times
and memory, but not compression.
"""
import argparse
import csv
import sys
import uuid
from datetime import datetime, timedelta

import lab
import questions
from engines import ClickHouse

FIELDS = ['size', 'question', 'design', 'item', 'bucket', 'rows', 'repeat', 'ms', 'answer_bytes']
PEAKS = ['size', 'question', 'design', 'start_memory_bytes', 'peak_memory_bytes', 'largest_query_bytes']
COPY = 2


def shifted(params):
    """Ask for the same run or period in the middle copy."""
    out = dict(params)
    if 'trace' in out:
        out['trace'] = f'{COPY}{out["trace"]}'
    for key in ('start', 'end'):
        if key in out:
            out[key] = str(datetime.fromisoformat(out[key]) + timedelta(days=120 * COPY))
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sizes', nargs='+', choices=['one', 'more'], default=['one', 'more'])
    parser.add_argument('--questions', nargs='+', default=questions.ALL)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--peaks', required=True, help='write the memory table to this file')
    args = parser.parse_args()
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    with open(args.peaks, 'w') as f:
        peaks = csv.writer(f, delimiter='\t', lineterminator='\n')
        peaks.writerow(PEAKS)
        for size in args.sizes:
            tables = {'one': ('spans_trace', 'split_time'), 'more': ('more_trace', 'more_time')}[size]
            store = lab.INPUT / {'one': 'store', 'more': 'stage21_proof_more'}[size]
            for name in args.questions:
                examples = questions.examples(name)
                answers = {}
                for design in ('clickhouse', 'store'):
                    ours = design == 'store'
                    with (lab.tracestore(store) if ours else lab.clickhouse()) as program:
                        engine = lab.Store() if ours else ClickHouse(lab.PRIVATE)
                        sql = questions.ours(name) if ours else questions.native(name, *tables)
                        before = program.memory('VmRSS')
                        tag = uuid.uuid4().hex
                        settings = {} if ours else dict(log_comment=tag)
                        for i, (bucket, rows, params) in enumerate(examples):
                            params = shifted(params) if size == 'more' else params
                            for repeat in range(args.repeats + 1):
                                found = engine.run(sql, params, **settings)
                                if answers.setdefault(i, found[1:]) != found[1:]:
                                    raise ValueError(f'{design} gives another answer to {name} {i}')
                                if rows not in (None, found.rows):
                                    raise ValueError(f'{name} {i}: {found.rows} rows, expected {rows}')
                                if repeat:
                                    out.writerow([size, name, design, i, bucket, found.rows, repeat,
                                                  f'{found.ms:.3f}', found.size])
                        largest = 'n/a'
                        peak = program.memory()
                        if not ours:
                            engine.query('SYSTEM FLUSH LOGS')
                            largest = engine.query(f"""SELECT max(memory_usage) FROM system.query_log
                                WHERE type='QueryFinish' AND log_comment='{tag}'""").strip()
                            if not int(largest):
                                raise ValueError('No query memory in the log')
                        engine.close()
                        peaks.writerow([size, name, design, before, peak, largest])
                sys.stdout.flush()
                f.flush()
                print(size, name, 'done', file=sys.stderr, flush=True)


if __name__ == '__main__':
    main()
