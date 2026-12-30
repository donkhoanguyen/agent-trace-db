"""Time the same questions on every design. Run python3 -B study/engine/bench.py --help."""
import argparse
import csv
import sys

from cases import DESIGNS, PARAMS, ROOT, variants
from engines import ClickHouse, Tracestore

sys.path.insert(0, str(ROOT / 'study/split'))
from intervals import PICK  # noqa: E402
from queries import cohort  # noqa: E402
from run import query  # noqa: E402

FIELDS = ['question', 'design', 'item', 'bucket', 'rows', 'repeat', 'output', 'ms', 'answer_bytes']


def items(name, size, rounds):
    """Yield (group, expected rows, parameters) for each example of one question."""
    if name in ('full', 'trace'):
        for trace, rows, bucket in cohort(query, 'spans_time', 'trace_id', size):
            yield bucket, int(rows), dict(trace=trace)
    elif name == 'window':
        starts = [1769612400] + [int(line.split()[0]) for line in query(PICK).splitlines()]
        for i, start in enumerate(starts):
            times = [query("SELECT toDateTime({t:UInt32}, 'UTC')", t=t).strip() for t in (start, start + 300)]
            yield 'interval' if i else 'original', None, dict(zip(['start', 'end'], times))
    else:
        for _ in range(rounds):
            yield 'all', None, PARAMS[name]


def measure(engines, name, plans, examples, repeats, write):
    for i, (bucket, rows, params) in enumerate(examples):
        labels = list(plans)
        answers = {}
        # Repeat 0 warms the files. Rotate so no design always runs first.
        for repeat in range(repeats + 1):
            offset = (i + repeat) % len(labels)
            for label in labels[offset:] + labels[:offset]:
                engine, sql, settings = plans[label]
                for text in (True, False):
                    ms, digest, size = engines[engine].run(sql, params, text, **settings)
                    if text:
                        answers[label] = digest
                        if size == 0 or len(set(answers.values())) != 1:
                            raise ValueError(f'{name} {i}: {label} gives a different answer')
                        length = size
                    if repeat:
                        write([name, label, i, bucket, rows, repeat, 'text' if text else 'none',
                               f'{ms:.3f}', length])
        print(name, i + 1, 'answers match', file=sys.stderr, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('names', nargs='*', default=['full', 'trace', 'window', 'stats', 'sessions', 'token'])
    parser.add_argument('--store', default='store', help='store folder below .local/input')
    parser.add_argument('--control', default='store_whole', help='store built with --whole-inputs')
    parser.add_argument('--traces', type=int, default=3, help='traces per size group')
    parser.add_argument('--rounds', type=int, default=5, help='rounds of each summary question')
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--designs', nargs='+', choices=DESIGNS, default=list(DESIGNS))
    args = parser.parse_args()
    files = ROOT / '.local/input'
    engines = {
        'clickhouse': ClickHouse(),
        'datafusion': Tracestore(files / args.store, files / 'iceberg/iceberg_trace/metadata/v2.metadata.json',
                                 files / args.control if 'datafusion_whole' in args.designs else None),
    }
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    for name in args.names:
        examples = list(items(name, args.traces, args.rounds))
        measure(engines, name, variants(name, args.store, args.designs), examples, args.repeats, out.writerow)
        sys.stdout.flush()
    print('Largest tracestore memory:', engines['datafusion'].peak_memory(), 'bytes', file=sys.stderr)
    for engine in engines.values():
        engine.close()


if __name__ == '__main__':
    main()
