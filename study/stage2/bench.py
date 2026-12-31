"""Time the same questions on every design. Stop if two designs give different answers."""
import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

import check
import summary
from cases import DESIGNS, PARAMS, ROOT, SEARCHES, variants
from engines import ClickHouse, Tracestore

sys.path.insert(0, str(ROOT / 'study/split'))
from intervals import PICK  # noqa: E402
from queries import cohort  # noqa: E402

QUESTIONS = ['full', 'trace', 'window', 'stats', 'sessions', 'token', 'rare']
FIELDS = ['question', 'design', 'item', 'bucket', 'rows', 'repeat', 'output', 'ms', 'answer_bytes']


def items(name, query, size, rounds):
    """Yield (group, expected rows, parameters) for each example of one question."""
    if name in ('full', 'trace'):
        for trace, rows, bucket in cohort(query, 'spans_trace', 'trace_id', size):
            yield bucket, int(rows), dict(trace=trace)
    elif name == 'window':
        starts = [1769612400] + [int(line.split()[0]) for line in query(PICK).splitlines()]
        if len(set(starts)) != 16:
            raise ValueError('Expected 16 different periods')
        for i, start in enumerate(starts):
            times = [query("SELECT toDateTime({t:UInt32}, 'UTC')", t=t).strip() for t in (start, start + 300)]
            yield 'interval' if i else 'original', None, dict(zip(['start', 'end'], times))
    else:
        # A word search can read all the text and take seconds. One round is enough.
        for _ in range(1 if name in SEARCHES else rounds):
            yield 'all', None, PARAMS[name]


def measure(engines, name, plans, examples, repeats, write):
    labels = list(plans)
    for i, (bucket, expected, params) in enumerate(examples):
        first = None
        # Repeat 0 warms the files. Rotate so no design always runs first.
        for repeat in range(repeats + 1):
            offset = (i + repeat) % len(labels)
            for label in labels[offset:] + labels[:offset]:
                engine, sql, settings = plans[label]
                answer = engines[engine].run(sql, params, True, **settings)
                first = first or answer
                if answer.digest != first.digest:
                    raise ValueError(f'{name} {i}: {label} gives a different answer')
                if answer.rows != expected and not (expected is None and answer.rows):
                    raise ValueError(f'{name} {i}: {label} gives {answer.rows} rows, expected {expected or "some"}')
                # Run it again without sending the answer, to see what printing it costs.
                silent = engines[engine].run(sql, params, False, **settings)
                if repeat:
                    for output, ms in [('text', answer.ms), ('none', silent.ms)]:
                        write([name, label, i, bucket, answer.rows, repeat, output, f'{ms:.3f}', answer.size])
        print(name, i + 1, 'answers match', file=sys.stderr, flush=True)


def machine():
    def field(path, name):
        lines = Path(path).read_text().splitlines()
        return next((line.split(':', 1)[1].strip() for line in lines if line.startswith(name)), None)
    return dict(system=platform.system(), kernel=platform.release(), processor=platform.machine(),
                cores=len(os.sched_getaffinity(0)), memory=field('/proc/meminfo', 'MemTotal'))


def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT, text=True).strip()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True, help='new folder for the results')
    parser.add_argument('--data', type=Path, default=ROOT / '.local', help='folder that holds input/')
    parser.add_argument('--tracestore', type=Path, default=ROOT / 'target/release/tracestore')
    parser.add_argument('--port', type=int, default=19091, help='HTTP port of ClickHouse')
    parser.add_argument('--store', default='store', help='store folder below input/')
    parser.add_argument('--control', default='store_whole', help='store built with --whole-inputs')
    parser.add_argument('--connection', choices=['pipe', 'tcp'], default='pipe',
                        help='how tracestore sends its answers. ClickHouse always uses TCP')
    parser.add_argument('--questions', nargs='+', choices=QUESTIONS, default=QUESTIONS)
    parser.add_argument('--designs', nargs='+', choices=DESIGNS, default=list(DESIGNS))
    parser.add_argument('--traces', type=int, default=3, help='traces per size group')
    parser.add_argument('--rounds', type=int, default=5, help='rounds of each summary question')
    parser.add_argument('--repeats', type=int, default=3, help='timed repeats after the warmup')
    args = parser.parse_args(argv)
    if min(args.traces, args.rounds, args.repeats) < 1:
        parser.error('--traces, --rounds and --repeats must be positive')
    if args.out.exists():
        parser.error(f'{args.out} exists. Choose a new folder')

    inputs = args.data.resolve() / 'input'
    metadata = inputs / 'iceberg/iceberg_trace/metadata/v2.metadata.json'
    rust = any(DESIGNS[name][0] == 'datafusion' for name in args.designs)
    stores = {}
    if rust or 'clickhouse_store' in args.designs:
        stores[args.store] = inputs / args.store
    if 'datafusion_whole' in args.designs:
        stores[args.control] = inputs / args.control

    clickhouse = ClickHouse(args.port)
    pin = check.snapshot(clickhouse, metadata, {inputs / name: name != args.control for name in stores})
    folders = [metadata.parents[1], *stores.values()]
    before = check.checksums(folders), check.parts(clickhouse)
    environment = dict(
        started=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()), machine=machine(),
        commit=git('rev-parse', 'HEAD'), uncommitted_changes=bool(git('status', '--porcelain', '-uno')),
        load_before=os.getloadavg(), snapshot=pin, clickhouse=clickhouse.query('SELECT version()').strip(),
        clickhouse_threads=clickhouse.query("SELECT getSetting('max_threads')").strip(),
        connection=args.connection, traces=args.traces, rounds=args.rounds, repeats=args.repeats, files=before[0])
    engines = {'clickhouse': clickhouse}
    if rust:
        environment['tracestore_sha256'] = check.checksum(args.tracestore)
        engines['datafusion'] = Tracestore(args.tracestore, stores[args.store], metadata,
                                           stores.get(args.control), args.connection)
    args.out.mkdir(parents=True)
    path = args.out / 'measurements.tsv'
    with path.open('w') as f:
        out = csv.writer(f, delimiter='\t', lineterminator='\n')
        out.writerow(FIELDS)
        for name in args.questions:
            plans = variants(name, args.store, pin, args.designs)
            if plans:
                examples = items(name, clickhouse.query, args.traces, args.rounds)
                measure(engines, name, plans, examples, args.repeats, out.writerow)
            f.flush()
    if rust:
        environment['tracestore_peak_memory_bytes'] = engines['datafusion'].peak_memory()
        engines['datafusion'].close()
    if (check.checksums(folders), check.parts(clickhouse)) != before:
        raise ValueError('The data changed during the test')
    environment['load_after'] = os.getloadavg()
    with path.open() as f, (args.out / 'summary.tsv').open('w') as out:
        summary.write(summary.summarize(csv.DictReader(f, delimiter='\t')), summary.FIELDS, out)
    with (args.out / 'sizes.tsv').open('w') as out:
        summary.write(check.sizes(clickhouse, stores), check.SIZES, out)
    # Written last, so a folder without it is an unfinished test.
    (args.out / 'environment.json').write_text(json.dumps(environment, indent=2) + '\n')
    clickhouse.close()


if __name__ == '__main__':
    main()
