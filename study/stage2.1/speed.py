"""Time word searches and large runs, before and after the Stage 2.1 speed work.

Every program answers the same question. The test stops if two answers differ.
"""
import argparse
import csv
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'study/stage2'))
import bench  # noqa: E402
import check  # noqa: E402
import summary  # noqa: E402
from cases import NO_INDEX, clickhouse, datafusion  # noqa: E402
from engines import ClickHouse, Tracestore  # noqa: E402

# Steps that contain each word, from ClickHouse: common, medium, rare and absent words.
WORDS = ['the', 'error', 'refund', 'kubernetes', 'walrus', 'zzqxabsent']
COUNTS = {
    'clickhouse': 'SELECT count() FROM spans_trace WHERE hasToken(payload, {text:String})',
    'datafusion': 'SELECT count(*) FROM spans WHERE '
                  + ' OR '.join(f'has_token({field}, $text)' for field in
                                ['input_messages', 'output_messages', 'tool_arguments', 'tool_result']),
}


def tracestore_plans(sql, names):
    return {name: (name, sql, {}) for name in names}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True, help='new folder for the results')
    parser.add_argument('--before', type=Path, required=True, help='tracestore built from Stage 2')
    parser.add_argument('--after', type=Path, required=True, help='tracestore built from this branch')
    parser.add_argument('--old-store', type=Path, required=True, help='store without a word index')
    parser.add_argument('--new-store', type=Path, required=True, help='the same store with a word index')
    parser.add_argument('--port', type=int, default=19091, help='HTTP port of ClickHouse')
    parser.add_argument('--parts', nargs='+', choices=['newest', 'count', 'full'],
                        default=['newest', 'count', 'full'])
    parser.add_argument('--words', nargs='+', default=WORDS)
    parser.add_argument('--traces', type=int, default=3, help='runs per size group')
    parser.add_argument('--repeats', type=int, default=3, help='timed repeats after the warmup')
    args = parser.parse_args()

    if min(args.traces, args.repeats) < 1:
        parser.error('--traces and --repeats must be positive')
    server = ClickHouse(args.port)
    engines = {
        'clickhouse': server,
        'before_pipe': Tracestore(args.before, args.old_store),
        'after_pipe': Tracestore(args.after, args.new_store),
        'after_pipe_no_index': Tracestore(args.after, args.old_store),
    }
    if 'full' in args.parts:
        engines['before_tcp'] = Tracestore(args.before, args.old_store, connection='tcp')
        engines['after_tcp'] = Tracestore(args.after, args.new_store, connection='tcp')
    searches = ['before_pipe', 'after_pipe', 'after_pipe_no_index']
    environment = dict(started=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()), machine=bench.machine(),
                       commit=bench.git('rev-parse', 'HEAD'),
                       uncommitted_changes=bool(bench.git('status', '--porcelain', '-uno')),
                       before_sha256=check.checksum(args.before), after_sha256=check.checksum(args.after),
                       clickhouse=server.query('SELECT version()').strip(), words={},
                       repeats=args.repeats, load_before=os.getloadavg())
    args.out.mkdir(parents=True)
    if 'newest' in args.parts:
        # Open the part and plan an unrelated query before timing the first word.
        with (args.out / 'first.tsv').open('w') as f:
            out = csv.writer(f, delimiter='\t', lineterminator='\n')
            out.writerow(['word', 'repeat', 'first_ms', 'next_ms'])
            for word in args.words:
                params = dict(text=word, limit=20)
                expected = server.run(clickhouse('token', 'spans_trace', ''), params)
                for repeat in range(args.repeats):
                    fresh = Tracestore(args.after, args.new_store)
                    try:
                        fresh.run('SELECT 1', {})
                        times = []
                        for _ in range(2):
                            result = fresh.run(datafusion('token', 'spans'), params)
                            if result.digest != expected.digest:
                                raise ValueError(f'Wrong first search for {word}')
                            times.append(f'{result.ms:.3f}')
                        out.writerow([word, repeat + 1, *times])
                    finally:
                        fresh.close()
    with (args.out / 'measurements.tsv').open('w') as f:
        out = csv.writer(f, delimiter='\t', lineterminator='\n')
        out.writerow(bench.FIELDS)
        for word in args.words:
            total = int(server.query(COUNTS['clickhouse'], text=word))
            environment['words'][word] = total
            for part, limit in [('newest', dict(limit=20)), ('count', {})]:
                if part not in args.parts:
                    continue
                newest = part == 'newest'
                ours = datafusion('token', 'spans') if newest else COUNTS['datafusion']
                sql = clickhouse('token', 'spans_trace', '') if newest else COUNTS['clickhouse']
                plans = {'clickhouse': ('clickhouse', sql, {}), 'clickhouse_no_index': ('clickhouse', sql, NO_INDEX)}
                plans |= tracestore_plans(ours, searches)
                expected = min(total, 20) if newest else 1
                bench.measure(engines, part, plans, [(word, expected, dict(text=word) | limit)],
                              args.repeats, out.writerow)
                f.flush()
        if 'full' in args.parts:
            plans = {'clickhouse': ('clickhouse', clickhouse('full', 'spans_trace', ''), {})}
            plans |= tracestore_plans(datafusion('full', 'spans'),
                                      ['before_pipe', 'after_pipe', 'before_tcp', 'after_tcp'])
            examples = bench.items('full', server.query, args.traces, 1)
            bench.measure(engines, 'full', plans, examples, args.repeats, out.writerow)
    for name, engine in engines.items():
        if name != 'clickhouse':
            environment[f'{name}_peak_memory_bytes'] = engine.peak_memory()
        engine.close()
    environment['load_after'] = os.getloadavg()
    with (args.out / 'measurements.tsv').open() as f, (args.out / 'summary.tsv').open('w') as out:
        rows = [row | {'item': 0} if row['question'] != 'full' else row for row in csv.DictReader(f, delimiter='\t')]
        found = [row for row in summary.summarize(rows) if row['question'] == 'full' or row['bucket'] != 'all']
        summary.write(found, summary.FIELDS, out)
    (args.out / 'environment.json').write_text(json.dumps(environment, indent=2) + '\n')


if __name__ == '__main__':
    main()
