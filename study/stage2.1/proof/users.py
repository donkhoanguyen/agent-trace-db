"""Ask both programs a mix of questions from 1, 4, 16 and 64 clients at once, over HTTP."""
import argparse
import csv
import json
import random
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

import lab
import questions

# How often each question appears in 100 requests. Most people look at runs.
MIXES = {
    'lookups': dict(trace=45, full=25, window=20, stats=5, sessions=5),
    'with_search': dict(trace=44, full=24, window=18, stats=5, sessions=5, token=4),
}
FIELDS = ['mix', 'design', 'clients', 'round', 'requests', 'seconds', 'per_second', 'median_ms', 'p95_ms', 'max_ms',
          'refused', 'other_errors', 'wrong_answers', 'peak_memory_bytes', 'answer_bytes']


def plan(mix, count):
    """A fixed list of (question, parameters). Both programs get the same list."""
    chance = random.Random(7)
    picks = {}
    for name in mix:
        found = questions.examples(name)
        # The answers of the three largest runs are up to 271 MB. The burst test uses them.
        picks[name] = [params for bucket, _, params in found if name != 'full' or bucket != 'tail']
    names = [name for name, share in mix.items() for _ in range(share)]
    return [(name, chance.choice(picks[name])) for name in (chance.choice(names) for _ in range(count))]


def store_line(name, params):
    return f'http://127.0.0.1:{lab.STORE}/', lab.request(questions.ours(name), params).decode()


def clickhouse_line(name, params):
    return lab.native(questions.native(name), params)


def load(lines, clients):
    """Run the load generator. Return one result per request and the total seconds."""
    text = '\n'.join(json.dumps(line) for line in lines)
    done = subprocess.run([lab.EXAMPLES / 'load', str(clients)], input=text, capture_output=True, text=True, check=True)
    *found, total = map(json.loads, done.stdout.splitlines())
    return found, total['seconds']


def percentile(values, share):
    values = sorted(values)
    return values[min(len(values) - 1, int(share * len(values)))]


def report(found, seconds):
    times = [f['ms'] for f in found if 'error' not in f]
    kinds = Counter('wrong' if 'WRONG' in f['error'] else 'refused' if f['error'].startswith('503') else 'other'
                    for f in found if 'error' in f)
    for message in sorted({f['error'] for f in found if 'error' in f})[:3]:
        print(message[:300], file=sys.stderr)
    return [len(found), f'{seconds:.3f}', f'{len(times) / seconds:.2f}',
            *(f'{percentile(times, p):.2f}' if times else '' for p in (0.5, 0.95, 1)),
            kinds['refused'], kinds['other'], kinds['wrong']]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--store', type=Path, default=lab.INPUT / 'store')
    parser.add_argument('--lab', type=Path, default=lab.LAB, help='folder for the private server')
    parser.add_argument('--copy-tables', action='store_true', help='copy the two shared tables before timing')
    parser.add_argument('--clients', type=int, nargs='+', default=[1, 4, 16, 64])
    parser.add_argument('--mixes', nargs='+', choices=MIXES, default=list(MIXES))
    parser.add_argument('--requests', type=int, default=800)
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--queries', type=int, nargs='+', default=[4], help='limits on simultaneous queries to try')
    parser.add_argument('--by-question', help='also write the times per question to this file')
    args = parser.parse_args()
    lab.LAB = args.lab
    if args.copy_tables:
        with lab.clickhouse():
            lab.copy_tables(['spans_trace', 'split_time'])
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    each = defaultdict(list)
    # clickhouse_1_thread gives up speed inside a query for more queries at once.
    designs = {'clickhouse': (clickhouse_line, {}), 'clickhouse_1_thread': (clickhouse_line, {'max_threads': 1})}
    designs |= {f'store_{n}_queries': (store_line, n) for n in args.queries}
    for mix in args.mixes:
        # Search takes longer, so ask less often.
        requests = plan(MIXES[mix], args.requests if mix == 'lookups' else args.requests // 2)
        digests = {}
        for round_ in range(args.rounds):
            order = list(designs)
            for design in order[round_ % len(order):] + order[:round_ % len(order)]:
                line, extra = designs[design]
                start = lab.clickhouse if line is clickhouse_line else (
                    lambda: lab.tracestore(args.store, '--queries', str(extra)))
                with start() as program:
                    lines = []
                    for name, params in requests:
                        url, body = line(name, params)
                        if isinstance(extra, dict):
                            url += ''.join(f'&{k}={v}' for k, v in extra.items())
                        lines.append(dict(name=name, url=url, body=body))
                    # Warm up with one client. This also checks that both programs agree.
                    seen = {json.dumps(r): i for i, r in enumerate(requests)}
                    found, _ = load([lines[i] for i in seen.values()], 1)
                    for key, answer in zip(seen, found):
                        if digests.setdefault(key, answer['digest']) != answer['digest']:
                            raise ValueError(f'{design} gives another answer to {key}')
                    lines = [line | {'digest': digests[json.dumps(r)]} for line, r in zip(lines, requests)]
                    for clients in args.clients:
                        program.reset_peak()
                        found, seconds = load(lines, clients)
                        for f in found:
                            if 'error' not in f:
                                each[mix, design, clients, f['name']].append(f['ms'])
                        out.writerow([mix, design, clients, round_, *report(found, seconds), program.memory(),
                                      sum(f.get('bytes', 0) for f in found)])
                        sys.stdout.flush()
                        if not program.alive():
                            raise RuntimeError(f'{design} stopped')
    if args.by_question:
        with open(args.by_question, 'w') as f:
            table = csv.writer(f, delimiter='\t', lineterminator='\n')
            table.writerow(['mix', 'design', 'clients', 'question', 'requests', 'median_ms', 'p95_ms'])
            for key, times in sorted(each.items()):
                table.writerow([*key, len(times), f'{percentile(times, .5):.2f}', f'{percentile(times, .95):.2f}'])


if __name__ == '__main__':
    main()
