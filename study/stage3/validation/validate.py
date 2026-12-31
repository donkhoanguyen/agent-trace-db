"""Check two Stage 1.5 findings on the same tasks, models and agent programs. Write totals only."""
import argparse
import csv
import math
import shutil
import sys
from collections import Counter, defaultdict
from pathlib import Path

import stats

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
WORKFLOWS = ROOT / 'study/workflows'
sys.path.insert(0, str(WORKFLOWS))
import run as workflows  # noqa: E402  Stage 1.5 rules, used unchanged

TEXT = {'benchmark', 'harness', 'model'}
RUN_BAND, TASK = ('run', 'band'), ('task',)
# The main check is Stage 1.5's own groups, plus the task.
MAIN = [RUN_BAND, TASK]
GROUPS = {
    'none': [],
    'run': [('run',)],
    'stage 1.5: program, model, calls': [('harness', 'model', 'band')],
    'program, model, finer calls': [('harness', 'model', 'half_band')],
    'task': [TASK],
    'run + task': [('run',), TASK],
    'main: run and calls + task': MAIN,
    'run and finer calls + task': [('run', 'half_band'), TASK],
    'same task and model': [('task', 'model')],
    'same task and program': [('task', 'harness')],
}
# Uses only what was known when the agent chose its next step.
BEFORE_STEP = {'run + task + calls so far': [('run',), TASK, ('pair_band',)]}
# (benchmark, pattern, column). The first pattern in each benchmark is the Stage 1.5 one.
PATTERNS = [
    ('browsecompplus', 'same call, same result', 'same_any'),
    ('swebench', 'read > change > read', 'triple'),
]


def load(binary, inputs, work):
    """Build the Stage 1.5 table from the public files in a private local database."""
    local = [binary, 'local', '--max_threads=1', '--max_memory_usage=4000000000', '--path', str(work / 'source')]
    ddl = (ROOT / 'sql/spans.sql').read_text() + ' ORDER BY trace_id;'
    workflows.ch([*local, '--param_table=spans_trace'], 'CREATE DATABASE tracedb;' + ddl)
    workflows.ch(local, (HERE / 'tables.sql').read_text())
    for path in inputs:
        workflows.ch([*local, f'--param_shard={path}'], (HERE / 'load.sql').read_text())
    return local


def extract(binary, source, work):
    """Run the Stage 1.5 rules, then write one row per session."""
    for name in ['calls', 'sessions']:
        workflows.ch([*source, '--param_table=spans_trace'], (WORKFLOWS / f'{name}.sql').read_text(), work / f'{name}.native')
    workflows.ch(source, 'SELECT * FROM tracedb.extra FORMAT Native', work / 'extra.native')
    local = [binary, 'local', '--max_threads=1', '--max_memory_usage=4000000000',
             '--path', str(work / 'marks'), f'--param_dir={work}']
    workflows.ch(local, (WORKFLOWS / 'prepare.sql').read_text())
    workflows.ch(local, (HERE / 'features.sql').read_text(), work / 'features.tsv')


def read(path):
    with open(path) as file:
        rows = [{k: v if k in TEXT else int(v) for k, v in r.items()} for r in csv.DictReader(file, delimiter='\t')]
    for r in rows:
        calls = r['calls']
        r['band'] = int(math.log2(calls)) if calls else -1
        r['half_band'] = int(2 * math.log2(calls)) if calls else -1
        r['same_any'] = int(r['same'] > 0)
        r['same_search_any'] = int(r['same_search'] > 0)
        r['same_twice'] = int(r['same'] > 1)
        r['same_before_end'] = int(r['same'] > 0 and (not r['end_at'] or r['same_at'] < r['end_at']))
        r['fresh_any'] = int(r['fresh'] > 0)
        r['triple'] = int(r['triple_at'] > 0)
        r['same_first'], r['triple_first'] = r['same_at'], r['triple_at']
    return rows


def write(path, rows):
    with open(path, 'w', newline='') as file:
        out = csv.DictWriter(file, rows[0].keys(), delimiter='\t', lineterminator='\n')
        out.writeheader()
        for r in rows:
            out.writerow({k: '\\N' if v is None else f'{v:.1f}' if isinstance(v, float) else v for k, v in r.items()})


def outcomes(benchmark):
    # In SWE-bench, success means the run finished with a patch. score means the hidden tests passed.
    return ['success', 'score'] if benchmark == 'swebench' else ['score']


def early(rows, first, limit):
    """Look only at the first calls. Drop sessions that had already ended, whatever their pattern."""
    return [r | {'early': int(0 < r[first] <= limit)} for r in rows if r['calls'] > limit]


def coverage(everything):
    out = []
    for benchmark, _, mark in PATTERNS:
        rows = [r for r in everything if r['benchmark'] == benchmark]
        used = [r for r in rows if r['calls']]
        per_task = Counter(r['task'] for r in rows)
        with_mark = {r['task'] for r in used if r[mark]}
        without = {r['task'] for r in used if not r[mark]}
        for name, value in [
            ('sessions', len(rows)), ('sessions with tool calls', len(used)),
            ('runs (one agent program with one model)', len({r['run'] for r in rows})),
            ('sessions with one task ID', sum(r['ids'] == 1 for r in rows)),
            ('sessions with task text', sum(r['texts'] == 1 for r in rows)),
            ('tasks', len(per_task)), ('fewest sessions on a task', min(per_task.values())),
            ('most sessions on a task', max(per_task.values())),
            ('most attempts by one run at one task', max(Counter((r['run'], r['task']) for r in rows).values())),
            ('success is true', sum(r['success'] for r in rows)), ('score is 1', sum(r['score'] for r in rows)),
            ('success and score disagree', sum(r['success'] != r['score'] for r in rows)),
            ('sessions with a grader summary', sum(r['graded'] for r in rows)),
            ('score and grader disagree', sum(r['graded'] and r['score'] != r['resolved'] for r in rows)),
            ('score is 1 without a grader summary', sum(not r['graded'] and r['score'] for r in rows)),
            ('sessions marked finished', sum(r['finished'] for r in rows)),
            ('sessions with the pattern', sum(r[mark] for r in used)),
            ('runs with the pattern', len({r['run'] for r in used if r[mark]})),
            ('tasks with the pattern', len(with_mark)), ('tasks seen with and without it', len(with_mark & without)),
        ]:
            out.append(dict(benchmark=benchmark, measure=name, value=value))
    return out


def estimates(everything):
    out = []

    def add(benchmark, pattern, who, rows, mark, groups, outcome, cluster='task'):
        out.append(dict(benchmark=benchmark, pattern=pattern, sessions_used=who, matched_on=groups, outcome=outcome,
                        errors_by=cluster) | stats.compare(rows, mark, outcome, (GROUPS | BEFORE_STEP)[groups], cluster))

    main = 'main: run and calls + task'
    for benchmark, pattern, mark in PATTERNS:
        rows = [r for r in everything if r['benchmark'] == benchmark and r['calls']]
        done = [r for r in rows if r['finished']]
        for outcome in outcomes(benchmark):
            for groups in GROUPS:
                add(benchmark, pattern, 'all with calls', rows, mark, groups, outcome)
            add(benchmark, pattern, 'all with calls', rows, mark, main, outcome, 'run')
            add(benchmark, pattern, 'finished runs only', done, mark, main, outcome)
            if benchmark == 'browsecompplus':
                variants = [('same search, same result', 'same_search_any'), ('two or more such calls', 'same_twice'),
                            ('same call, before the answer', 'same_before_end'),
                            ('contrast: same call, new result', 'fresh_any')]
                limits, first = [5, 10, 20], 'same_first'
            else:
                variants = [('read, later change, later read', 'loose')]
                limits, first = [10, 20, 30], 'triple_first'
                pair = [r for r in rows if r['pair_at']]
                step = [r | {'pair_band': int(math.log2(r['pair_at']))} for r in pair if r['has_next']]
                for groups in ['run + task', main]:
                    add(benchmark, pattern, 'did read > change', pair, mark, groups, outcome)
                add(benchmark, 'next step after first read > change is a read', 'did read > change', step,
                    'next_is_read', 'run + task + calls so far', outcome)
            for name, column in variants:
                for groups in ['stage 1.5: program, model, calls', 'run + task', main]:
                    add(benchmark, name, 'all with calls', rows, column, groups, outcome)
            for limit in limits:
                add(benchmark, f'{pattern}, within first {limit} calls', f'more than {limit} calls',
                    early(rows, first, limit), 'early', 'run + task', outcome)
    return out


def by_group(everything):
    """Does the main estimate hold in each program and model, and without each one?"""
    out = []
    for benchmark, pattern, mark in PATTERNS:
        rows = [r for r in everything if r['benchmark'] == benchmark and r['calls']]
        for outcome in outcomes(benchmark):
            for kind in ['model', 'harness']:
                for name in sorted({r[kind] for r in rows}):
                    inside = [r for r in rows if r[kind] == name]
                    if len(inside) < 20:
                        continue
                    found = stats.compare(inside, mark, outcome, MAIN)
                    if found['usable'] < 10:
                        found |= dict(points=None, low=None, high=None)
                    rest = stats.compare([r for r in rows if r[kind] != name], mark, outcome, MAIN)
                    out.append(dict(benchmark=benchmark, pattern=pattern, outcome=outcome, group=kind, name=name) | found
                               | {f'without_it_{k}': rest[k] for k in ['points', 'low', 'high']})
    return out


def prevalence(everything):
    out = []
    for benchmark, pattern, mark in PATTERNS:
        cells = defaultdict(list)
        for r in everything:
            if r['benchmark'] == benchmark and r['calls']:
                cells[r['harness'], r['run']].append(r)
        for (harness, _), rows in sorted(cells.items()):
            model = Counter(r['model'] for r in rows).most_common(1)[0][0]
            have = [r for r in rows if r[mark]]
            rest = [r for r in rows if not r[mark]]
            out.append(dict(benchmark=benchmark, pattern=pattern, harness=harness, model=model, sessions=len(rows),
                            with_pattern=len(have), with_score_1=sum(r['score'] for r in have),
                            without_pattern=len(rest), without_score_1=sum(r['score'] for r in rest)))
    return out


def difficulty(everything):
    """Do sessions with the pattern sit on harder tasks? Rate each task by the other runs."""
    out = []
    for benchmark, pattern, mark in PATTERNS:
        rows = [r for r in everything if r['benchmark'] == benchmark]
        total, solved = Counter(), Counter()
        for r in rows:
            total[r['task']] += 1
            solved[r['task']] += r['score']
        rows = [r | {'others': (solved[r['task']] - r['score']) / (total[r['task']] - 1)} for r in rows if r['calls']]
        mean = lambda side: 100 * sum(r['others'] for r in rows if r[mark] == side) / sum(r[mark] == side for r in rows)
        found = stats.compare(rows, mark, 'others', [RUN_BAND])
        out.append(dict(benchmark=benchmark, pattern=pattern, others_solved_with=mean(1), others_solved_without=mean(0),
                        points_same_run_and_calls=found['points'], low=found['low'], high=found['high']))
    return out


def ranges(everything, rounds):
    out = []
    for benchmark, pattern, mark in PATTERNS:
        rows = [r for r in everything if r['benchmark'] == benchmark and r['calls']]
        for outcome in outcomes(benchmark):
            for groups in ['stage 1.5: program, model, calls', 'main: run and calls + task']:
                low, high = stats.bootstrap(rows, mark, outcome, GROUPS[groups], rounds)
                out.append(dict(benchmark=benchmark, pattern=pattern, outcome=outcome, matched_on=groups,
                                rounds=rounds, low=low, high=high))
    return out


def plan(everything):
    """Pairs for a test. Guess how often two attempts at a task disagree from different programs with one model."""
    out = []
    for benchmark, pattern, mark in PATTERNS:
        cells, runs = defaultdict(list), defaultdict(list)
        for r in everything:
            if r['benchmark'] == benchmark and r['calls']:
                cells[r['task'], r['model']].append(r['score'])
                # The SWE-bench test starts after an edit that follows a read.
                runs[r['run']].append(r[mark] if benchmark == 'browsecompplus' else int(r['pair_at'] > 0))
        pairs = sum(len(s) * (len(s) - 1) / 2 for s in cells.values())
        differ = sum(sum(s) * (len(s) - sum(s)) for s in cells.values()) / pairs
        reach = max(sum(v) / len(v) for v in runs.values())
        for design, share in [('start both arms at the trigger', 1), ('run every task from the start', reach)]:
            for goal, size in [('gain', 5), ('gain', 10), ('margin', 5)]:
                # Runs that never reach the trigger water down a gain. The margin applies to all runs.
                points = size * share if goal == 'gain' else size
                out.append(dict(benchmark=benchmark, pattern=pattern, design=design, percent_that_reach_trigger=100 * share,
                                percent_of_pairs_that_differ=100 * differ, goal=goal, points_after_trigger=size,
                                pairs_needed=stats.pairs_needed(differ, **{goal: points / 100})))
    return out


def reproduce(binary, source, work):
    """Rerun all of Stage 1.5 and compare every report with the committed one."""
    folder = work / 'workflows'
    folder.mkdir()
    workflows.analyze(binary, source, folder, 'spans_trace', 20)
    return [dict(report=f'{name}.tsv', result='identical' if (folder / f'{name}.tsv').read_bytes()
                 == (ROOT / f'results/workflows/{name}.tsv').read_bytes() else 'DIFFERENT') for name in workflows.REPORTS]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clickhouse', default=workflows.BIN, help='path to the ClickHouse binary')
    parser.add_argument('--input', type=Path, default=ROOT / '.local/input', help='folder with 0000.parquet to 0008.parquet')
    parser.add_argument('--out', type=Path, default=ROOT / 'results/stage3/validation')
    parser.add_argument('--rounds', type=int, default=1000, help='bootstrap rounds')
    parser.add_argument('--keep', action='store_true', help='keep the working copy, and use it if it is there')
    args = parser.parse_args()
    work = ROOT / '.local/validation'
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    ready = work / 'features.tsv'
    try:
        if not (args.keep and ready.exists() and (work / 'reproduce.tsv').exists()):
            shutil.rmtree(work, ignore_errors=True)
            work.mkdir(parents=True)
            local = load(args.clickhouse, [args.input.resolve() / f'{i:04}.parquet' for i in range(9)], work)
            extract(args.clickhouse, local, work)
            write(work / 'reproduce.tsv', reproduce(args.clickhouse, local, work))
        shutil.copy(work / 'reproduce.tsv', out / 'reproduce.tsv')
        rows = read(ready)
        for name, table in [('coverage', coverage(rows)), ('prevalence', prevalence(rows)), ('estimates', estimates(rows)),
                            ('by-group', by_group(rows)), ('difficulty', difficulty(rows)), ('plan', plan(rows)),
                            ('ranges', ranges(rows, args.rounds))]:
            write(out / f'{name}.tsv', table)
    finally:
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)
    print(f'Reports are in {out}')
