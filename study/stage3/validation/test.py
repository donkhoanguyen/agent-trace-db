"""Check the matching, the error ranges and the session table on made-up data. Needs a ClickHouse binary."""
import csv
import json
import os
import random
import tempfile
import unittest
from pathlib import Path

import stats
import validate

BIN = os.environ.get('CLICKHOUSE', validate.workflows.BIN)
RESULTS = validate.ROOT / 'results/stage3/validation'


def session(task, mark, score, run=1, band=1):
    return dict(task=task, mark=mark, score=score, run=run, band=band)


class Matching(unittest.TestCase):
    def test_one_factor_is_the_stage_1_5_formula(self):
        # Run 1: 1 of 2 against 1 of 4. Run 2: 3 of 3 against 1 of 2. Run 3 has no match.
        rows = [session(i, m, s, r) for i, (r, m, s) in enumerate(
            [(1, 1, 1), (1, 1, 0), (1, 0, 1), (1, 0, 0), (1, 0, 0), (1, 0, 0),
             (2, 1, 1), (2, 1, 1), (2, 1, 1), (2, 0, 1), (2, 0, 0), (3, 1, 0)])]
        found = stats.compare(rows, 'mark', 'score', [('run',)])
        w1, w2 = 2 * 4 / 6, 3 * 2 / 5
        self.assertAlmostEqual(found['points'], 100 * (0.25 * w1 + 0.5 * w2) / (w1 + w2))
        self.assertEqual((found['marked'], found['usable']), (6, 5))

    def test_hard_tasks_alone_do_not_make_a_difference(self):
        # Hard tasks always fail and carry the pattern more often. The pattern itself does nothing.
        rows = []
        for task in range(40):
            hard = task < 20
            for r in range(8):
                rows.append(session(task, int(r < (6 if hard else 2)), int(not hard), r))
        self.assertLess(stats.compare(rows, 'mark', 'score')['points'], -40)
        self.assertAlmostEqual(stats.compare(rows, 'mark', 'score', [('task',)])['points'], 0)

    def test_two_factors_recover_a_known_change(self):
        rng, rows = random.Random(3), []
        for task in range(30):
            for r in range(6):
                mark = int(rng.random() < 0.2 + 0.1 * r)
                rows.append(session(task, mark, 0.3 * mark + 0.01 * task + 0.05 * r, r))
        found = stats.compare(rows, 'mark', 'score', [('run',), ('task',)])
        self.assertAlmostEqual(found['points'], 30, places=5)

    def test_no_match_gives_no_number(self):
        rows = [session(t, t % 2, 1) for t in range(10)]
        self.assertIsNone(stats.compare(rows, 'mark', 'score', [('task',)])['points'])
        self.assertIsNone(stats.compare([session(1, 0, 1)] * 3, 'mark', 'score')['points'])

    def test_ranges_cover_the_truth_and_agree(self):
        covered, last = 0, None
        for seed in range(100):
            rng, rows = random.Random(seed), []
            for task in range(40):
                level, lean = rng.uniform(0.2, 0.7), rng.uniform(0.2, 0.8)
                for r in range(6):
                    mark = int(rng.random() < lean)
                    rows.append(session(task, mark, int(rng.random() < level + 0.1 * mark), r))
            last = stats.compare(rows, 'mark', 'score', [('run',), ('task',)])
            covered += last['low'] <= 10 <= last['high']
        self.assertGreaterEqual(covered, 88)
        low, high = stats.bootstrap(rows, 'mark', 'score', [('run',), ('task',)], 300)
        self.assertAlmostEqual((high - low) / (last['high'] - last['low']), 1, delta=0.25)

    def test_t_values(self):
        for groups, value in [(20, 2.093), (100, 1.984), (200, 1.972)]:
            self.assertAlmostEqual(stats.t95(groups), value, places=2)

    def test_pairs_needed(self):
        self.assertEqual(stats.pairs_needed(0.25, gain=0.1), 189)
        self.assertEqual(stats.pairs_needed(0.25, margin=0.05), 619)

    def test_early_window_ignores_later_calls_and_short_runs(self):
        rows = [dict(calls=c, same_at=at) for c, at in [(5, 2), (12, 2), (12, 10), (12, 11), (12, 0)]]
        self.assertEqual([r['early'] for r in validate.early(rows, 'same_at', 10)], [1, 1, 0, 0])


class Sessions(unittest.TestCase):
    """Run load.sql, the Stage 1.5 rules and features.sql on a small Parquet file."""

    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        work = Path(folder.name)
        read, edit, check, other = 'cat a', 'touch a', 'pytest', 'python3 a.py'
        cls.sessions = []
        cls.add('swebench', [read, read, edit, read], score=0)  # success without a fix
        cls.add('swebench', [read, edit, check, read, edit, read], score=1)
        cls.add('swebench', [read, edit, other, read], score=1)
        cls.add('swebench', [read, check, edit], score=1)
        cls.add('browsecompplus', [('search', 'q', 'A'), ('search', 'q', 'A'), ('submit', 'x', 'ok')], text='SECRET one')
        cls.add('browsecompplus', [('search', 'q', 'A'), ('search', 'q', 'B')], text='SECRET two')  # same ID, other text
        cls.add('appworld', [('search', 'q', 'A')])
        shape = '''session_id String, benchmark String, harness String, run_id String, success Nullable(Bool),
            score Nullable(Float64), spans Array(Tuple(trace_id String, span_id String, start_time String,
            end_time Nullable(String), status Tuple(code Int64, message Nullable(String)), attributes Tuple(%s)))''' % ', '.join(
            f'`{k}` Nullable(String)' for k in [
                'gen_ai.operation.name', 'exgentic.actor.role', 'gen_ai.response.model', 'gen_ai.request.model',
                'gen_ai.tool.name', 'gen_ai.tool.call.arguments', 'gen_ai.tool.call.result', 'gen_ai.input.messages',
                'exgentic.session.task_id', 'exgentic.session.task', 'exgentic.score.is_finished', 'exgentic.swebench.summary'])
        (work / 'rows.jsonl').write_text('\n'.join(map(json.dumps, cls.sessions)))
        validate.workflows.ch([BIN, 'local'], f"SELECT * FROM file('{work}/rows.jsonl', JSONEachRow, '{shape}') FORMAT Parquet",
                         work / 'a.parquet')
        local = validate.load(BIN, [work / 'a.parquet'], work)
        validate.extract(BIN, local, work)
        cls.text = (work / 'features.tsv').read_text()
        rows = validate.read(work / 'features.tsv')
        cls.swe = sorted((r for r in rows if r['benchmark'] == 'swebench'), key=lambda r: r['run'])
        cls.browse = sorted((r for r in rows if r['benchmark'] == 'browsecompplus'), key=lambda r: r['run'])

    @classmethod
    def add(cls, benchmark, calls, score=1, text=None):
        n = len(cls.sessions)
        name = f'SECRET-{n}'
        spans = [dict(trace_id=name, span_id='0', start_time='2026-01-01T00:00:00Z', end_time='2026-01-01T00:00:01Z',
                      status={'code': 1}, attributes={
                          'gen_ai.operation.name': 'chat', 'gen_ai.request.model': 'm', 'gen_ai.input.messages': 'SECRET',
                          'exgentic.session.task_id': '7', 'exgentic.session.task': text or 'SECRET', 'exgentic.score.is_finished': 'true'}
                      | ({'exgentic.swebench.summary': json.dumps({'resolved_instances': score})} if benchmark == 'swebench' else {}))]
        for i, call in enumerate(calls, 1):
            tool, args, result = call if isinstance(call, tuple) else ('bash', call, f'out {i}')
            spans.append(dict(trace_id=name, span_id=f'{i}', start_time=f'2026-01-01T00:01:{i:02}Z',
                              end_time=f'2026-01-01T00:01:{i:02}.5Z', status={'code': 1}, attributes={
                                  'gen_ai.operation.name': 'execute_tool', 'gen_ai.tool.name': tool,
                                  'gen_ai.tool.call.arguments': json.dumps({'command': args}), 'gen_ai.tool.call.result': result}))
        cls.sessions.append(dict(session_id=name, benchmark=benchmark, harness='h', run_id=f'SECRET-{n}', success=True,
                                 score=score, spans=spans))

    def test_solved_is_not_finished(self):
        self.assertEqual([r['success'] for r in self.swe], [1, 1, 1, 1])
        self.assertEqual([r['score'] for r in self.swe], [0, 1, 1, 1])
        self.assertEqual([r['resolved'] for r in self.swe], [0, 1, 1, 1])

    def test_read_change_read(self):
        columns = ['triple_at', 'pair_at', 'next_is_read', 'has_next', 'loose']
        self.assertEqual([[r[c] for c in columns] for r in self.swe],
                         [[4, 3, 1, 1, 1], [6, 2, 0, 1, 1], [0, 2, 0, 1, 1], [0, 0, 0, 0, 0]])

    def test_repeats_and_questions(self):
        self.assertEqual([[r[c] for c in ['same', 'same_at', 'fresh', 'end_at']] for r in self.browse],
                         [[1, 2, 0, 3], [0, 0, 1, 0]])
        self.assertEqual(len({r['task'] for r in self.browse}), 2)
        self.assertEqual(len({r['task'] for r in self.swe}), 1)

    def test_no_text_or_ids_leave_clickhouse(self):
        self.assertNotIn('SECRET', self.text)


class Published(unittest.TestCase):
    def rows(self, path):
        with open(path) as file:
            return list(csv.DictReader(file, delimiter='\t'))

    def test_python_estimate_matches_stage_1_5(self):
        old = {(r['benchmark'], r['item']): r for r in self.rows(validate.ROOT / 'results/workflows/outcomes.tsv')}
        new = {(r['benchmark'], r['pattern'], r['outcome']): r for r in self.rows(RESULTS / 'estimates.tsv')
               if r['matched_on'].startswith('stage 1.5') and r['sessions_used'] == 'all with calls'}
        for before, after in [(('browsecompplus', 'possible_redundant'), ('browsecompplus', 'same call, same result', 'score')),
                              (('swebench', 'shell:read > shell:change > shell:read'), ('swebench', 'read > change > read', 'success'))]:
            self.assertEqual(old[before]['matched_difference_points'], new[after]['points'])
            self.assertEqual(old[before]['compared_with'], new[after]['usable'])


if __name__ == '__main__':
    unittest.main()
