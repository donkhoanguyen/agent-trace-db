"""Test the split tables on made-up steps. This does not contact the server.

Run from the repo root: python3 -B study/split/test_split.py
Set CLICKHOUSE if the program is not at .local/bin/clickhouse.
"""
import os
import subprocess
import tempfile
import unittest

import split

ROOT = split.HERE.parents[1]
BIN = os.environ.get('CLICKHOUSE', ROOT / '.local/bin/clickhouse')
FIELDS = '''session_id, trace_id, span_id, name, operation, model, start_time, status_code,
            input_tokens, output_tokens, input_messages, tool_result'''
# 60 runs overlap in time. Steps share start times. Some fields are empty.
# The "edge" run has steps at the start, just before the end and at the end of
# the timed window. The window must include the first two only.
STEPS = f"""
INSERT INTO tracedb.spans_time ({FIELDS})
SELECT concat('s', toString(run)), concat('t', leftPad(toString(run), 3, '0')), toString(step), 'step',
       if(step % 3 = 0, 'execute_tool', 'chat'), if(step % 3 = 0, NULL, concat('m', toString(run % 4))),
       toDateTime64('2026-01-28 14:58:00', 6, 'UTC') + intDiv(step, 2) * 40 + run % 5, step % 5 = 0 ? 2 : 1,
       if(step % 3 = 0, NULL, 100 * run + step), if(step % 3 = 0, NULL, step),
       if(step % 3 = 0, NULL, repeat(concat('Fix the test. ', toString(run), '\\t'), step + 1)),
       if(step % 3 = 0, 'line one\\nline two', NULL)
FROM (SELECT number AS run FROM numbers(60)) ARRAY JOIN range(3 + run % 20) AS step;
INSERT INTO tracedb.spans_time ({FIELDS}) VALUES
    ('e', 'edge', '1', 'step', 'edge', NULL, '2026-01-28 15:00:00.000000', 2, 5, 1, 'a', NULL),
    ('e', 'edge', '2', 'step', 'edge', NULL, '2026-01-28 15:04:59.999999', 1, NULL, 1, 'b', NULL),
    ('e', 'edge', '3', 'step', 'edge', NULL, '2026-01-28 15:05:00.000000', 2, 100, 1, 'c', NULL);
"""


def du(paths):
    lines = subprocess.check_output(['du', '-sbc', *paths], text=True).splitlines()
    return int(lines[-1].split()[0])


class SplitTest(unittest.TestCase):
    def query(self, sql, **params):
        return subprocess.check_output(
            [BIN, 'local', '--max_threads=1', '--path', self.path, '-q', sql,
             *(f'--param_{k}={v}' for k, v in params.items())], text=True)

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = folder.name
        self.query('CREATE DATABASE tracedb')
        # Store each column in its own file, as ClickHouse does for the full tables.
        # Tables can then share the files of columns that did not change.
        wide = ' SETTINGS min_bytes_for_wide_part=0'
        for table, order in [('spans_time', 'by_time'), ('spans_trace', 'by_trace')]:
            self.query((ROOT / 'sql/spans.sql').read_text()
                       + (ROOT / f'sql/{order}.sql').read_text() + wide, table=table)
        self.query(STEPS)
        self.query('INSERT INTO tracedb.spans_trace SELECT * FROM tracedb.spans_time')
        self.steps = int(self.query('SELECT count() FROM tracedb.spans_time'))
        split.build(self.query, self.steps)

    def test_answers_match(self):
        seen = {'full': 0, 'window': 0}
        for case, _, _, count, variants in split.cases(self.query):
            answers = {self.query(sql, **params) for sql, params, _ in variants.values()}
            self.assertEqual(len(answers), 1)
            answer = answers.pop()
            seen[case] += 1
            if case == 'full':
                self.assertEqual(len(answer.splitlines()), count)
            else:
                self.assertEqual(set(variants), {'time', 'trace', 'split'})
                self.assertIn('edge\t2\t1\t5\n', answer)
        self.assertEqual(seen, {'full': 15, 'window': 5})

    def test_check_finds_wrong_and_missing_steps(self):
        for change in ["UPDATE input_tokens = 6 WHERE operation = 'edge' AND span_id = '1'",
                       "DELETE WHERE operation = 'edge' AND span_id = '1'"]:
            split.build(self.query, self.steps)
            self.query(f'ALTER TABLE tracedb.split_time {change} SETTINGS mutations_sync=1')
            with self.assertRaisesRegex(ValueError, 'rows.sql'):
                split.check(self.query)

    def test_build_refuses_incomplete_source(self):
        with self.assertRaisesRegex(ValueError, 'expected'):
            split.build(self.query, self.steps + 1)

    def test_shared_files_count_once(self):
        # Without the projection table, that design is skipped.
        self.assertNotIn('time_plus_projection', {row[0] for row in split.disk(self.query)})
        self.query((split.HERE.parent / 'projection.sql').read_text())
        sizes = {row[0]: row for row in split.disk(self.query)}
        # These tables have separate files, so their sizes add up.
        self.assertEqual(sizes['split'][5], 0)
        self.assertEqual(sizes['split'][4], sizes['trace'][4] + sizes['split_small_table_only'][4])
        self.assertEqual(sizes['both_full'][4], sizes['time'][4] + sizes['trace'][4])
        # The projection table links to the time table's column files.
        # du also counts a linked file once. Measure the tables apart, then together.
        _, _, _, _, unique, shared = sizes['time_plus_projection']
        paths = {table: self.query(f"""SELECT path FROM system.parts
                     WHERE active AND database='tracedb' AND table='{table}'""").split()
                 for table in ['spans_time', 'study_projection']}
        self.assertGreater(shared, 0)
        self.assertEqual(shared, sum(map(du, paths.values())) - du(sum(paths.values(), [])))
        self.assertGreater(unique, sizes['time'][4])


if __name__ == '__main__':
    unittest.main()
