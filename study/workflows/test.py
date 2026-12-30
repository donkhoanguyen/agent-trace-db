"""Check the workflow rules on made-up traces. Needs a ClickHouse binary, not a server."""
import csv
import json
import os
import tempfile
import unittest
from pathlib import Path

import run

BIN = os.environ.get('CLICKHOUSE', run.BIN)
MISSING = object()


class Workflows(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.dir = Path(folder.name)
        self.rows = []
        self.traces = 0

    def trace(self, calls, success=True, session=None, bench='b', model='m'):
        """Add one trace. A call is (tool, args, result, options); one call per ten seconds."""
        self.traces += 1
        n = self.traces
        base = dict(session_id=session or f's{n}', benchmark=bench, harness='h', session_success=success,
                    trace_id=f't{n}', status_code=1)
        clock = lambda s: f'2026-01-01 {s // 3600:02}:{s // 60 % 60:02}:{s % 60:02}'
        self.rows.append(base | dict(span_id='chat', operation='chat', model=model,
                                     start_time=clock(0), end_time=clock(1)))
        # A simulated user or judge must not change the agent's model.
        self.rows.append(base | dict(span_id='judge', operation='chat', model='judge', actor_role='judge',
                                     start_time=clock(0), end_time=clock(1)))
        for i, (tool, args, result, *options) in enumerate(calls, 1):
            opt = options[0] if options else {}
            start = opt.get('at', i * 10)
            if isinstance(args, str):
                args = json.dumps({'command': args})
            elif args is not None:
                args = json.dumps(args)
            self.rows.append(base | dict(
                span_id=f'{i:04}', operation='execute_tool', tool=tool, tool_arguments=args,
                tool_result=result, status_code=2 if opt.get('failed') else 1,
                start_time=clock(start), end_time=clock(start + opt.get('takes', 1))))

    def report(self, name, minimum=1):
        source = self.dir / 'source'
        data = self.dir / 'rows.jsonl'
        data.write_text('\n'.join(map(json.dumps, self.rows)))
        local = [BIN, 'local', '--max_threads=1', '--path', str(source)]
        run.ch([*local, '--param_table=spans_trace'],
               'CREATE DATABASE tracedb;' + (run.ROOT / 'sql/spans.sql').read_text() + ' ORDER BY trace_id;')
        run.ch(local, f"INSERT INTO tracedb.spans_trace SELECT * FROM file('{data}', JSONEachRow)")
        out = self.dir / 'out'
        out.mkdir()
        run.analyze(BIN, local, out, 'spans_trace', minimum)
        # Reports must never carry IDs or message text.
        for path in out.iterdir():
            self.assertNotIn('SECRET', path.read_text())
        self.out = out
        return self.read(name)

    def read(self, name):
        with open(self.out / f'{name}.tsv') as file:
            return list(csv.DictReader(file, delimiter='\t'))

    def reasons(self):
        return {r['reason']: int(r['calls']) for r in self.report('repeats')}

    def expect(self, reason, calls):
        self.trace(calls)
        self.assertEqual(self.reasons(), {reason: 1})

    def test_same_read_twice(self):
        self.expect('same_result_no_change', [('bash', 'cat SECRET', 'x'), ('bash', 'ls', 'y'), ('bash', 'cat SECRET', 'x')])

    def test_check_after_edit(self):
        self.expect('check_after_change', [('bash', 'pytest -q', 'bad'), ('Edit', {'p': 1}, 'ok'), ('bash', 'pytest -q', 'good')])

    def test_failed_check_then_edit_is_verification(self):
        self.expect('check_after_change', [('bash', 'pytest', 'bad', {'failed': True}), ('Edit', {}, 'ok'), ('bash', 'pytest', 'ok')])

    def test_check_after_edit_with_same_result(self):
        self.expect('check_after_change', [('bash', 'pytest', 'x'), ('bash', 'sed -i s/a/b/ f', ''), ('bash', 'pytest', 'x')])

    def test_read_after_change(self):
        self.expect('read_after_change', [('get_order', {'id': 1}, 'x'), ('cancel_order', {'id': 1}, 'ok'), ('get_order', {'id': 1}, 'y')])

    def test_failed_edit_still_counts_as_possible_change(self):
        self.expect('read_after_change', [('get_order', {}, 'x'), ('cancel_order', {}, '', {'failed': True}), ('get_order', {}, 'x')])

    def test_retry(self):
        self.expect('retry_after_error', [('get_order', {}, '', {'failed': True}), ('get_order', {}, 'x')])

    def test_polling(self):
        self.expect('new_result_no_known_change', [('get_order', {}, 'pending'), ('get_order', {}, 'done')])

    def test_repeated_change(self):
        self.expect('repeated_change', [('add_item', {}, 'ok'), ('add_item', {}, 'ok')])

    def test_unknown_action_between(self):
        self.expect('unknown_action_between', [('bash', 'ls', 'x'), ('bash', 'python fix.py', ''), ('bash', 'ls', 'x')])

    def test_unknown_action(self):
        self.expect('unknown_action', [('mystery', {}, 'x'), ('mystery', {}, 'x')])

    def test_overlap(self):
        self.expect('overlapping_calls', [('get_order', {}, 'x', {'takes': 30}), ('get_order', {}, 'x')])

    def test_missing_result(self):
        self.expect('missing_data', [('get_order', {}, None), ('get_order', {}, None)])

    def test_missing_arguments(self):
        self.trace([('get_order', None, 'x'), ('get_order', None, 'x')])
        self.assertEqual(self.reasons(), {})

    def test_failed_repeat_has_no_savings_claim(self):
        self.expect('failed_repeat', [('get_order', {}, 'x'), ('get_order', {}, 'x', {'failed': True})])

    def test_different_calls_and_traces_are_not_repeats(self):
        self.trace([('get_order', {'id': 1}, 'x'), ('get_order', {'id': 2}, 'x')], session='s')
        self.trace([('get_order', {'id': 1}, 'x')], session='s')
        self.assertEqual(self.reasons(), {})
        self.assertEqual({r['measure']: r['value'] for r in self.read('coverage')}['sessions'], '1')

    def test_third_call_compares_with_second(self):
        self.trace([('get_order', {}, 'x'), ('update_order', {}, ''), ('get_order', {}, 'x'), ('get_order', {}, 'x')])
        self.assertEqual(self.reasons(), {'read_after_change': 1, 'same_result_no_change': 1})

    def test_kinds(self):
        cases = {
            'read': ['cd /a && grep -n "a|b; rm c" f | head -5', 'ls 2>/dev/null', "sed -n '1,9p' f", 'git diff',
                     'find . -name x -o -name y 2>&1', 'grep -io a f'],
            'check': ['cd /a && python -m pytest -q 2>&1 | tail -5', 'PYTHONPATH=. pytest a', 'cargo test'],
            'change': ['echo a > f', 'cat f && rm f', "cat <<'E' > f\na\nE", 'git stash', 'pip install x', 'sed -n -i p f',
                       'pytest && git commit -m x'],
            'unknown': ['python a.py', 'ls $(make)', 'find . -delete', 'cat f; ./go', 'grep "unclosed f', 'ls & pwd',
                        'bash -c "ls"', 'echo "$(make)"', 'sort -o f f', 'git diff --output=f',
                        'pytest --lf; make'],
        }
        for commands in cases.values():
            for command in commands:
                # One trace and tool result each keeps the counts simple.
                self.trace([('bash', command, 'x')], bench=command.encode().hex())
        self.report('tools')
        found = {bytes.fromhex(r['benchmark']).decode(): r['kind'] for r in self.read('tools')}
        wanted = {c: kind for kind, cs in cases.items() for c in cs}
        self.assertEqual({c: k for c, k in found.items() if k != wanted[c]}, {})
        self.assertEqual(found.keys(), wanted.keys())

    def test_tool_names(self):
        cases = dict(mcp__env__get_user='read', spotify__delete_song='change', Read='read', Write='change',
                     reboot_device='change', grant_app_permission='change', reseat_sim_card='change',
                     login='change', logout='change', can_send_mms='read', run_speed_test='read',
                     run_tests='check', getaway='unknown', message='unknown', apply_patch='change')
        for tool in cases:
            self.trace([(tool, {}, 'x')])
        self.trace([('str_replace_editor', 'view', 'x')])
        self.trace([('SECRET free text!', {}, 'x')])
        found = {r['tool']: r['kind'] for r in self.report('tools')}
        cases['get_user'] = cases.pop('mcp__env__get_user')
        self.assertEqual(found, cases | {'str_replace_editor': 'read', '(other)': 'unknown'})

    def test_sequences_and_outcomes(self):
        steps = [('get_order', {'i': i}, 'x') for i in range(3)] + [('cancel_order', {}, 'ok')]
        for ok in (True, True, True, False):
            self.trace(steps, ok)
        for ok in (True, False, False, False):
            self.trace([('get_order', {'i': i}, 'x') for i in range(4)], ok)
        self.trace(steps, None)            # unknown outcome: support only
        self.trace(steps, True, model='z')  # no comparison group for this model
        rows = [r for r in self.report('outcomes') if r['kind'] == 'sequence']
        self.assertEqual([r['item'] for r in rows], ['get_order > cancel_order'])
        r = rows[0]
        self.assertEqual((r['sessions'], r['models']), ('6', '2'))
        self.assertEqual((r['with_known'], r['with_success'], r['without_known'], r['without_success']),
                         ('5', '4', '4', '1'))
        self.assertEqual((r['compared_with'], r['matched_difference_points']), ('4', '50'))

    def test_small_groups_are_hidden(self):
        self.trace([('get_order', {}, 'x'), ('get_order', {}, 'x'), ('cancel_order', {}, 'x')])
        self.assertEqual(self.report('outcomes', minimum=2), [])
        self.assertEqual(self.read('redundant-tools'), [])
        self.assertEqual({r['tool'] for r in self.read('tools')}, {'(rare)'})


if __name__ == '__main__':
    unittest.main()
