"""Check the audit rules on made-up logs. The last test needs a ClickHouse binary, not a server."""
import csv
import json
import os
import tempfile
import unittest
from pathlib import Path

import audit
import run

BIN = os.environ.get('CLICKHOUSE', str(run.ROOT / '.local/bin/clickhouse'))


def hits(*texts):
    return json.dumps([dict(docid=str(i), score=.5, snippet=t) for i, t in enumerate(texts)], indent=2)


class Rules(unittest.TestCase):
    def test_text_matches_after_wrapping_and_nesting(self):
        raw = hits('caf\u00e9 one\nline two', 'x')
        nested = json.dumps([dict(type='text', text=raw)])
        wrapped = raw.replace('one', 'one\n').replace('\\u00e9', '\\u0\n0e9')
        for text in (nested, wrapped):
            self.assertIn(audit.canon(raw), audit.canon(text))
        self.assertNotIn(audit.canon(hits('other')), audit.canon(nested))

    def test_answer_beside_call_id(self):
        wrap = lambda i: json.dumps([dict(invoking_actions=[dict(id=i)], result=hits('a'))])
        self.assertEqual(audit.unwrap(wrap('1')), audit.unwrap(wrap('2')))
        self.assertEqual(audit.unwrap(hits('a')), hits('a'))

    def test_errors_have_no_documents(self):
        self.assertEqual(audit.documents("Action 'search' failed: timed out"), [])
        self.assertEqual(audit.documents('[]'), [])
        self.assertEqual(len(audit.documents(json.dumps(hits('a', 'b')))), 2)

    def test_visible(self):
        result = hits('alpha', 'beta')
        page = lambda text: [audit.canon(text)]
        self.assertEqual(audit.visible(page('before ' + result), result), 'full')
        self.assertEqual(audit.visible(page('beta then alpha'), result), 'all_documents')
        self.assertEqual(audit.visible(page('alpha ... This content has been truncated'), result), 'part')
        self.assertEqual(audit.visible(page('timed out'), result), 'none')
        self.assertEqual(audit.visible([], ''), 'none')

    def test_code_calls(self):
        code = "qs = ['a', 'b']\nfor q in qs:\n    print(search(q))\nr = search(query='c d')\nget_document(docid='7')"
        text = 'I will look.' + json.dumps(dict(thought='t', code=code))
        expected = [('search', {'query': 'a'}), ('search', {'query': 'b'}), ('search', {'query': 'c d'}),
                    ('get_document', {'docid': '7'})]
        self.assertEqual(audit.code_calls(text), expected)
        self.assertEqual(audit.code_calls(text.replace('c d', 'c\nd')), expected)
        self.assertEqual(audit.code_calls('no code {here}'), [])

    def test_made_up_first_call_is_dropped(self):
        call = lambda i: dict(type='tool_call', id=i, name='mcp__e__search', arguments={'query': 'a'})
        out = json.dumps([dict(role='assistant', parts=[call('synthetic_call_1'), call('x')])])
        self.assertEqual(audit.requests(out, 'claude_code'), [('x', 'mcp__e__search', {'query': 'a'})])

    def test_align(self):
        self.assertEqual(audit.align(list('aba'), [('a', 0), ('b', 1), ('a', 2)]), [[0], [1], [2]])
        # Only one of two identical requests ran. The log cannot say which.
        self.assertEqual(audit.align(['a'], [('a', 0), ('a', 1)]), [[0, 1]])
        self.assertEqual(audit.align(['z'], [('a', 0)]), [[]])


class Pipeline(unittest.TestCase):
    """Run every step on a small Parquet file with the source layout."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.dir = Path(folder.name)
        self.spans = []

    def span(self, op, second, **attributes):
        names = dict(tool='gen_ai.tool.name', call='gen_ai.tool.call.id', args='gen_ai.tool.call.arguments',
                     result='gen_ai.tool.call.result', prompt='gen_ai.input.messages', answer='gen_ai.output.messages',
                     model='gen_ai.response.model', tokens='gen_ai.usage.input_tokens')
        filled = {'gen_ai.operation.name': op} | {names[k]: v for k, v in attributes.items()}
        self.spans.append(dict(trace_id='t1', span_id=f'SECRET{len(self.spans):03}', status=dict(code=1, message=''),
                               start_time=f'2026-01-01T00:{second // 60:02}:{second % 60:02}Z',
                               end_time=f'2026-01-01T00:{second // 60:02}:{second % 60:02}.001Z', attributes=filled))

    def go(self, steps):
        """A step is a list of (query, recorded arguments or None, result). One step is one decision."""
        prompt = [dict(role='user', parts=[dict(type='text', content='Question: SECRET Note:')])]
        tool_time, number = 1, 0
        for i, step in enumerate(steps):
            asked, answers = [], []
            for query, recorded, result, *shown in step:
                name = f'c{number}'
                number += 1
                asked.append(dict(type='tool_call', id=name, name='search', arguments={'query': query}))
                answers.append(dict(type='tool_call_response', id=name, result=shown[0] if shown else result))
                # Tool times are filled in and all come before the chats, as in the real files.
                self.span('execute_tool', tool_time, tool='search', call=name, result=result,
                          args=recorded or json.dumps({'query': query}))
                tool_time += 1
            self.span('chat', 600 + i, model='m', tokens=50, prompt=json.dumps(prompt),
                      answer=json.dumps([dict(role='assistant', parts=asked)]))
            prompt = prompt + [dict(role='assistant', parts=asked), dict(role='tool', parts=answers)]
        self.span('chat', 700, model='m', tokens=50, prompt=json.dumps(prompt),
                  answer=json.dumps([dict(role='assistant', parts=[dict(type='text', content='done')])]))
        fields = ['gen_ai.operation.name', 'exgentic.actor.role', 'gen_ai.response.model', 'gen_ai.request.model',
                  'gen_ai.tool.name', 'gen_ai.tool.call.id', 'gen_ai.input.messages', 'gen_ai.output.messages',
                  'gen_ai.tool.call.arguments', 'gen_ai.tool.call.result']
        inner = ', '.join(f'`{f}` Nullable(String)' for f in fields) + ', `gen_ai.usage.input_tokens` Nullable(Int64)'
        shape = ('session_id Nullable(String), benchmark Nullable(String), harness Nullable(String), success Nullable(Bool), '
                 'spans Array(Tuple(trace_id Nullable(String), span_id Nullable(String), start_time Nullable(String), '
                 'end_time Nullable(String), status Tuple(code Nullable(Int64), message Nullable(String)), '
                 f'attributes Tuple({inner})))')
        source = self.dir / 'rows.jsonl'
        source.write_text(json.dumps(dict(session_id='SECRET', benchmark='browsecompplus', harness='tool_calling',
                                          success=True, spans=self.spans)))
        store = run.Store(BIN, self.dir / 'db')
        store.run(f"INSERT INTO FUNCTION file('{self.dir}/0000.parquet', Parquet) "
                  f"SELECT * FROM file('{source}', JSONEachRow, '{shape}')")
        run.prepare(store, self.dir, str(self.dir / '0000.parquet'))
        kept, checks, totals, many = run.find_repeats(store)
        rows = run.inspect(store, kept)
        out = self.dir / 'out'
        out.mkdir()
        run.report(out, rows, kept, checks, totals, many, store)
        for path in out.iterdir():
            self.assertNotIn('SECRET', path.read_text())
        self.out = out
        return [(r['sight'], r['outcome']) for r in rows]

    def values(self, name):
        with open(self.out / f'{name}.tsv') as file:
            return {r[0]: r[1] for r in csv.reader(file, delimiter='\t')}

    def test_repeat_in_a_later_decision(self):
        a, b = hits('SECRET alpha'), hits('beta')
        self.assertEqual(self.go([[('q', None, a)], [('z', None, b)], [('q', None, a)]]), [('full', 'same')])
        bound = self.values('bound')
        self.assertEqual(bound['searches_where_rule_fires'], '1')
        self.assertEqual(bound['decisions_asking_only_for_visible_repeats'], '1')
        self.assertGreater(int(bound['repeat_text_limit_characters']), 0)

    def test_twin_in_the_same_decision_is_not_visible(self):
        # The next prompt holds the answer. Using it would be reading the future.
        a = hits('alpha')
        self.assertEqual(self.go([[('q', None, a), ('q', None, a)]]), [('same_response', 'same')])
        self.assertEqual(self.values('bound')['searches_where_rule_fires'], '0')

    def test_lost_arguments_are_not_a_repeat(self):
        rows = self.go([[('q', '{}', hits('alpha'))], [('z', '{}', hits('beta'))]])
        self.assertEqual(rows, [('not_a_repeat', 'not_a_repeat')])

    def test_lost_arguments_can_hide_a_repeat(self):
        a = hits('alpha')
        rows = self.go([[('q', '{}', a)], [('z', '{}', hits('beta'))], [('q', '{}', a)]])
        self.assertIn(('full', 'same'), rows)

    def test_agent_saw_a_time_out_the_tool_step_does_not_show(self):
        a = hits('alpha')
        self.assertEqual(self.go([[('q', None, a, 'timed out')], [('q', None, a)]]), [('none', 'same')])

    def test_rule_fires_before_a_changed_answer(self):
        # The rule may only use the past, so a changed answer must still count as a firing.
        rows = self.go([[('q', None, hits('alpha'))], [('q', None, hits('beta'))]])
        self.assertEqual(rows, [('full', 'different')])
        self.assertEqual(self.values('bound')['repeat_returned_different_result'], '1')

    def test_retry_after_failure(self):
        rows = self.go([[('q', None, 'timed out')], [('q', None, hits('alpha'))]])
        self.assertEqual(rows, [('earlier_failed', 'earlier_failed_or_empty')])


if __name__ == '__main__':
    unittest.main()
