"""Check the edit rules on made-up traces."""
import unittest

from audit import Call, audit, candidate, old_pattern, reports, follow, result
from shell import read_command

META = dict(session='s', trace='t', model='m', harness='h')


def calls(*steps):
    """A step is (label, command, output, exit code). Each call takes one second."""
    out, scripts = [], {}
    for i, (label, command, output, *code) in enumerate(steps):
        actions = read_command(command, scripts)
        scripts.update({a.path: a.text for a in actions if a.kind == 'write' and a.path})
        out.append(Call(f'shell:{label}', f'{2 * i:04}', f'{2 * i + 1:04}', actions, code[0] if code else 0, output, command))
    return out


SEE = ('read', "sed -n '1,5p' a.py", 'one\nold = 1\ntwo\n')
EDIT = ('change', "sed -i 's/old = 1/fresh = 2/' a.py", '')
LOOK = ('read', "sed -n '1,5p' a.py", 'one\nfresh = 2\ntwo\n')


class Audit(unittest.TestCase):
    def first(self, *steps):
        return follow(META, calls(*steps))[0]

    def test_a_look_that_shows_the_change(self):
        unit = self.first(SEE, EDIT, LOOK)
        self.assertEqual((unit.source, unit.status, unit.look, unit.shows), (True, 'ok', 'next_call', True))
        self.assertTrue(candidate(unit))
        self.assertEqual(unit.near, (True, True, True))

    def test_a_silent_failure_does_not_count_as_seen(self):
        self.assertIs(self.first(SEE, EDIT, SEE).shows, False)

    def test_text_seen_before_proves_nothing(self):
        self.assertIsNone(self.first(LOOK, EDIT, LOOK).shows)

    def test_another_file(self):
        unit = self.first(SEE, EDIT, ('read', 'cat b.py', 'fresh = 2'))
        self.assertEqual(unit.look, 'never')

    def test_a_later_look(self):
        unit = self.first(SEE, EDIT, ('check', 'pytest', 'ok'), LOOK)
        self.assertEqual((unit.look, candidate(unit)), ('later', False))

    def test_a_look_in_the_same_call(self):
        unit = self.first(SEE, ('change', EDIT[1] + ' && cat a.py', LOOK[2]))
        self.assertEqual((unit.look, unit.shows, candidate(unit)), ('same_call', True, False))

    def test_a_call_that_also_runs_tests_is_not_a_candidate(self):
        unit = self.first(SEE, EDIT, ('unknown', 'cat a.py; pytest', LOOK[2]))
        self.assertEqual((unit.look, candidate(unit)), ('next_call', False))

    def test_edited_again_and_undone(self):
        self.assertEqual(self.first(SEE, EDIT, EDIT, LOOK).look, 'edited_again')
        self.assertEqual(self.first(SEE, EDIT, ('change', 'git checkout a.py', ''), LOOK).look, 'undone')

    def test_failed_edit(self):
        unit = self.first(SEE, (*EDIT, 1), LOOK)
        self.assertEqual((unit.status, unit.look), ('failed', ''))

    def test_a_file_the_agent_made(self):
        self.assertFalse(self.first(('change', "cat > new.py <<'E'\nx = 1\nE", ''), ('read', 'cat new.py', 'x = 1')).source)
        self.assertFalse(self.first(('change', 'echo x >> notes.txt', '')).source)
        self.assertTrue(self.first(SEE, ('change', "cat > a.py <<'E'\nx = 1\nE", '')).source)

    def test_git_diff_names_its_files(self):
        output = '--- a/a.py\n+++ b/a.py\n@@ -1 +1 @@\n-old = 1\n+fresh = 2\n'
        unit = self.first(SEE, EDIT, ('read', 'git diff', output))
        self.assertEqual((unit.kind, unit.shows, unit.alone), ('diff', True, True))
        self.assertEqual(self.first(SEE, EDIT, ('read', 'git diff', output.replace('a.py', 'b.py'))).look, 'never')

    def test_an_empty_grep_is_a_look(self):
        self.assertEqual(self.first(SEE, EDIT, ('read', 'grep old a.py', '', 1)).look, 'next_call')

    def test_the_next_change(self):
        self.assertTrue(self.first(SEE, EDIT, LOOK, EDIT).fixed)
        self.assertFalse(self.first(SEE, EDIT, LOOK, SEE).fixed)

    def test_calls_that_share_time(self):
        steps = calls(SEE, EDIT, LOOK)
        steps[1].end = '0009'
        self.assertEqual(follow(META, steps)[0].status, 'overlap')

    def test_old_pattern(self):
        def groups(*steps):
            c = calls(*steps)
            return old_pattern(c, follow(META, c))
        self.assertIsNone(groups(SEE, EDIT))
        self.assertIn('same_file_new_text', groups(SEE, EDIT, LOOK))
        self.assertEqual(groups(SEE, EDIT, ('read', 'cat b.py', 'x')), {'other_file'})
        self.assertEqual(groups(SEE, EDIT, ('read', 'grep -r fresh src', 'x')), {'unclear'})
        self.assertEqual(groups(SEE, ('change', 'rm b.py', ''), LOOK), {'no_edit'})
        self.assertEqual(groups(SEE, (*EDIT, 2), LOOK), {'failed_edit'})

    def test_both_log_formats(self):
        self.assertEqual(result('{"output": "x", "returncode": 1}'), (1, 'x'))
        self.assertEqual(result('[{"invoking_actions": [], "result": {"output": "x", "returncode": 0}}]'), (0, 'x'))
        self.assertEqual(result('Error'), (None, 'Error'))

    def test_reports_hold_no_trace_text(self):
        sessions, units, _ = audit([(META, calls(SEE, EDIT, LOOK))])
        text = str(reports(sessions, units))
        for secret in ('a.py', 'fresh', "'t'"):
            self.assertNotIn(secret, text)


if __name__ == '__main__':
    unittest.main()
