"""Check the command reader on made-up commands. Nothing here runs a trace command."""
import unittest

from shell import new_text, read_command


def seen(command, scripts=None):
    return [(a.kind, a.path) for a in read_command(command, scripts)]


class Shell(unittest.TestCase):
    def check(self, command, *expected, scripts=None):
        self.assertEqual(seen(command, scripts), list(expected))

    def test_reads(self):
        self.check('cat a.py', ('read', '/testbed/a.py'))
        self.check("cd /testbed && sed -n '1,9p' ./x/a.py", ('read', '/testbed/x/a.py'))
        self.check("nl -ba a.py | sed -n '1,9p'", ('read', '/testbed/a.py'))
        self.check('head -n 20 a.py', ('read', '/testbed/a.py'))
        self.check('head -20 a.py 2>/dev/null', ('read', '/testbed/a.py'))
        self.check('grep -n -A 3 foo a.py', ('grep', '/testbed/a.py'))
        self.check("grep -e foo a.py", ('grep', '/testbed/a.py'))
        self.check('awk "NR>1 && NR<9" a.py', ('read', '/testbed/a.py'))

    def test_a_search_does_not_name_the_file_it_shows(self):
        self.check('grep -rn foo src', ('search', None))
        self.check('grep foo *.py', ('search', None))

    def test_a_read_that_the_agent_cannot_see(self):
        self.check('cat a.py > b.py', ('write', '/testbed/b.py'))
        self.check('cat a.py | python -', ('run', None))
        self.check('wc -l a.py')

    def test_in_place_edits(self):
        self.check("sed -i 's/a > b/c/' a.py", ('edit', '/testbed/a.py'))
        self.check("sed -i.bak -e 's/a/b/' -e 's/c/d/' a.py b.py",
                   ('edit', '/testbed/a.py'), ('edit', '/testbed/b.py'))
        self.check("perl -0777 -i -pe 's/a/b/s' a.py", ('edit', '/testbed/a.py'))
        self.check("sed -i '3d' a.py && sed -n '1,5p' a.py", ('edit', '/testbed/a.py'), ('read', '/testbed/a.py'))

    def test_new_text(self):
        action = read_command(r"sed -i 's/old\[0\]/fresh[1]\n    second/' a.py")[0]
        self.assertEqual(action.text, 'fresh[1]\n    second')
        self.assertEqual(read_command(r"sed -i '4i\    inserted line' a.py")[0].text, '    inserted line')
        self.assertEqual(read_command("sed -i '4,9d' a.py")[0].text, '')

    def test_many_escapes_stay_fast(self):
        self.assertEqual(new_text(['s/' + r'\n' * 5000]), '')

    def test_redirects(self):
        self.check("cat > a.py <<'EOF'\nx > y; rm -rf /\nEOF\ncat a.py", ('write', '/testbed/a.py'), ('read', '/testbed/a.py'))
        self.check('cat <<EOF > a.py\ntext\nEOF', ('write', '/testbed/a.py'))
        self.check('echo x >> a.py', ('edit', '/testbed/a.py'))
        self.check('pytest a.py > /dev/null 2>&1', ('run', None))
        self.check('echo "a > b"')
        self.check('echo x | tee a.py', ('write', '/testbed/a.py'))

    def test_python_edit(self):
        body = "from pathlib import Path\np = Path('a.py')\ns = p.read_text()\ns = s.replace('old', 'fresh')\np.write_text(s)\n"
        self.check(f'python - <<"PY"\n{body}PY', ('edit', '/testbed/a.py'))
        self.check("python3 -c \"s=open('a.py').read(); open('a.py','w').write(s)\"", ('edit', '/testbed/a.py'))
        self.check("python - <<PY\nwith open('new.py', 'w') as f:\n    f.write('x')\nPY", ('write', '/testbed/new.py'))
        self.check("python - <<PY\nimport sys\nopen(sys.argv[1], 'w').write('x')\nPY", ('edit', None))
        self.check("python - <<PY\nfor p in ['a.py', 'b.py']:\n    s = open(p).read()\n    open(p, 'w').write(s)\nPY",
                   ('edit', '/testbed/a.py'), ('edit', '/testbed/b.py'))
        self.check("python - <<PY\nprint(open('a.py').read())\nPY", ('script_read', '/testbed/a.py'))
        self.check("python - <<PY\nimport os\nprint(1 > 0)\nPY", ('run', None))

    def test_python_that_does_not_parse_is_unknown(self):
        self.check("python - <<PY\nopen('a.py', 'w').write(\nPY", ('edit', None))

    def test_saved_script(self):
        body = "s = open('a.py').read()\nopen('a.py', 'w').write(s)\n"
        self.check('python /tmp/fix.py', ('edit', '/testbed/a.py'), scripts={'/tmp/fix.py': body})
        self.check(f"cat > /tmp/fix.py <<'EOF'\n{body}EOF\npython /tmp/fix.py",
                   ('write', '/tmp/fix.py'), ('edit', '/testbed/a.py'))
        self.check('python /tmp/other.py', ('run', None))

    def test_git(self):
        self.check('git diff a.py', ('diff', '/testbed/a.py'))
        self.check('git diff HEAD -- a.py | head', ('diff', '/testbed/a.py'))
        self.check('git --no-pager diff', ('diff', None))
        self.check('git diff --stat')
        self.check('git checkout -- a.py', ('revert', '/testbed/a.py'))
        self.check('git stash', ('revert', None))
        self.check('git show HEAD:a.py')
        self.check('git status')

    def test_patch(self):
        text = "diff\n--- a/x.py\n+++ b/x.py\n@@ -1 +1 @@\n-old\n+fresh\n"
        self.check(f"git apply <<'EOF'\n{text}EOF", ('edit', '/testbed/x.py'))
        self.check("apply_patch <<'EOF'\n*** Begin Patch\n*** Update File: x.py\n-old\n+fresh\n*** End Patch\nEOF",
                   ('edit', '/testbed/x.py'))
        self.check(f"cat > /tmp/f.patch <<'EOF'\n{text}EOF\npatch -p1 < /tmp/f.patch",
                   ('write', '/tmp/f.patch'), ('edit', '/testbed/x.py'))
        self.check('patch -p1 < /tmp/unseen.patch', ('edit', None))
        self.check('git apply /tmp/other.patch', ('edit', None))

    def test_wrapper(self):
        self.check("bash -lc 'cd /testbed && sed -i \"s/a/b/\" a.py && git diff'",
                   ('edit', '/testbed/a.py'), ('diff', None))

    def test_moves_and_deletes(self):
        self.check('cp /tmp/a.py a.py', ('edit', '/testbed/a.py'))
        self.check('cp a.py /tmp/b.py', ('edit', '/tmp/b.py'))
        self.check('cp a.py.bak a.py', ('revert', '/testbed/a.py'))
        self.check('cp a.py.backup2 a.py', ('revert', '/testbed/a.py'))
        self.check("awk '{print}' a.py > a.py.tmp && mv a.py.tmp a.py", ('write', '/testbed/a.py.tmp'),
                   ('edit', '/testbed/a.py'), ('delete', '/testbed/a.py.tmp'))
        self.check('rm -f a.py', ('delete', '/testbed/a.py'))

    def test_unclear_commands(self):
        self.check("sed -i 's/a/b/' $FILE", ('edit', None))
        self.check("find . -name '*.py' | xargs sed -i 's/a/b/'", ('edit', None))
        self.check("echo 'unclosed", ('unclear', None))
        self.check('cat $(git ls-files | head -1)', ('search', None))
        self.check('python -m pytest -q', ('run', None))


if __name__ == '__main__':
    unittest.main()
