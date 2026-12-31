"""List the files a shell command reads or changes, from its text alone. Never run it."""
import ast
import posixpath
import re
import warnings
from dataclasses import dataclass, field

HOME = '/testbed'  # Every recorded shell call starts here.
FILTERS = {'head', 'tail', 'sed', 'grep', 'egrep', 'cat', 'nl', 'awk', 'cut', 'sort', 'uniq', 'less', 'more', 'tr', 'tee'}
READERS = {'cat', 'head', 'tail', 'nl', 'less', 'more', 'sed', 'awk'}
GREPS = {'grep', 'egrep', 'fgrep', 'rg'}
QUIET = {'cd', 'pwd', 'ls', 'echo', 'printf', 'wc', 'which', 'file', 'stat', 'tree', 'find', 'true', 'false', 'set',
         'export', 'exit', 'sleep', 'mkdir', 'touch', 'chmod', 'du', 'date', 'test', '[', 'source', '.', 'diff', 'cut',
         'sort', 'uniq', 'tr', 'xargs', 'for', 'done', 'fi', 'esac', 'break', 'continue', ':', 'command', 'type', 'env'}
# Options that take a value, so the value isn't taken for a file.
VALUES = {'head': {'-n', '-c'}, 'tail': {'-n', '-c'}, 'nl': {'-b', '-w', '-s', '-v', '-n'}, 'awk': {'-F', '-v'},
          'grep': {'-e', '-A', '-B', '-C', '-m', '--include', '--exclude', '--exclude-dir', '--max-count', '--color'},
          'rg': {'-e', '-A', '-B', '-C', '-m', '-g', '-t', '--glob', '--type'}}


@dataclass
class Action:
    kind: str           # read, grep, diff, search, script_read, edit, write, delete, revert, run, unclear
    path: str = None    # None means we can't tell which file
    text: str = ''      # new text we can find in the command
    how: str = ''


@dataclass
class Word:
    text: str
    unsure: bool = False  # holds a variable, a glob or another command


@dataclass
class Simple:
    words: list = field(default_factory=list)
    writes: list = field(default_factory=list)  # (operator, Word)
    stdin: str = None
    source: Word = None   # the file after <
    piped: bool = False   # takes input from the command before it


class Unclear(Exception):
    pass


def split(text):
    """Split shell text into simple commands. Heredoc bodies become stdin."""
    commands, current, waiting = [], Simple(), []
    buffer, started, unsure, redirect = [], False, False, None
    i, n = 0, len(text)

    def end_word():
        nonlocal started, unsure, redirect, buffer
        if started:
            word = Word(''.join(buffer), unsure)
            if redirect is None:
                current.words.append(word)
            elif redirect in ('<<', '<<-'):
                waiting.append((current, word.text, redirect == '<<-'))
            elif redirect == '<<<':
                current.stdin = word.text
            elif redirect == '<':
                current.source = word
            elif redirect in ('>', '>>'):
                current.writes.append((redirect, word))
            redirect = None
        buffer, started, unsure = [], False, False

    def end_command(piped=False):
        nonlocal current, redirect
        end_word()
        redirect = None
        if current.words or current.writes:
            commands.append(current)
            current = Simple(piped=piped)

    def nested(j):
        """Return the end of a $(...) that starts at j."""
        depth, quote = 0, ''
        while j < n:
            c = text[j]
            if c == '\\' and quote != "'":
                j += 1
            elif quote:
                quote = '' if c == quote else quote
            elif c in '\'"':
                quote = c
            elif c == '(':
                depth += 1
            elif c == ')':
                depth -= 1
                if not depth:
                    return j + 1
            j += 1
        raise Unclear

    while i < n:
        c = text[i]
        if c == '\\':
            if text[i + 1:i + 2] != '\n':
                buffer.append(text[i + 1:i + 2])
                started = True
            i += 2
        elif c == "'":
            end = text.find("'", i + 1)
            if end < 0:
                raise Unclear
            buffer.append(text[i + 1:end])
            started, i = True, end + 1
        elif c == '"':
            started, i = True, i + 1
            while i < n and text[i] != '"':
                if text[i] == '\\' and text[i + 1:i + 2] in ('"', '\\', '$', '`', '\n'):
                    buffer.append('' if text[i + 1] == '\n' else text[i + 1])
                    i += 2
                elif text.startswith('$(', i):
                    end = nested(i + 1)
                    buffer.append(text[i:end])
                    unsure, i = True, end
                else:
                    unsure |= text[i] == '`' or bool(re.match(r'\$[A-Za-z_{]', text[i:i + 2]))
                    buffer.append(text[i])
                    i += 1
            if i >= n:
                raise Unclear
            i += 1
        elif text.startswith('$(', i):
            end = nested(i + 1)
            buffer.append(text[i:end])
            started, unsure, i = True, True, end
        elif c == '`':
            end = text.find('`', i + 1)
            if end < 0:
                raise Unclear
            started, unsure, i = True, True, end + 1
        elif c == '#' and not started:
            while i < n and text[i] != '\n':
                i += 1
        elif c == '\n':
            end_command()
            i += 1
            for owner, tag, dash in waiting:
                body = []
                while i < n:
                    end = text.find('\n', i)
                    end = n if end < 0 else end
                    line, i = text[i:end], end + 1
                    if (line.lstrip('\t') if dash else line).rstrip('\r') == tag:
                        break
                    body.append(line)
                owner.stdin = '\n'.join(body) + '\n'
            waiting.clear()
        elif c in ' \t\r':
            end_word()
            i += 1
        elif text.startswith('&>', i) or (c == '&' and text.startswith('>&', i - 1)):
            i += 1
        elif c in '<>':
            # Drop the 2 in 2>file. Error output is not an edit.
            number = ''.join(buffer) if started and ''.join(buffer).isdigit() else ''
            if number:
                buffer, started = [], False
            end_word()
            op = next(o for o in ('<<<', '<<-', '<<', '>>', '>&', '>|', '<', '>') if text.startswith(o, i))
            i += len(op)
            redirect = {'>|': '>'}.get(op, op) if number in ('', '1') else 'error'
        elif c in ';&|()':
            pipe = c == '|' and text[i:i + 2] != '||'
            end_command(piped=pipe)
            current.piped = pipe
            i += 2 if text[i:i + 2] in ('&&', '||', ';;', '|&') else 1
        else:
            unsure |= c in '$*?' or (c == '{' and text[i:i + 2] != '{}')
            buffer.append(c)
            started, i = True, i + 1
    end_command()
    return commands


def locate(word, cwd):
    if word.unsure or cwd is None or not word.text or word.text == '-':
        return None
    return posixpath.normpath(posixpath.join(cwd, word.text))


def new_text(scripts):
    """Return the text that sed or perl expressions put in."""
    found = []
    for script in scripts:
        for match in re.finditer(r'(?:^|[;\n}\d/$\s,])s([/|#@,!~%])((?:\\.|(?!\1)[^\\])*)\1((?:\\.|(?!\1)[^\\])*)\1', script, re.S):
            found.append(match[3])
        for match in re.finditer(r'(?:^|\n|[\d/$}\s])[aic]\s*(?:\\\n?|\s)(.*)', script, re.S):
            found.append(match[1])
            break
    return re.sub(r'\\(.)', lambda m: {'n': '\n', 't': '\t'}.get(m[1], m[1]), '\n'.join(found))


def patch_actions(text, cwd):
    """Read the file names and the added lines from a patch."""
    actions, current = [], None
    for line in text.splitlines():
        name = re.match(r'(?:\+\+\+ (?:b/)?|\*\*\* (?:Update|Add) File: )(\S+)', line)
        if name:
            current = Action('edit', locate(Word(name[1]), cwd), how='patch')
            actions.append(current)
        elif current and line.startswith('+'):
            current.text += line[1:] + '\n'
    return actions or [Action('edit', how='patch')]


class Python(ast.NodeVisitor):
    """Find file reads and writes whose path is written in the script."""

    def __init__(self):
        self.names, self.reads, self.writes, self.strings = {}, [], [], []
        self.unknown_write = self.prints = False

    def values(self, node):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return [node.value]
        if isinstance(node, ast.Name):
            return self.names.get(node.id, [])
        if isinstance(node, (ast.List, ast.Tuple)):
            parts = [self.values(x) for x in node.elts]
            return [x for p in parts for x in p] if all(parts) else []
        if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Div, ast.Add)):
            join = posixpath.join if isinstance(node.op, ast.Div) else str.__add__
            return [join(a, b) for a in self.values(node.left) for b in self.values(node.right)]
        if isinstance(node, ast.Call):
            name = getattr(node.func, 'attr', getattr(node.func, 'id', ''))
            if name in ('Path', 'PosixPath', 'abspath', 'resolve', 'str') and node.args:
                return self.values(node.args[0])
            if name == 'join' and len(node.args) > 1:
                out = ['']
                for arg in node.args:
                    out = [posixpath.join(a, b) for a in out for b in self.values(arg)]
                return out
        return []

    def visit_Assign(self, node):
        # A name set twice can hold either value.
        for target in node.targets:
            if isinstance(target, ast.Name):
                self.names[target.id] = self.values(node.value)
        self.generic_visit(node)

    def visit_For(self, node):
        if isinstance(node.target, ast.Name):
            self.names[node.target.id] = self.values(node.iter)
        self.generic_visit(node)

    def visit_Constant(self, node):
        if isinstance(node.value, str):
            self.strings.append(node.value)

    def visit_Call(self, node):
        name = getattr(node.func, 'attr', getattr(node.func, 'id', ''))
        owner = getattr(node.func, 'value', None)
        self.prints |= name == 'print' or (name == 'write' and 'stdout' in ast.dump(node.func))
        if name in ('write_text', 'write_bytes'):
            self.save(self.values(owner))
        elif name in ('read_text', 'read_bytes'):
            self.reads += self.values(owner)
        elif name == 'open' and getattr(owner, 'id', '') not in ('os', 'webbrowser', 'Image'):
            args = list(node.args)
            path = self.values(owner) if self.values(owner) else self.values(args.pop(0)) if args else []
            mode = next((k.value for k in node.keywords if k.arg == 'mode'), args[0] if args else None)
            mode = mode.value if isinstance(mode, ast.Constant) else 'r' if mode is None else '?'
            if re.search('[wax+?]', str(mode)):
                self.save(path)
                if 'a' in str(mode) or '+' in str(mode):
                    self.reads += path
            else:
                self.reads += path
        elif name == 'input' and getattr(owner, 'id', '') == 'fileinput' and any(k.arg == 'inplace' for k in node.keywords):
            path = self.values(node.args[0]) if node.args else []
            self.save(path)
            self.reads += path
        elif name in ('system', 'run', 'Popen', 'check_call', 'check_output', 'move', 'copy', 'copyfile'):
            text = ' '.join(x.value for x in ast.walk(node) if isinstance(x, ast.Constant) and isinstance(x.value, str))
            self.unknown_write |= name in ('move', 'copyfile') or bool(re.search(r'sed\s.*-i|git (apply|checkout|stash)', text))
        self.generic_visit(node)

    def save(self, paths):
        self.writes += paths
        self.unknown_write |= not paths


def python_actions(source, cwd):
    try:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            tree = ast.parse(source)
        found = Python()
        found.visit(tree)
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        writes = re.search(r"write_text|inplace|open\([^)\n]*,\s*(mode=)?['\"][wax]", source)
        return [Action('edit', how='python')] if writes else [Action('run')]
    text = '\n'.join(s for s in found.strings)
    actions = [Action('edit' if p in found.reads else 'write', locate(Word(p), cwd), text, 'python')
               for p in dict.fromkeys(found.writes)]
    if found.unknown_write:
        actions.append(Action('edit', how='python'))
    if not actions and found.prints:
        actions = [Action('script_read', locate(Word(p), cwd)) for p in dict.fromkeys(found.reads)]
    return actions or [Action('run')]


def files(name, words):
    """Return the arguments that are files. Skip options and their values."""
    takes, out, skip = VALUES.get(name, set()), [], False
    for word in words:
        if skip:
            skip = False
        elif word.text in takes:
            skip = True
        elif not word.text.startswith('-') or word.text == '-':
            out.append(word)
    return out


def in_place(name, words):
    """Read a sed -i or perl -i command."""
    scripts, paths, i = [], [], 0
    while i < len(words):
        text = words[i].text
        if text in ('-e', '--expression', '-f') or (name == 'perl' and re.match(r'-\w*e$', text)):
            scripts += [w.text for w in words[i + 1:i + 2]]
            i += 1
        elif not text.startswith('-'):
            paths.append(words[i])
        i += 1
    if not scripts and paths:
        scripts = [paths.pop(0).text]
    return scripts, paths


def simple_actions(command, visible, cwd, scripts, depth):
    words = list(command.words)
    while words and (re.match(r'[A-Za-z_]\w*=', words[0].text) or words[0].text in
                     ('sudo', 'time', 'then', 'do', 'else', 'if', 'while', '{', '!', 'env', 'command', 'nohup')):
        words.pop(0)
    if words and words[0].text == 'timeout':
        words = words[2:]
    if not words:
        words = [Word(':')]
    name, args = posixpath.basename(words[0].text), words[1:]
    text = [w.text for w in args]
    out = []

    if name in ('bash', 'sh', 'zsh'):
        flag = next((i for i, x in enumerate(text) if re.match(r'-\w*c$', x)), None)
        if flag is not None and len(args) > flag + 1 and depth < 3:
            return read_command(text[flag + 1], scripts, cwd, depth + 1), cwd
        if command.stdin and depth < 3:
            return read_command(command.stdin, scripts, cwd, depth + 1), cwd
        script = locate(args[0], cwd) if args else None
        if script in scripts and depth < 3:
            return read_command(scripts[script], scripts, cwd, depth + 1), cwd
        out.append(Action('run'))
    elif name == 'cd':
        return [], locate(args[0], cwd) if args else None
    elif name == 'xargs':
        rest = ' '.join(text)
        if re.search(r'\b(sed|perl)\b.*\s-\w*i', rest):
            out.append(Action('edit', how='sed'))
        elif re.search(r'\b(cat|grep|sed|head)\b', rest) and visible:
            out.append(Action('search'))
    elif re.fullmatch(r'python[0-9.]*', name):
        if '-c' in text and len(text) > text.index('-c') + 1:
            out += python_actions(text[text.index('-c') + 1], cwd)
        elif '-m' in text:
            out.append(Action('run'))
        elif command.stdin is not None and not [x for x in text if x != '-' and not x.startswith('-')]:
            out += python_actions(command.stdin, cwd)
        else:
            script = next((locate(w, cwd) for w in args if not w.text.startswith('-')), None)
            out += python_actions(scripts[script], cwd) if script in scripts else [Action('run')]
    elif (name == 'sed' and any(re.match(r'-[nErsz]*i|--in-place', x) for x in text)) or \
         (name == 'perl' and any(re.match(r'-[0-9a-df-hj-z]*i', x) for x in text)):
        found, paths = in_place(name, args)
        extra = [scripts.get(posixpath.normpath(posixpath.join(cwd or HOME, m)), '')
                 for s in found for m in re.findall(r'(?:^|[\d/$])\s*r\s*(\S+)', s)]
        body = '\n'.join(filter(None, [new_text(found), *extra]))
        out += [Action('edit', locate(p, cwd), body, name) for p in paths] or [Action('edit', how=name)]
    elif name in READERS and visible and not command.writes:
        paths = files(name, args)
        if name in ('sed', 'awk') and not any(x in ('-e', '-f') for x in text):
            paths = paths[1:]
        elif name == 'sed':
            paths = in_place('sed', args)[1]
        for p in paths:
            out.append(Action('read' if locate(p, cwd) else 'search', locate(p, cwd)))
    elif name in GREPS and visible and not command.writes:
        paths = files('rg' if name == 'rg' else 'grep', args)
        paths = paths if '-e' in text else paths[1:]
        silent = any(re.match(r'-[a-zA-Z]*[qlLc]', x) and not x.startswith('--') for x in text)
        many = name == 'rg' or any(re.match(r'-[a-zA-Z]*[rR]|--recursive', x) and x[:2] != '--' or x == '--recursive' for x in text)
        exact = [locate(p, cwd) for p in paths]
        if silent or (command.piped and not paths):
            pass
        elif all(p and re.search(r'\.\w+$', p) for p in exact) and exact:
            out += [Action('grep', p) for p in exact]
        elif many or paths:
            out.append(Action('search'))
    elif name == 'git':
        while text and (text[0].startswith('-')):
            drop = 2 if text[0] in ('-C', '-c') else 1
            args, text = args[drop:], text[drop:]
        verb = text[0] if text else ''
        named = args[text.index('--') + 1:] if '--' in text else \
            [w for w in args[1:] if re.search(r'[/.]\w', w.text) and not w.text.startswith('-') and ':' not in w.text
             and '..' not in w.text]
        if verb == 'diff':
            if visible and not any(x in ('--stat', '--name-only', '--name-status', '--check', '--quiet') for x in text):
                out += [Action('diff', locate(p, cwd)) for p in named] or [Action('diff')]
        elif verb in ('checkout', 'restore', 'stash', 'reset', 'clean', 'revert'):
            if text[1:2] not in (['list'], ['show']):
                out += [Action('revert', locate(p, cwd)) for p in named] or [Action('revert')]
        elif verb == 'apply':
            body = command.stdin if command.stdin is not None else next(
                (scripts[locate(w, cwd)] for w in args[1:] if locate(w, cwd) in scripts), '')
            if not any(x in ('--check', '--stat') for x in text):
                out += patch_actions(body, HOME)
    elif name in ('patch', 'apply_patch', 'applypatch'):
        out += patch_actions(command.stdin or ' '.join(text), cwd)
    elif name in ('cp', 'mv', 'install'):
        paths = files(name, args)
        if len(paths) > 1:
            source, target = locate(paths[-2], cwd), locate(paths[-1], cwd)
            if target and source and not posixpath.splitext(target)[1]:
                target = posixpath.join(target, posixpath.basename(source))
            if source and target and re.fullmatch(re.escape(target) + r'(~|[._-]*(bak|back|orig|old|save)\w*)', source):
                out.append(Action('revert', target))  # put a backup back
            else:
                out.append(Action('edit', target, scripts.get(source, ''), 'copy'))
            if name == 'mv':
                out.append(Action('delete', source))
    elif name == 'rm':
        out += [Action('delete', locate(p, cwd)) for p in files(name, args)]
    elif name == 'tee':
        kind = 'edit' if '-a' in text else 'write'
        out += [Action(kind, locate(p, cwd), command.stdin or '', 'redirect') for p in files(name, args)]
    elif name == 'ed':
        out += [Action('edit', locate(p, cwd), command.stdin or '', 'ed') for p in files(name, args)[:1]]
    elif name not in QUIET and name not in FILTERS and name not in GREPS:
        out.append(Action('run'))

    for operator, target in command.writes:
        if target.text.startswith('/dev/'):
            continue
        body = command.stdin if command.stdin is not None else ' '.join(text) if name in ('echo', 'printf') else ''
        out.append(Action('edit' if operator == '>>' else 'write', locate(target, cwd), body, 'redirect'))
    return out, cwd


def read_command(text, scripts=None, cwd=HOME, depth=0):
    """Return the actions in order. scripts maps a path to text saved earlier in the session."""
    scripts = dict(scripts or {})
    try:
        commands = split(text)
    except Unclear:
        return [Action('unclear')]
    out = []
    for i, command in enumerate(commands):
        if command.stdin is None and command.source:
            command.stdin = scripts.get(locate(command.source, cwd))
        # The agent sees the output unless a later part of the pipe replaces it.
        visible = True
        for later in commands[i + 1:]:
            if not later.piped:
                break
            name = posixpath.basename(later.words[0].text) if later.words else ''
            visible &= name in FILTERS and not later.writes
        actions, cwd = simple_actions(command, visible, cwd, scripts, depth)
        for action in actions:
            if action.kind == 'write' and action.path and action.how == 'redirect':
                scripts[action.path] = action.text
        out += actions
    return out
