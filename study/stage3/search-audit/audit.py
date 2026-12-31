"""Decide what an agent could see when it repeated a search.

Tool steps carry filled-in times, so time order cannot link a call to a decision.
A decision is one model response. We link each call to the response that asked for it,
then look only at the prompt recorded on that same response. Later data is never read
to decide what was visible.
"""
import ast
import json
import re

# A wrapped log can break a line inside an escape such as \\u2019.
ESCAPE = re.compile(r'\\+\n?(?:u(?:\n?[0-9a-fA-F]){4}|[nrtbf])')
OTHER = re.compile(r'[^A-Za-z0-9]+')


def canon(text):
    """Letters and digits only. Logs wrap lines and nest JSON, so spacing and quotes differ."""
    return OTHER.sub('', ESCAPE.sub(' ', text or ''))


def short(tool):
    return re.sub(r'^mcp__.+?__', '', tool or '')


def load(text):
    try:
        return json.loads(text or '')
    except ValueError:
        return None


def key(tool, args):
    """Exact tool and arguments, ignoring only JSON key order."""
    return short(tool), json.dumps(args, sort_keys=True, ensure_ascii=False)


def loose(tool, args):
    """The same request after a log wrapped its lines. Used only to link calls to decisions."""
    values = sorted(args.items()) if isinstance(args, dict) else [('', args)]
    return short(tool), ''.join(f'{k}={re.sub(chr(92) + "s+", "", str(v))};' for k, v in values)


def code_calls(text, tools=('search', 'get_document')):
    """List (tool, args) in the order a smolagents code block would run them."""
    text = text or ''
    found = None
    # The model may write text first. The last object holding "code" is the one that ran.
    for match in reversed(list(re.finditer(r'\{', text))):
        body = text[match.start():]
        if '"code"' not in body[:20000]:
            continue
        for candidate in (body.replace('\n', ' '), body.replace("\\'", "'").replace('\n', ' '),
                          body.replace("\\'", "'").replace('\\\\', '\\').replace('\n', ' ')):
            try:
                value, _ = json.JSONDecoder(strict=False).raw_decode(candidate)
            except ValueError:
                continue
            if isinstance(value, dict) and isinstance(value.get('code'), str):
                found = value['code']
                break
        if found is not None:
            break
    if found is None:
        return []
    try:
        tree = ast.parse(found)
    except SyntaxError:
        return []
    names, calls = {}, []
    first = {'search': 'query', 'get_document': 'docid'}

    def value(node):
        try:
            return ast.literal_eval(node)
        except (ValueError, TypeError, SyntaxError):
            return names.get(node.id) if isinstance(node, ast.Name) else None

    def visit(node):
        if isinstance(node, ast.For):
            items = value(node.iter)
            if isinstance(items, (list, tuple)) and isinstance(node.target, ast.Name) and len(items) <= 50:
                for item in items:
                    names[node.target.id] = item
                    for child in node.body:
                        visit(child)
                return
        if isinstance(node, (ast.FunctionDef, ast.Lambda)):
            return
        for child in ast.iter_child_nodes(node):
            visit(child)
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            names[node.targets[0].id] = value(node.value)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in tools:
            args = {k.arg: value(k.value) for k in node.keywords}
            if node.args:
                args[first[node.func.id]] = value(node.args[0])
            calls.append((node.func.id, args))

    visit(tree)
    return calls


def requests(output, harness):
    """List (call id, tool, args) that one response asked for."""
    found = []
    for message in load(output) or []:
        parts = message.get('parts') or []
        if harness == 'smolagents_code':
            text = ''.join(p.get('content') or '' for p in parts if p.get('type') == 'text')
            found += [(None, tool, args) for tool, args in code_calls(text)]
            continue
        calls = [p for p in parts if p.get('type') == 'tool_call']
        for i, part in enumerate(calls):
            args = part.get('arguments')
            if isinstance(args, str):
                args = load(args) or args
            # Some logs list the first call twice, once under a made-up ID.
            if str(part.get('id') or '').startswith('synthetic_') and i + 1 < len(calls) \
                    and calls[i + 1].get('arguments') == part.get('arguments'):
                continue
            found.append((part.get('id'), part.get('name'), args))
    return found


def align(calls, asked):
    """Return the possible decisions for each call.

    `calls` is a list of keys in run order. `asked` is a list of (key, decision).
    We keep every position that belongs to some longest in-order match. One decision
    means a certain link. Several mean the log cannot tell. None means no link.
    """
    n, m = len(calls), len(asked)
    before = [[0] * (m + 1) for _ in range(n + 1)]
    after = [[0] * (m + 1) for _ in range(n + 1)]
    for i in range(n):
        for j in range(m):
            before[i + 1][j + 1] = before[i][j] + 1 if calls[i] == asked[j][0] \
                else max(before[i][j + 1], before[i + 1][j])
    for i in reversed(range(n)):
        for j in reversed(range(m)):
            after[i][j] = after[i + 1][j + 1] + 1 if calls[i] == asked[j][0] \
                else max(after[i + 1][j], after[i][j + 1])
    best = before[n][m]
    return [sorted({asked[j][1] for j in range(m) if calls[i] == asked[j][0]
                    and before[i][j] + 1 + after[i + 1][j + 1] == best}) for i in range(n)]


def message_text(message):
    """All text of one prompt message, without the call IDs."""
    out = []
    for part in message.get('parts') or []:
        for name in ('content', 'result', 'response'):
            value = part.get(name)
            if value:
                out.append(value if isinstance(value, str) else json.dumps(value))
    return '\n'.join(out)


def unwrap(result):
    """Some programs store the answer beside the call ID. Keep only the answer."""
    value = load(result)
    if isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict) and 'invoking_actions' in value[0]:
        answer = value[0].get('result')
        return answer if isinstance(answer, str) else json.dumps(answer)
    return result


def documents(result):
    """One comparable string per search hit. An error or an empty list has none."""
    value = result
    for _ in range(4):
        if isinstance(value, str):
            value = load(value)
        elif isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict) and 'text' in value[0]:
            value = value[0]['text']
        else:
            break
    if not isinstance(value, list):
        return []
    return [canon(str(d.get('snippet'))) for d in value if isinstance(d, dict) and d.get('docid') and d.get('snippet')]


def visible(prompt, result):
    """Is the whole earlier result, part of it, or none of it in the prompt?

    `prompt` is a list of canonical message texts. `result` is the raw earlier result.
    """
    whole = canon(result)
    if whole and any(whole in text for text in prompt):
        return 'full'
    docs = [d for d in documents(result) if d]
    seen = sum(any(d in text for text in prompt) for d in docs)
    if docs and seen == len(docs):
        return 'all_documents'
    return 'part' if seen else 'none'
