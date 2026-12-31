"""Follow each file edit to the agent's next look at that file."""
import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import groupby
from statistics import median

from shell import HOME, read_command

LOOKS = {'read', 'grep', 'diff'}
EDITS = {'edit', 'write'}
NEAR = (3, 10, 20)  # lines above and below the change


@dataclass
class Call:
    label: str
    start: str
    end: str
    actions: list
    code: int       # exit code, or None if the log has none
    output: str
    command: str = ''


@dataclass
class Unit:
    """One file changed by one call."""
    trace: str
    call: int
    model: str
    harness: str
    path: str
    how: str
    source: bool        # False for a file the agent made
    status: str = ''    # ok, failed or overlap
    look: str = ''      # same_call, next_call, later, edited_again, changed_elsewhere, never
    at: int = None      # position of the look
    kind: str = ''      # read, grep or diff
    alone: bool = False # the looking call did nothing else
    shows: bool = None  # True if it showed new text. None if the edit has no text to check
    lines: int = 0
    near: tuple = ()    # does a preview with this many lines around the edit hold the whole read?
    fixed: bool = False   # the call after the look changed the same file again


def result(text):
    """Return the exit code and output. The log has two formats."""
    try:
        data = json.loads(text or '')
    except ValueError:
        return None, text or ''
    if isinstance(data, list) and data and isinstance(data[0], dict):
        data = data[0].get('result')
    if not isinstance(data, dict):
        return None, str(data or '')
    return data.get('returncode'), str(data.get('output') or '')


def load(path):
    """Yield one trace at a time: names, then its calls in order."""
    with open(path) as file:
        rows = map(json.loads, file)
        for trace, group in groupby(rows, key=lambda r: r['trace']):
            group, scripts, calls = list(group), {}, []
            for r in group:
                command = ''
                if r['label'].startswith('shell:'):
                    try:
                        value = json.loads(r['args'] or '').get('command')
                        command = value if isinstance(value, str) else ''
                    except (ValueError, AttributeError):
                        pass
                code, output = result(r['result'])
                actions = read_command(command, scripts) if command else []
                for a in actions:
                    if a.kind == 'write' and a.path and a.how == 'redirect':
                        scripts[a.path] = a.text
                calls.append(Call(r['label'], r['start'], r['end'] or '', actions, code, output, command))
            first = group[0]
            yield dict(session=first['session'], trace=trace, model=first['model'], harness=first['harness']), calls


def flat(line):
    return re.sub(r'\s+', ' ', line).strip()


def clean(output):
    """Drop line numbers, and the removed lines in a diff."""
    diff = '+++ ' in output and '@@' in output
    lines = []
    for line in output.splitlines():
        if diff and line.startswith('-'):
            continue
        line = re.sub(r'^\s*\d+[\s:|-]', '', line)
        lines.append(flat(line[1:] if diff and line.startswith('+') else line))
    return lines


def fresh(text, before):
    """Return lines of new text that no earlier output held."""
    lines = {flat(x) for x in text.splitlines()}
    return [x for x in lines if len(re.findall(r'\w', x)) >= 5 and x not in before]


def name(path):
    return path[len(HOME) + 1:] if path.startswith(HOME + '/') else path


def look_at(call, path, after=0):
    """Return how a call shows a file, or an empty string."""
    for action in call.actions[after:]:
        if action.kind in LOOKS:
            if action.path == path or (action.kind == 'diff' and action.path is None and f'+++ b/{name(path)}' in call.output) \
                    or (action.kind == 'diff' and action.path and path.startswith(action.path + '/')):
                return action.kind
    return ''


def answered(call, kind):
    """True if the look worked. An empty grep also tells the agent something."""
    return call.code == 0 or bool(call.output.strip()) or (kind == 'grep' and call.code == 1)


def only(call, path):
    """True if the call looked at this file and did nothing else."""
    for action in call.actions:
        if action.kind not in LOOKS or (action.path or path) != path:
            return False
    return len(re.findall(r'^\+\+\+ b/', call.output, re.M)) < 2


def follow(meta, calls):
    units, made, known, before = [], set(), set(), ''
    # Any shared time makes the order unclear.
    overlap, latest = [], ''
    for i, call in enumerate(calls):
        overlap.append(not call.end or (i > 0 and call.start < latest) or
                       (i + 1 < len(calls) and calls[i + 1].start < call.end))
        latest = max(latest, call.end or call.start)
    for i, call in enumerate(calls):
        done = {}
        for j, action in enumerate(call.actions):
            if action.kind in EDITS and action.path:
                if action.path not in known | made and (action.kind == 'write' or action.how in ('copy', 'redirect')):
                    made.add(action.path)
                done[action.path] = (j, action.how, done.get(action.path, (0, '', ''))[2] + '\n' + action.text)
        for path, (j, how, text) in done.items():
            unit = Unit(meta['trace'], i, meta['model'], meta['harness'], path, how,
                        source=path.startswith(HOME + '/') and path not in made)
            unit.status = 'overlap' if overlap[i] else 'ok' if call.code == 0 else 'failed'
            units.append(unit)
            if unit.status == 'ok':
                find_look(unit, calls, j, fresh(text, before), overlap)
        for action in call.actions:
            if action.path and (action.kind in EDITS or (call.code == 0 and action.kind in LOOKS | {'script_read'})):
                known.add(action.path)
        before += '\n'.join(clean(call.output)) + '\n'
    return units


def find_look(unit, calls, position, texts, overlap):
    unit.look = 'never'
    for k in range(unit.call, len(calls)):
        call, after = calls[k], position + 1 if k == unit.call else 0
        kind = look_at(call, unit.path, after)
        if kind and k > unit.call:
            # A look after another edit in the same call checks that edit, not this one.
            first = next(j for j, a in enumerate(call.actions) if a.kind == kind)
            if any(a.kind in EDITS and a.path == unit.path for a in call.actions[:first]):
                kind = ''
        if kind and answered(call, kind):
            unit.look = 'same_call' if k == unit.call else 'next_call' if k == unit.call + 1 else 'later'
            unit.at, unit.kind, unit.alone = k, kind, k > unit.call and only(call, unit.path) and not overlap[k]
            unit.fixed = k + 1 < len(calls) and any(a.path == unit.path and a.kind in EDITS | {'revert'}
                                                    for a in calls[k + 1].actions)
            shown = clean(call.output)
            unit.lines = len(shown)
            hits = [i for i, line in enumerate(shown) if any(t in line for t in texts)]
            unit.shows = bool(hits) if texts else None
            if hits and kind == 'read':
                unit.near = tuple(hits[0] <= n and len(shown) - 1 - hits[-1] <= n and
                                  all(b - a <= 2 * n + 1 for a, b in zip(hits, hits[1:])) for n in NEAR)
            return
        for action in call.actions[after:]:
            if action.path == unit.path and action.kind in EDITS:
                unit.look = 'edited_again'
                return
            if action.kind in ('revert', 'delete') and action.path in (None, unit.path):
                unit.look = 'undone'
                return


def candidate(unit):
    """A separate call, right after a good edit, that only looks at that file."""
    return unit.source and unit.look == 'next_call' and unit.alone


def pattern_windows(calls):
    """Join back-to-back calls of one kind, then find each read, change, read. Same rule as the first study."""
    groups = [(label, [i for i, _ in g]) for label, g in groupby(enumerate(calls), key=lambda x: x[1].label)]
    return [groups[i:i + 3] for i in range(len(groups) - 2)
            if [g[0] for g in groups[i:i + 3]] == ['shell:read', 'shell:change', 'shell:read']]


def old_pattern(calls, units):
    """Explain each read, change, read window. Return None if there is none."""
    windows = pattern_windows(calls)
    if not windows:
        return None
    by_call = defaultdict(list)
    for unit in units:
        by_call[unit.call].append(unit)
    found = set()
    for (_, first), (_, middle), (_, last) in windows:
        changed = [u for i in middle for u in by_call[i]]
        good = [u for u in changed if u.status == 'ok']
        for u in good:
            if any(kind and answered(calls[k], kind) for k in last for kind in [look_at(calls[k], u.path)]):
                if not u.source:
                    found.add('made_file')
                else:
                    found.add('same_file_new_text' if u.at in last and u.shows else 'same_file')
                    if any(look_at(calls[k], u.path) for k in first):
                        found.add('same_file_before_and_after')
        actions = [a for i in middle for a in calls[i].actions]
        if any(a.kind == 'unclear' or (a.kind in EDITS and not a.path) for a in actions) or \
                any(u.status == 'overlap' for u in changed):
            found.add('unclear')
        elif any(u.source for u in good):
            later = [a for k in last for a in calls[k].actions]
            found.add('unclear' if any(a.kind in ('search', 'unclear') for a in later) else 'other_file')
        elif good:
            found.add('made_file_not_read')
        elif changed:
            found.add('failed_edit')
        else:
            found.add('no_edit')
    return found


PATTERN = [
    ('same_file_new_text', 'Read a changed project file again and saw new text'),
    ('same_file', 'Read a changed project file again, new text not confirmed'),
    ('unclear', 'Unclear which file was changed or read'),
    ('other_file', 'Changed a project file, then read other files'),
    ('made_file', 'Read only a file the agent had made'),
    ('made_file_not_read', 'Changed only files the agent had made, then read other files'),
    ('failed_edit', 'The change reported an error'),
    ('no_edit', 'No file edit, such as a delete or a git command'),
]


def audit(traces):
    sessions, units, kept = defaultdict(lambda: dict(traces_seen=[], calls=0, actions=Counter(), found=None, units=[])), [], {}
    for meta, calls in traces:
        mine = follow(meta, calls)
        units += mine
        s = sessions[meta['session']]
        s.update(model=meta['model'], harness=meta['harness'])
        s['traces_seen'].append(meta['trace'])
        s['calls'] += len(calls)
        s['units'] += mine
        s['actions'].update(a.kind if a.path or a.kind not in EDITS else 'edit_unknown_file'
                            for c in calls for a in c.actions)
        found = old_pattern(calls, mine)
        if found is not None:
            s['found'] = (s['found'] or set()) | found
        kept[meta['trace']] = calls
    return dict(sessions), units, kept


def reports(sessions, units):
    out = {}
    pattern = [s for s in sessions.values() if s['found'] is not None]
    left, rows = list(pattern), [('group', 'sessions', 'meaning')]
    for key, meaning in PATTERN:
        rows.append((key, sum(key in s['found'] for s in left), meaning))
        left = [s for s in left if key not in s['found']]
    assert not left
    rows.append(('total', len(pattern), 'Sessions with the read, change, read pattern'))
    rows.append(('same_file_before_and_after', sum('same_file_before_and_after' in s['found'] for s in pattern),
                 'Overlaps the first two groups: also read the file before the change'))
    out['pattern'] = rows

    source = [u for u in units if u.source]
    good = [u for u in source if u.status == 'ok']
    looks = [u for u in good if candidate(u)]
    sure = [u for u in looks if u.shows]
    whole = [u for u in sure if u.kind == 'read']
    distinct = lambda us: len({(u.trace, u.at) for u in us})
    owner = {id(u): k for k, s in sessions.items() for u in s['units']}
    people = lambda us: len({owner[id(u)] for u in us})
    out['edits'] = [('measure', 'edits', 'sessions')] + [(k, len(us), people(us)) for k, us in [
        ('all_edits_with_a_known_file', units),
        ('edits_to_files_the_agent_made', [u for u in units if not u.source]),
        ('edits_to_project_files', source),
        ('reported_an_error', [u for u in source if u.status == 'failed']),
        ('overlapping_calls', [u for u in source if u.status == 'overlap']),
        ('worked', good),
        *((f'worked:{x}', [u for u in good if u.look == x]) for x in
          ('same_call', 'next_call', 'later', 'edited_again', 'undone', 'never')),
        ('next_call_only_looked_at_that_file', looks),
        ('next_call_only_looked_and_new_text_seen', sure),
        ('next_call_only_looked_and_new_text_missing', [u for u in looks if u.shows is False]),
        ('next_call_only_looked_and_nothing_to_compare', [u for u in looks if u.shows is None]),
    ]]
    calls = sum(s['calls'] for s in sessions.values())
    out['preview'] = [('measure', 'value'), ('sessions', len(sessions)), ('tool_calls', calls),
                      ('edit_actions_with_unknown_file', sum(s['actions']['edit_unknown_file'] for s in sessions.values())),
                      ('commands_we_could_not_read', sum(s['actions']['unclear'] for s in sessions.values())),
                      ('calls_that_only_looked_at_the_edited_file', distinct(looks)), ('of_these_new_text_seen', distinct(sure)),
                      *((f'seen_with_{k}', distinct([u for u in sure if u.kind == k])) for k in ('read', 'grep', 'diff')),
                      ('looks_followed_by_another_change', distinct([u for u in looks if u.fixed])),
                      ('looks_with_new_text_followed_by_another_change', distinct([u for u in sure if u.fixed])),
                      ('median_lines_read', median([u.lines for u in whole]) if whole else 0),
                      *((f'reads_a_{n}_line_preview_would_cover', sum(u.near[i] for u in whole)) for i, n in enumerate(NEAR))]
    rows = [('model', 'agent', 'sessions', 'worked_edits', 'same_call', 'next_call', 'later', 'edited_again', 'undone',
             'never', 'next_call_only_looked', 'new_text_seen')]
    for key in sorted({(s['model'], s['harness']) for s in sessions.values()}):
        us = [u for u in good if (u.model, u.harness) == key]
        n = sum((s['model'], s['harness']) == key for s in sessions.values())
        if n < 20:
            continue
        c = Counter(u.look for u in us)
        rows.append((*key, n, len(us), *(c[x] for x in rows[0][4:10]), sum(map(candidate, us)),
                     sum(candidate(u) and bool(u.shows) for u in us)))
    out['models'] = rows
    rows = [('method', 'edits', 'worked', 'next_call_only_looked', 'new_text_seen')]
    for how in sorted({u.how for u in source}):
        us = [u for u in source if u.how == how]
        rows.append((how, len(us), sum(u.status == 'ok' for u in us), sum(map(candidate, us)),
                     sum(candidate(u) and bool(u.shows) for u in us)))
    out['methods'] = rows
    return out
