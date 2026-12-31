"""Print a private sample to check by hand. Never publish its output."""
import argparse
import hashlib
from collections import defaultdict
from pathlib import Path

from audit import PATTERN, audit, candidate, load, pattern_windows

ROOT = Path(__file__).resolve().parents[3]


def rank(draw, *key):
    """Give a fixed order that does not depend on the results."""
    return hashlib.sha256((f'edit-audit-{draw}|' + '|'.join(map(str, key))).encode()).hexdigest()


def pick(sessions, units, draw):
    """Two edits from each model and agent program, then three sessions from each pattern group."""
    groups = defaultdict(list)
    for u in units:
        if u.source and u.status == 'ok':
            groups[u.model, u.harness, not candidate(u)].append(u)
    sizes = defaultdict(int)
    for s in sessions.values():
        sizes[s['model'], s['harness']] += 1
    edits = [min(groups[g], key=lambda u: rank(draw, u.trace, u.call, u.path)) for g in sorted(groups) if sizes[g[:2]] >= 20]
    by_group = defaultdict(list)
    for key, s in sessions.items():
        if s['found'] is not None:
            by_group[next(k for k, _ in PATTERN if k in s['found'])].append(key)
    return edits, [(k, key) for k, _ in PATTERN for key in sorted(by_group[k], key=lambda x: rank(draw, x))[:3]]


def cut(text, size):
    return text if len(text) <= size else text[:size // 2] + '\n   [...]\n' + text[-size // 2:]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, default=ROOT / '.local/edit-audit')
    parser.add_argument('--draw', type=int, default=2, help='1 gave the cases we used to fix the rules')
    args = parser.parse_args()
    sessions, units, calls = audit(load(args.work / 'calls.jsonl'))
    edits, windows = pick(sessions, units, args.draw)
    with (args.work / f'sample-{args.draw}.txt').open('w') as file:
        for n, u in enumerate(edits, 1):
            print(f'\n######## E{n} {u.model} {u.harness} {u.path} how={u.how} look={u.look} kind={u.kind} alone={u.alone} '
                  f'shows={u.shows} near={u.near}', file=file)
            end = u.at if u.at is not None else min(u.call + 3, len(calls[u.trace]) - 1)
            for i in sorted({u.call, *range(u.call + 1, min(end, u.call + 6)), end}):
                c = calls[u.trace][i]
                size = 900 if i in (u.call, end) else 300
                print(f'--- call +{i - u.call} exit={c.code}\n{cut(c.command, size)}\n>>>\n{cut(c.output, size if i == end else 200)}', file=file)
            # List every later call that names the file, to check a missing or late look.
            for i, c in enumerate(calls[u.trace][u.call + 1:], u.call + 1):
                if u.look != 'next_call' and Path(u.path).name in c.command + c.output:
                    print(f'   later +{i - u.call} exit={c.code} {cut(c.command, 200)!r}', file=file)
        for n, (group, key) in enumerate(windows, 1):
            print(f'\n######## P{n} rule={group} also={sorted(sessions[key]["found"])}', file=file)
            for t in sorted(sessions[key]['traces_seen']):
                shown = {i for window in pattern_windows(calls[t]) for _, group in window for i in group}
                for i in sorted(shown):
                    c = calls[t][i]
                    print(f'{i} {c.label[6:]} exit={c.code} {cut(c.command, 170)!r}', file=file)
    print(f'{len(edits)} edits and {len(windows)} sessions are in {args.work / f"sample-{args.draw}.txt"}')
