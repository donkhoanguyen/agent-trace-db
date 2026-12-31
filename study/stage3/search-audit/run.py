"""Audit repeated BrowseCompPlus searches in the public Exgentic files. Write totals only."""
import argparse
import collections
import csv
import json
import random
import re
import statistics
import subprocess
import tempfile
from pathlib import Path

import audit

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
FLOWS = ROOT / 'study/workflows'
SEED = 20261231
ORDER = ['none', 'part', 'all_documents', 'full']


class Store:
    def __init__(self, binary, path):
        self.command = [binary, 'local', '--max_threads=1', '--max_parsing_threads=1', '--max_memory_usage=5000000000',
                        '--path', str(path)]

    def run(self, sql, *options, output=None):
        with open(output or '/dev/null', 'wb') as file:
            subprocess.run([*self.command, *options], input=sql.encode(), stdout=file, check=True)

    def rows(self, sql, *options):
        command = [*self.command, *options, '--query', sql + ' FORMAT JSONEachRow']
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
            for line in process.stdout:
                yield json.loads(line)
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, command[:2])


def prepare(store, work, files):
    """Load the source rows, then apply the unchanged first-study rules to them."""
    store.run((HERE / 'extract.sql').read_text(), f'--param_files={files}', '--max_block_size=10')
    for name in ['calls', 'sessions']:
        store.run((FLOWS / f'{name}.sql').read_text(), '--param_table=spans_trace', output=f'{work}/{name}.native')
    store.run((FLOWS / 'prepare.sql').read_text(), f'--param_dir={work}')


def traces(store):
    """Yield (trace, tool rows, chat rows) without the large prompts."""
    group, name = [], None
    sql = """SELECT session_id, harness, session_success, trace_id, span_id, operation, model, tool, call_id,
                    status_code, tool_arguments, tool_result, output_messages, input_tokens,
                    length(ifNull(input_messages, '')) AS prompt_length
             FROM tracedb.spans_trace
             WHERE operation IN ('chat', 'execute_tool') AND ifNull(actor_role, '') = ''
             ORDER BY trace_id, start_time, span_id"""
    for row in store.rows(sql):
        if row['trace_id'] != name:
            if group:
                yield name, *split(group)
            group, name = [], row['trace_id']
        group.append(row)
    if group:
        yield name, *split(group)


def split(rows):
    return [r for r in rows if r['operation'] == 'execute_tool'], [r for r in rows if r['operation'] == 'chat']


def link(calls, chats, harness):
    """Fill each call's real arguments and its possible decisions. Return link checks."""
    asked = []
    for number, chat in enumerate(chats):
        for call_id, tool, args in audit.requests(chat['output_messages'], harness):
            asked.append((audit.loose(tool, args), number, call_id, args))
    by_id = {}
    for _, number, call_id, args in asked:
        if call_id:
            by_id.setdefault(call_id, []).append((number, args))
    keys = []
    for call in calls:
        call['args'] = audit.load(call['tool_arguments'])
        call['tool_result'] = audit.unwrap(call['tool_result'])
        known = by_id.get(call['call_id'], [])
        call['by_id'] = sorted({n for n, _ in known})
        call['recovered'] = False
        if not call['args'] and known:
            call['args'] = known[0][1]
            call['recovered'] = bool(call['args'])
        call['lost'] = not call['args']
        keys.append(audit.loose(call['tool'], call['args']) if call['args'] else ('lost', call['span_id']))
    tools = {'search', 'get_document'}
    pairs = [(k, n) for k, n, _, _ in asked if k[0] in tools]
    by_order = audit.align(keys, pairs)
    checks = collections.Counter()
    for call, order in zip(calls, by_order):
        call['by_order'], call['decisions'] = order, call['by_id'] or order
        if call['by_id'] and audit.short(call['tool']) in tools and call['args']:
            # Programs with IDs tell us how often the order method is right.
            checks['one_wrong' if len(order) == 1 and order != call['by_id'] else
                   'one_right' if len(order) == 1 else 'several' if order else 'none'] += 1
    return checks


def find_repeats(store):
    """Find each repeated search. Keep traces that have one."""
    flagged = {}
    for row in store.rows("""SELECT s.span_id AS span_id, r.reason AS reason FROM repeats AS r
                             INNER JOIN steps AS s ON s.trace_id = r.trace_id AND s.pos = r.pos
                             WHERE r.tool_label = 'search'"""):
        flagged[row['span_id']] = row['reason']
    kept, checks, totals = {}, collections.Counter(), collections.Counter()
    queries = collections.defaultdict(list)
    for name, calls, chats in traces(store):
        if not calls:
            continue
        harness = calls[0]['harness']
        checks += link(calls, chats, harness)
        seen, repeats = {}, []
        for position, call in enumerate(calls):
            call['position'] = position
            if audit.short(call['tool']) != 'search':
                continue
            totals['searches'] += 1
            totals['lost_arguments'] += call['tool_arguments'] == '{}'
            totals['recovered_arguments'] += call['recovered']
            call['old_reason'] = flagged.get(call['span_id'])
            if call['lost']:
                totals['unknown_arguments'] += 1
                if call['old_reason']:
                    repeats.append((call, []))
                continue
            same = seen.setdefault(audit.key(call['tool'], call['args']), [])
            if same:
                repeats.append((call, list(same)))
                if call['by_id']:
                    checks['repeats_right' if call['by_order'] == call['by_id'] else 'repeats_not_right'] += 1
            elif call['old_reason']:
                repeats.append((call, []))
            same.append(call)
            hits = audit.documents(call['tool_result'])
            if hits:
                queries[audit.key(call['tool'], call['args'])].append(tuple(hits))
                totals['searches_with_documents'] += 1
        if repeats:
            models = collections.Counter(c['model'] for c in chats if c['model'])
            kept[name] = dict(calls=calls, chats=chats, repeats=repeats, harness=harness,
                              model=models.most_common(1)[0][0] if models else '(missing)')
    many = collections.Counter()
    for (_, args), results in queries.items():
        if len(results) > 1:
            many['same_documents' if len(set(results)) == 1 else 'different_documents'] += 1
    return kept, checks, totals, many


def task_of(prompt):
    """The question is shared by runs of the same task. Use it to group them, never to report."""
    text = ' '.join(audit.message_text(m) for m in prompt[:3])
    match = re.search(r'Question:(.*?)Note:', text, re.S)
    return audit.canon(match[1]) if match else None


def inspect(store, kept):
    """Read each prompt once and judge the decision that asked for the repeat."""
    out = []
    for name, trace in kept.items():
        cache = {}
        prompts, texts = [], []
        for row in store.rows("""SELECT input_messages FROM tracedb.spans_trace
                                 WHERE trace_id = {t:String} AND operation = 'chat' AND ifNull(actor_role, '') = ''
                                 ORDER BY start_time, span_id""", f'--param_t={name}'):
            messages = audit.load(row['input_messages']) or []
            if not texts:
                task = task_of(messages)
            prompt = []
            for message in messages:
                raw = audit.message_text(message)
                if raw not in cache:
                    cache[raw] = audit.canon(raw)
                prompt.append(cache[raw])
                # Some tool steps lost their result. The next prompt still has it.
                for part in message.get('parts') or []:
                    if part.get('type') == 'tool_call_response' and part.get('result'):
                        for call in trace['calls']:
                            if call['call_id'] == part.get('id') and not call['tool_result']:
                                call['tool_result'] = audit.unwrap(
                                    part['result'] if isinstance(part['result'], str) else json.dumps(part['result']))
                                call['result_recovered'] = True
            prompts.append(prompt)
            texts.append(messages)
        assert len(prompts) == len(trace['chats'])
        trace['task'] = task or name
        for call, earlier in trace['repeats']:
            out.append(judge(name, trace, prompts, call, earlier))
        trace['output'] = [c['output_messages'] for c in trace['chats']]
        trace['asked'] = [audit.requests(c['output_messages'], trace['harness']) for c in trace['chats']]
        trace['chats'] = [dict(input_tokens=c['input_tokens'], prompt_length=c['prompt_length']) for c in trace['chats']]
    return out


def judge(name, trace, prompts, call, earlier):
    row = dict(trace=name, session=call['session_id'], task=trace['task'], harness=trace['harness'],
               model=trace['model'], span=call['span_id'], old_reason=call['old_reason'] or 'not_flagged',
               recovered=call['recovered'], decisions=call['decisions'], call=call, earlier=earlier)
    if not earlier:
        row |= dict(sight='not_a_repeat' if not call['lost'] else 'arguments_lost', outcome='not_a_repeat')
        return row
    last = earlier[-1]
    row['calls_between'] = call['position'] - last['position'] - 1
    between = trace['calls'][last['position'] + 1:call['position']]
    row['searches_between'] = sum(audit.short(c['tool']) == 'search' for c in between)
    row['documents_between'] = sum(audit.short(c['tool']) == 'get_document' for c in between)

    # What happened, seen afterwards. This never feeds the visibility test.
    a, b = audit.documents(last['tool_result']), audit.documents(call['tool_result'])
    row['outcome'] = ('missing' if not call['tool_result'] or not last['tool_result'] else
                      'earlier_failed_or_empty' if not a else
                      'repeat_failed_or_empty' if not b else
                      'same' if audit.canon(last['tool_result']) == audit.canon(call['tool_result']) else
                      'same_documents' if a == b else 'different')

    # What the agent could see. Only prompts of possible decisions, only earlier results.
    if not call['decisions']:
        row['sight'] = 'no_link'
        return row
    answers, usable = set(), []
    for number in call['decisions']:
        # A twin asked for in the same response had no result yet.
        past = [e for e in earlier if not e['decisions'] or e['decisions'][0] < number]
        usable = [e for e in past if audit.documents(e['tool_result'])]
        found = [audit.visible(prompts[number], e['tool_result']) for e in usable]
        answers.add(max(found, key=ORDER.index) if found else 'earlier_failed' if past else 'same_response')
    row['sight'] = answers.pop() if len(answers) == 1 else 'link_unclear'
    number = min(call['decisions'])
    row['decision'] = number
    if last['decisions']:
        row['decisions_between'] = number - max(last['decisions'])
    if row['sight'] == 'full':
        shown = audit.canon(usable[-1]['tool_result'])
        prompt = prompts[number]
        copies = sum(text.count(shown) for text in prompt)
        row['copies_seen'] = copies
        # More copies than earlier calls would mean the recorded prompt holds later data.
        row['leak'] = copies > len(earlier)
        place = max((i for i, text in enumerate(prompt) if shown in text), default=None)
        if place is not None:
            row['text_after'] = sum(map(len, prompt[place + 1:]))
        # Text added by the repeat: assume it stays in every later prompt, and also count what we see.
        length = len(audit.canon(call['tool_result']))
        row['later'] = len(prompts) - number - 1
        shares, seen = [], []
        own = audit.canon(call['tool_result'])
        for index in range(number + 1, len(prompts)):
            size = sum(map(len, prompts[index]))
            if not size:
                continue
            raw = trace['chats'][index]['prompt_length']
            shares.append(raw * min(1, length / size))
            extra = max(0, sum(t.count(own) for t in prompts[index]) - copies) if own else 0
            seen.append(raw * min(1, length / size) if extra else 0)
        row['added_limit'], row['added_seen'] = sum(shares), sum(seen)
        row['prompt_size'] = sum(map(len, prompt))
    return row


def interval(rows, test, group='task', rounds=2000):
    """95% range for a share, drawing whole tasks again because rows in a task are related."""
    groups = collections.defaultdict(lambda: [0, 0])
    for row in rows:
        groups[row[group]][0] += bool(test(row))
        groups[row[group]][1] += 1
    values, rng = list(groups.values()), random.Random(SEED)
    shares = []
    for _ in range(rounds):
        draw = rng.choices(values, k=len(values))
        shares.append(sum(v[0] for v in draw) / sum(v[1] for v in draw))
    shares.sort()
    return round(100 * shares[int(.025 * rounds)], 1), round(100 * shares[int(.975 * rounds) - 1], 1)


def table(path, header, rows):
    with open(path, 'w', newline='') as file:
        writer = csv.writer(file, delimiter='\t', lineterminator='\n')
        writer.writerow(header)
        writer.writerows(rows)


def percent(a, b):
    return round(100 * a / b, 1) if b else ''




def report(out, rows, kept, checks, totals, many, store):
    old = [r for r in rows if r['old_reason'] == 'same_result_no_change']
    real = [r for r in rows if r['earlier']]
    sessions = lambda some: len({r['session'] for r in some})
    tasks = lambda some: len({r['task'] for r in some})

    # Every search the first study called a repeat, plus the ones it missed.
    lines = []
    for reason in sorted({r['old_reason'] for r in rows}):
        for kind, test in [('exact_repeat', lambda r: r['earlier']),
                           ('not_a_repeat', lambda r: r['sight'] == 'not_a_repeat'),
                           ('arguments_lost', lambda r: r['sight'] == 'arguments_lost')]:
            some = [r for r in rows if r['old_reason'] == reason and test(r)]
            if some:
                lines.append([reason, kind, len(some), sessions(some)])
    table(out / 'reconcile.tsv', ['first_study_reason', 'after_recovering_arguments', 'calls', 'sessions'], lines)

    lines = []
    for scope, some in [('first_study_679', old), ('all_exact_repeats', real)]:
        for sight in sorted({r['sight'] for r in some}):
            part = [r for r in some if r['sight'] == sight]
            low, high = interval(some, lambda r: r['sight'] == sight)
            lines.append([scope, sight, len(part), sessions(part), percent(len(part), len(some)), low, high])
    table(out / 'visibility.tsv', ['scope', 'earlier_result_in_prompt', 'calls', 'sessions', 'percent', 'low_95', 'high_95'], lines)

    lines = []
    for (harness, model), part in sorted(groupby(real, lambda r: (r['harness'], r['model'])).items()):
        seen = [r for r in part if r['sight'] == 'full']
        lines.append([harness, model, len(part), sessions(part), sum(r['old_reason'] == 'same_result_no_change' for r in part),
                      len(seen), sum(r['sight'] == 'same_response' for r in part),
                      sum(r['outcome'] == 'same' for r in seen)])
    table(out / 'programs.tsv', ['agent_program', 'model', 'exact_repeats', 'sessions', 'in_first_study_679',
                                 'earlier_result_visible', 'same_response', 'visible_and_same_result'], lines)

    lines = []
    for (sight, outcome), part in sorted(groupby(real, lambda r: (r['sight'], r['outcome'])).items()):
        lines.append([sight, outcome, len(part), sessions(part)])
    table(out / 'outcomes.tsv', ['earlier_result_in_prompt', 'repeat_result', 'calls', 'sessions'], lines)

    lines = []
    seen_old = [r for r in old if r['sight'] == 'full']
    for field, bands in [('calls_between', [(0, 0), (1, 5), (6, 20), (21, 10**9)]),
                         ('documents_between', [(0, 0), (1, 10**9)]),
                         ('decisions_between', [(0, 0), (1, 1), (2, 3), (4, 10), (11, 10**9)])]:
        for low, high in bands:
            pick = lambda some: sum(field in r and low <= r[field] <= high for r in some)
            lines.append([field, f'{low}' if low == high else f'{low}+' if high == 10**9 else f'{low}-{high}',
                          pick(old), pick(seen_old)])
    table(out / 'between.tsv', ['measure', 'range', 'first_study_679', 'earlier_result_visible'], lines)

    # Size of the proposed change. It fires when the earlier result is wholly visible.
    fires = [r for r in real if r['sight'] == 'full']
    only = []
    per_decision = collections.defaultdict(set)
    for r in fires:
        if len(r['decisions']) == 1:
            per_decision[(r['trace'], r['decision'])].add(r['span'])
    for (name, number), some in per_decision.items():
        if len(kept[name]['asked'][number]) == len(some):
            only.append((name, number))
    # A model request with no recorded answer made no decision, so leave its prompt out of the base.
    all_prompt = next(store.rows("""SELECT sum(length(ifNull(input_messages, ''))) AS size, count() AS decisions,
            sumIf(length(ifNull(input_messages, '')), model LIKE 'gemini%') AS gemini
        FROM tracedb.spans_trace
        WHERE operation = 'chat' AND ifNull(actor_role, '') = '' AND ifNull(output_messages, '') != ''"""))
    size, decisions, gemini = (int(all_prompt[k]) for k in ('size', 'decisions', 'gemini'))
    whole_size = sum(int(kept[name]['chats'][number]['prompt_length']) for name, number in only)
    affected = {r['trace'] for r in fires}
    affected_size = sum(int(c['prompt_length']) for t in affected for c in kept[t]['chats'])
    limit, seen = sum(r['added_limit'] for r in fires), sum(r['added_seen'] for r in fires)
    in_gemini = sum(r['added_limit'] for r in fires if r['model'].startswith('gemini'))
    table(out / 'bound.tsv', ['measure', 'value'], [
        ['searches', totals['searches']],
        ['searches_where_rule_fires', len(fires)],
        ['percent_of_searches', round(100 * len(fires) / totals['searches'], 2)],
        ['sessions_where_rule_fires', sessions(fires)],
        ['tasks_where_rule_fires', tasks(fires)],
        ['repeat_returned_same_result', sum(r['outcome'] == 'same' for r in fires)],
        ['repeat_returned_different_result', sum(r['outcome'] in ('different', 'same_documents') for r in fires)],
        ['repeat_result_missing', sum(r['outcome'] == 'missing' for r in fires)],
        ['decisions_with_an_answer', decisions],
        ['decisions_asking_only_for_visible_repeats', len(only)],
        ['prompt_characters', size],
        ['repeat_text_limit_characters', round(limit)],
        ['repeat_text_limit_percent', round(100 * limit / size, 2)],
        ['repeat_text_seen_percent', round(100 * seen / size, 2)],
        ['repeat_text_limit_percent_of_gemini_prompts', percent(in_gemini, gemini)],
        ['repeat_text_limit_percent_of_affected_sessions', percent(limit, affected_size)],
        ['repeat_only_decisions_percent_of_prompts', round(100 * whole_size / size, 2)],
    ])

    linked = [r for r in old if len(r['decisions']) == 1]
    tokens = token_check(fires, kept)
    after = sorted(r['text_after'] for r in seen_old if 'text_after' in r)
    table(out / 'checks.tsv', ['check', 'value'], [
        *[[k, totals[k]] for k in sorted(totals)],
        *[[f'order_method_{k}', checks[k]] for k in ['one_right', 'one_wrong', 'several', 'none', 'repeats_right', 'repeats_not_right']],
        ['first_study_679_calls', len(old)], ['first_study_679_sessions', sessions(old)], ['first_study_679_tasks', tasks(old)],
        ['first_study_679_linked_to_one_decision', len(linked)],
        ['prompts_with_more_copies_than_earlier_calls', sum(r.get('leak', False) for r in fires)],
        ['median_letters_and_digits_after_earlier_result', round(statistics.median(after)) if after else ''],
        *tokens,
        *[[f'queries_run_twice_or_more_{k}', v] for k, v in sorted(many.items())],
    ])


def token_check(rows, kept):
    """Did the model provider count enough input tokens for the prompt we read?"""
    ratios, unknown = [], 0
    for r in rows:
        chats, n = kept[r['trace']]['chats'], r['decision']
        count = int(chats[n]['input_tokens'] or 0)
        # smolagents logs a running total, so take the step from the last value.
        if r['harness'] == 'smolagents_code' and n:
            count -= int(chats[n - 1]['input_tokens'] or 0)
        if count > 0 and r.get('prompt_size'):
            ratios.append(r['prompt_size'] / count)
        else:
            unknown += 1
    if not ratios:
        return []
    ratios.sort()
    at = lambda q: round(ratios[int(q * (len(ratios) - 1))], 2)
    # English text has about four letters per token. Far more would mean the model saw less text.
    return [['token_check_decisions', len(ratios)], ['token_check_no_count', unknown],
            ['token_check_over_4_letters_and_digits_per_token', sum(x > 4 for x in ratios)], ['letters_and_digits_per_token_p05', at(.05)],
            ['letters_and_digits_per_token_median', at(.5)], ['letters_and_digits_per_token_p95', at(.95)]]


def groupby(rows, name):
    groups = collections.defaultdict(list)
    for row in rows:
        groups[name(row)].append(row)
    return groups


def sample(path, rows, kept, count):
    """Write a private, repeatable sample. Take turns between kinds so rare cases appear."""
    groups = groupby([r for r in rows if r['earlier']],
                     lambda r: (r['harness'], r['model'], r['sight'], r['outcome']))
    rng, picked = random.Random(SEED), []
    for name in sorted(groups):
        groups[name].sort(key=lambda r: r['span'])
        rng.shuffle(groups[name])
    while len(picked) < count and any(groups.values()):
        for name in sorted(groups):
            if groups[name] and len(picked) < count:
                picked.append(groups[name].pop())
    with open(path, 'w') as file:
        for r in picked:
            file.write(json.dumps({k: v for k, v in r.items() if k not in ('call', 'earlier')} | dict(
                query=r['call']['args'], wrote=[kept[r['trace']]['output'][n] for n in
                       range(min(r['decisions'], default=0), len(kept[r['trace']]['output']))][:2], result=r['call']['tool_result'],
                earlier=[dict(span=e['span_id'], decisions=e['decisions'], result=e['tool_result']) for e in r['earlier']])) + '\n')
    path.chmod(0o600)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clickhouse', default=str(ROOT / '.local/bin/clickhouse'))
    parser.add_argument('--input', type=Path, default=ROOT / '.local/input', help='folder with 0000 to 0008.parquet')
    parser.add_argument('--files', default='000{0..8}.parquet')
    parser.add_argument('--out', type=Path, default=ROOT / '.local/search-audit')
    parser.add_argument('--sample', type=int, default=0, help='also write this many private cases to --private')
    parser.add_argument('--private', type=Path, default=ROOT / '.local/search-audit-private')
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    args.private.mkdir(parents=True, exist_ok=True, mode=0o700)
    # The working copy holds public trace text. Delete it even if a step fails.
    with tempfile.TemporaryDirectory(prefix='work-', dir=args.private) as work:
        store = Store(args.clickhouse, Path(work) / 'db')
        prepare(store, work, f'{args.input.resolve()}/{args.files}')
        kept, checks, totals, many = find_repeats(store)
        rows = inspect(store, kept)
        report(out, rows, kept, checks, totals, many, store)
        if args.sample:
            sample(args.private / 'sample.jsonl', rows, kept, args.sample)
    print(f'Reports are in {out}')


if __name__ == '__main__':
    main()
