"""Ask the Stage 1 questions about SWE-agent and AgentLogs in both programs."""
import argparse
import csv
from contextlib import ExitStack
import sys

import lab
from engines import ClickHouse
from queries import cohort

FIELDS = ['data', 'question', 'design', 'item', 'bucket', 'rows', 'repeat', 'ms', 'answer_bytes']
MODEL = 'gpt-5.3-codex'
# Print the time with six digits and the run ID as text, like our store.
LOGS = "SELECT * REPLACE (toDateTime64(created, 6, 'UTC') AS created) FROM tracedb.{t} " \
       'WHERE session_id = {{id:String}} ORDER BY entry_index'


def cases():
    shared = ClickHouse(lab.SHARED)
    runs = cohort(shared.query, 'full_swe_run', 'run_id', 3)
    native = 'SELECT * FROM tracedb.{t} WHERE run_id = {{id:UInt64}} ORDER BY step'
    ours = 'SELECT * FROM {p}spans WHERE run_id = $id ORDER BY step'
    yield 'swe', 'attempt', [(bucket, int(n), dict(id=key)) for key, n, bucket in runs], {
        'clickhouse_run': native.format(t='full_swe_run'),
        'clickhouse_model': native.format(t='full_swe_model'),
        'store': ours.format(p=''), 'store_whole': ours.format(p='control_')}
    models = shared.query('SELECT DISTINCT model FROM tracedb.full_swe_run ORDER BY model').split()
    models = [(model, None, dict(model=model)) for model in models]
    native = 'SELECT role, count(), uniqExact(run_id), sum(length(message)) FROM tracedb.{t} ' \
             'WHERE model = {{model:String}} GROUP BY role ORDER BY role'
    ours = 'SELECT role, count(*), count(DISTINCT run_id), sum(octet_length(message)) FROM {p}spans ' \
           'WHERE model = $model GROUP BY role ORDER BY role'
    yield 'swe', 'text_by_role', models, {
        'clickhouse_run': native.format(t='full_swe_run'),
        'clickhouse_model': native.format(t='full_swe_model'),
        'store': ours.format(p=''), 'store_whole': ours.format(p='control_')}
    native = native.replace(', sum(length(message))', '')
    yield 'swe', 'count_by_role', models, {
        'clickhouse_model': native.format(t='full_swe_model'),
        'clickhouse_small': native.format(t='small_swe'),
        'store': ours.replace(', sum(octet_length(message))', '').replace('{p}spans', 'summary')}

    sessions = cohort(shared.query, 'study_session', 'session_id', 3)
    ours = 'SELECT * FROM {p}spans WHERE session_id = $id ORDER BY entry_index'
    yield 'agentlogs', 'session', [(bucket, int(n), dict(id=key)) for key, n, bucket in sessions], {
        'clickhouse_session': LOGS.format(t='study_session'),
        'clickhouse_model': LOGS.format(t='study_model'),
        'store': ours.format(p=''), 'store_whole': ours.format(p='control_')}
    native = 'SELECT event_type, count(), uniqExact(session_id), sum(prompt_tokens) FROM tracedb.{t} ' \
             'WHERE model = {{model:String}} GROUP BY event_type ORDER BY event_type'
    yield 'agentlogs', 'model_events', [('all', None, dict(model=MODEL))] * 5, {
        'clickhouse_session': native.format(t='study_session'),
        'clickhouse_model': native.format(t='study_model'),
        'clickhouse_small': native.format(t='small_agentlogs'),
        'store': 'SELECT event_type, count(*), count(DISTINCT session_id), sum(prompt_tokens) FROM summary '
                 'WHERE model = $model GROUP BY event_type ORDER BY event_type'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--sizes', required=True, help='write the disk use to this file')
    args = parser.parse_args()
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    with lab.clickhouse(), ExitStack() as servers:
        native = ClickHouse(lab.PRIVATE)
        with open(args.sizes, 'w') as f:
            f.write('data\tdesign\tfile\tbytes\n')
            for data, tables in dict(swe=['full_swe_run', 'full_swe_model', 'small_swe'], agentlogs=[
                    'study_session', 'study_model', 'small_agentlogs']).items():
                for table in tables:
                    size = native.query(f"""SELECT sum(bytes_on_disk) FROM system.parts
                        WHERE active AND database='tracedb' AND table='{table}'""").strip()
                    f.write(f'{data}\tclickhouse\t{table}\t{size}\n')
                for name in (data, f'{data}_whole'):
                    for path in sorted((lab.INPUT / f'stage21_proof_{name}').iterdir()):
                        f.write(f'{data}\t{"store_whole" if "whole" in name else "store"}\t{path.name}\t'
                                f'{path.stat().st_size}\n')
        running, store = None, None
        for data, question, examples, designs in cases():
            if running != data:
                if store:
                    store.stop()
                store = lab.tracestore(lab.INPUT / f'stage21_proof_{data}', '--control',
                                       lab.INPUT / f'stage21_proof_{data}_whole')
                servers.callback(store.stop)
                running = data
            ours = lab.Store()
            for i, (bucket, rows, params) in enumerate(examples):
                first = None
                labels = list(designs)
                for repeat in range(args.repeats + 1):
                    offset = (i + repeat) % len(labels)
                    for design in labels[offset:] + labels[:offset]:
                        found = (ours if design.startswith('store') else native).run(designs[design], params)
                        first = first or found
                        if found[1:] != first[1:] or rows not in (None, found.rows) or not found.rows:
                            raise ValueError(f'{design} gives another answer to {question} {i}')
                        if repeat:
                            out.writerow([data, question, design, i, bucket, found.rows, repeat,
                                          f'{found.ms:.3f}', found.size])
            sys.stdout.flush()
            print(data, question, 'done', file=sys.stderr, flush=True)
        native.close()
        ours.close()


if __name__ == '__main__':
    main()
