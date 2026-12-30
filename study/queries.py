"""Paired experiments. Use server parameters for all corpus values."""
from pathlib import Path

HERE = Path(__file__).resolve().parent
QUERIES = HERE.parent / 'sql' / 'queries'
# Enable part-offset projection filtering for a sub-million-row table. Apply
# identical settings to the time-ordered control and trace-ordered treatment.
LOOKUP = ['--min_table_rows_to_use_projection_index=1', '--optimize_read_in_order=0']
EXG = {'time': 'spans_time', 'projection': 'study_projection', 'trace': 'spans_trace'}
LOGS = {'session': 'study_session', 'model': 'study_model'}


def cohort(query, source, key, size):
    data = query((HERE / 'cohort.sql').read_text(), table=source, id=key, size=size)
    rows = [line.split('\t') for line in data.splitlines()]
    if len(set(row[0] for row in rows)) != 4 * size + min(10, size):
        raise ValueError('Missing cohort rows or duplicate IDs')
    # Interleave strata to avoid measuring all the longest traces last.
    from itertools import zip_longest
    groups = [[r for r in rows if r[2] == b] for b in sorted(set(r[2] for r in rows))]
    return [r for batch in zip_longest(*groups) for r in batch if r]


def lookups(query, size, logs=LOGS):
    ids = cohort(query, 'spans_time', 'trace_id', size)
    case = 'full'
    sql = (QUERIES / f'{case}.sql').read_text()
    for i, (key, n, bucket) in enumerate(ids):
        yield case, bucket, i, int(n), {
            label: (sql, dict(table=table, trace=key), LOOKUP)
            for label, table in EXG.items()
        }
    ids = cohort(query, logs['session'], 'session_id', size)
    sql = """SELECT * FROM tracedb.{table:Identifier}
             WHERE session_id={session:String} ORDER BY entry_index"""
    for i, (key, n, bucket) in enumerate(ids):
        yield 'entries', bucket, i, int(n), {
            label: (sql, dict(table=table, session=key), [])
            for label, table in logs.items()
        }


def analytics(repeats, logs=LOGS):
    daily = {'raw': ((HERE / 'daily.sql').read_text(), {}, []),
             'mv': ((HERE / 'daily_mv.sql').read_text(), {}, [])}
    window = """SELECT operation, count(), countIf(status_code=2), sum(input_tokens)
        FROM tracedb.{table:Identifier}
        WHERE start_time >= '2026-01-28 15:00:00' AND start_time < '2026-01-28 15:05:00'
        GROUP BY operation ORDER BY operation"""
    model = """SELECT event_type, count(), uniqExact(session_id), sum(prompt_tokens)
        FROM tracedb.{table:Identifier} WHERE model='gpt-5.3-codex'
        GROUP BY event_type ORDER BY event_type"""
    cases = {
        'daily': daily,
        'window': {label: (window, dict(table=EXG[label]), []) for label in ['time','trace']},
        'model_filter': {label: (model, dict(table=table), []) for label, table in logs.items()},
    }
    for case, variants in cases.items():
        for i in range(repeats):
            yield case, 'all', i, None, variants
