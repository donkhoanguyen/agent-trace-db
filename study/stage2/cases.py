"""The questions, and how each design answers them."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'study'), str(ROOT / 'study/iceberg')]
from tables import PAYLOAD  # noqa: E402

CLICKHOUSE, OURS = ROOT / 'sql/queries', ROOT / 'store/queries'
WINDOW = """SELECT operation, count(), countIf(status_code=2), sum(input_tokens)
FROM {table:Identifier}
WHERE start_time >= {start:DateTime('UTC')} AND start_time < {end:DateTime('UTC')}
GROUP BY operation ORDER BY operation"""
# ClickHouse reads our Parquet files here. It has no plan for joining the messages,
# so this query loads the messages of one run and looks them up by number.
REBUILD = """WITH (SELECT (groupArray(text), min(piece_id)) FROM
    (SELECT piece_id, text FROM {pieces} WHERE trace_id = {trace:String} ORDER BY piece_id)) AS found
SELECT * REPLACE (if(empty(input_pieces), NULL, arrayStringConcat(
    arrayMap(i -> found.1[i - found.2 + 1], input_pieces))) AS input_pieces)
FROM {table} WHERE trace_id = {trace:String} ORDER BY start_time, span_id"""
# The word index only exists on spans_trace. Time that table with and without it.
NO_INDEX = {'use_skip_indexes': 0, 'query_plan_direct_read_from_text_index': 0}

# design: engine, table with the text, table for the five-minute question
DESIGNS = {
    'clickhouse_split': ('clickhouse', 'spans_trace', 'split_time'),
    'clickhouse_iceberg': ('clickhouse', 'iceberg_trace', 'iceberg_trace'),
    'clickhouse_store': ('clickhouse', "file('{store}/steps.parquet')", "file('{store}/summary.parquet')"),
    'datafusion_iceberg': ('datafusion', 'iceberg', 'iceberg'),
    'datafusion_iceberg_files': ('datafusion', 'iceberg_files', 'iceberg_files'),
    'datafusion_whole': ('datafusion', 'control_spans', 'control_summary'),
    'datafusion_store': ('datafusion', 'spans', 'summary'),
}
PARAMS = {
    'stats': dict(op='chat', limit=20),
    'sessions': dict(limit=20),
    'token': dict(text='error', limit=20),
    # Only 12 steps contain this word. The list never fills, so nobody can stop early.
    'rare': dict(text='walrus', limit=20),
}
# Both word searches use the same SQL.
FILES = {'rare': 'token'}
SEARCHES = ('token', 'rare')


def clickhouse(name, table, store):
    if name == 'full' and 'steps.parquet' in table:
        sql = REBUILD.replace('{pieces}', "file('{store}/pieces.parquet')").replace('{table}', table)
    else:
        sql = WINDOW if name == 'window' else (CLICKHOUSE / f'{FILES.get(name, name)}.sql').read_text()
        sql = sql.replace('tracedb.{table:Identifier}', '{table}').replace('{table:Identifier}', '{table}')
        if table != 'spans_trace':
            # Only spans_trace defines payload.
            sql = sql.replace('hasToken(payload,', f'hasToken({PAYLOAD},')
        sql = sql.replace('{table}', table).replace('{dimension:Identifier}', 'model')
    return sql.replace('{store}', store)


def datafusion(name, table):
    sql = (OURS / f'{FILES.get(name, name)}.sql').read_text()
    return sql.replace('{table}', table).replace('{dimension}', 'model')


def variants(name, store, pin, designs=DESIGNS):
    """Map each design to (engine, SQL, extra settings) for one question."""
    out = {}
    for design in designs:
        engine, text, small = DESIGNS[design]
        table = small if name == 'window' else text
        if engine == 'datafusion':
            out[design] = engine, datafusion(name, table), {}
            continue
        if name in SEARCHES and design == 'clickhouse_store':
            # The messages sit in another file. We wrote no ClickHouse search for that.
            continue
        # Name the snapshot, so both engines read the same Iceberg files.
        settings = {'iceberg_snapshot_id': pin} if table == 'iceberg_trace' else {}
        out[design] = engine, clickhouse(name, table, store), settings
        if name in SEARCHES and design == 'clickhouse_split':
            out['clickhouse_split_no_index'] = engine, out[design][1], NO_INDEX
    return out
