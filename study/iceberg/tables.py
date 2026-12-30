"""Create Iceberg copies of the native Exgentic tables and define the shared queries."""
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent))
from queries import QUERIES  # noqa: E402

# Both formats use the same two row orders.
ORDER = {'time': ('start_time', 'trace_id', 'span_id'),
         'trace': ('trace_id', 'start_time', 'span_id')}
NATIVE = {k: f'spans_{k}' for k in ORDER}
ICEBERG = {k: f'iceberg_{k}' for k in ORDER}
WRITE = ['--allow_insert_into_iceberg=1', '--write_full_path_in_iceberg_metadata=1']
# One writer keeps the files in order. Small blocks limit memory for long text.
COPY = dict(max_threads=1, max_insert_threads=1, max_block_size=256,
            min_insert_block_size_bytes=67108864, min_insert_block_size_rows=0)
# Iceberg timestamps lose the zone name. Read and print both formats as UTC.
UTC = '--session_timezone=UTC'
# Turn the word index off to compare plain scans in both formats.
NO_INDEX = ['--use_skip_indexes=0', '--query_plan_direct_read_from_text_index=0']
WINDOW = """SELECT operation, count(), countIf(status_code=2), sum(input_tokens)
    FROM tracedb.{table:Identifier}
    WHERE start_time >= '2026-01-28 15:00:00' AND start_time < '2026-01-28 15:05:00'
    GROUP BY operation ORDER BY operation"""
# spans_* define payload as an ALIAS. Iceberg tables need the same text inline.
PAYLOAD = """arrayStringConcat([ifNull(input_messages, ''), ifNull(output_messages, ''),
    ifNull(tool_arguments, ''), ifNull(tool_result, '')], ' ')"""


def server(sql, flags=(), /, **params):
    return subprocess.check_output(
        ['scripts/ch', '-q', sql, *flags, *(f'--param_{k}={v}' for k, v in params.items())],
        cwd=ROOT, text=True)


def sql(name):
    return (HERE / name).read_text()


def create(run, layout, path, **settings):
    """Copy one native table to a new Iceberg table. Return its checked totals."""
    table, order = ICEBERG[layout], ORDER[layout]
    run(sql('table.sql') + f"ORDER BY ({', '.join(order)})", WRITE, table=table, path=f'{path}/')
    flags = [f'--{k}={v}' for k, v in (COPY | settings).items()]
    run(sql('copy.sql'), [*WRITE, *flags], table=table, source=NATIVE[layout],
        **{f'k{i}': key for i, key in enumerate(order, 1)})
    expected = run(sql('check.sql'), table=NATIVE[layout])
    found = run(sql('check.sql'), table=table)
    if found != expected:
        raise ValueError(f'{table} differs from {NATIVE[layout]}')
    return found.strip()


def snapshot(run, layout):
    """Return the only snapshot. A second one means that the table changed."""
    ids = run("""SELECT snapshot_id FROM system.iceberg_history
                 WHERE database='tracedb' AND table={table:String}""",
              table=ICEBERG[layout]).split()
    if len(ids) != 1:
        raise ValueError(f'Expected one snapshot in {ICEBERG[layout]}, found {len(ids)}')
    return ids[0]


def variants(name, pins, **params):
    """The same query on both formats and both orders. Pin each Iceberg snapshot."""
    text = WINDOW if name == 'window' else (QUERIES / f'{name}.sql').read_text()
    plain = text.replace('hasToken(payload,', f'hasToken({PAYLOAD},')
    if name == 'token' and plain == text:
        raise ValueError('token.sql no longer uses payload')
    result = {}
    for layout in ORDER:
        flags = [UTC, *(NO_INDEX if name == 'token' else [])]
        result[f'native_{layout}'] = text, dict(params, table=NATIVE[layout]), flags
        result[f'iceberg_{layout}'] = (plain, dict(params, table=ICEBERG[layout]),
                                       [UTC, f'--iceberg_snapshot_id={pins[layout]}'])
    if name == 'token':
        result['native_trace_index'] = text, dict(params, table=NATIVE['trace']), [UTC]
    return result


ANALYTICS = {'window': {}, 'stats': dict(dimension='model', op='chat', limit=20),
             'sessions': dict(limit=20), 'token': dict(text='error', limit=20)}
LOOKUPS = ['full', 'trace']
