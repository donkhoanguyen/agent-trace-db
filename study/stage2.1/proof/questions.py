"""The Stage 2 questions for a chosen pair of tables, and their examples."""


import lab
from bench import items
from cases import NO_INDEX, OURS, PARAMS, clickhouse, datafusion
from engines import ClickHouse

ALL = ['full', 'trace', 'window', 'stats', 'sessions', 'token', 'rare']


def examples(name, traces=3, rounds=1):
    """Pick the same runs and periods as Stage 2. The shared server only gets these small queries."""
    return [(bucket, rows, params) for bucket, rows, params in
            items(name, ClickHouse(lab.SHARED).query, traces, rounds)]


def native(name, full='spans_trace', small='split_time'):
    if name == 'window':
        return clickhouse(name, small, '')
    # Keep the payload column, so ClickHouse can use its word index.
    return clickhouse(name, 'spans_trace', '').replace('spans_trace', full)


def ours(name, full='spans', small='summary'):
    return datafusion(name, small if name == 'window' else full)


def on_s3(name, folder):
    """ClickHouse reads our own files from S3. It has no word search over two files."""
    if name in ('token', 'rare'):
        return None
    sql = clickhouse(name, f"file('{{store}}/{'summary' if name == 'window' else 'steps'}.parquet')", folder)
    keys = f"'{lab.KEYS['AWS_ACCESS_KEY_ID']}', '{lab.KEYS['AWS_SECRET_ACCESS_KEY']}'"
    parts = sql.split("file('")
    out = parts[0]
    for part in parts[1:]:
        path, rest = part.split("')", 1)
        out += f"s3('{lab.KEYS['AWS_ENDPOINT_URL']}/lab/{path}', {keys}, 'Parquet'){rest}"
    return out


__all__ = ['ALL', 'NO_INDEX', 'OURS', 'PARAMS', 'examples', 'native', 'on_s3', 'ours']
