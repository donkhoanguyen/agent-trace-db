"""One warmup and three timed repeats per item. Run with python3 -B study/run.py from the repo root."""
import csv
import hashlib
import io
import subprocess
import sys
import time
from itertools import chain

from queries import lookups, analytics, HERE


REPEATS = 3


def client(sql, params, flags=()):
    return ['scripts/ch', '-q', sql, '--use_query_cache=0', '--use_query_condition_cache=0',
            *flags, *(f'--param_{k}={v}' for k, v in params.items())]


def query(sql, **params):
    return subprocess.check_output(client(sql, params), text=True)


def digest(sql, params, flags, query_id):
    # Compare all rows in order without persisting the contents of real sessions.
    cmd = client(sql, params, [*flags, f'--query_id={query_id}', '--format=TSV'])
    with subprocess.Popen(cmd, stdout=subprocess.PIPE) as proc:
        result = hashlib.file_digest(proc.stdout, 'sha256').digest()
        if proc.wait():
            raise RuntimeError(query_id)
    return result


def measure(cases):
    run = f'study-{time.time_ns()}/'
    samples = {}
    for case, bucket, i, expected, variants in cases:
        labels = list(variants)
        hashes = set()
        # Repeat 0 warms the cache. Rotate so no layout always runs first.
        for repeat in range(REPEATS + 1):
            offset = (i + repeat) % len(labels)
            for label in labels[offset:] + labels[:offset]:
                key = (case, label, str(i * 10 + repeat))
                prefix = run if repeat else 'warm-' + run
                hashes.add(digest(*variants[label], prefix + '/'.join(key)))
                if repeat:
                    samples[key] = bucket, expected
        if len(hashes) != 1:
            raise ValueError(f'Result mismatch for {case} {i}')
    query('SYSTEM FLUSH LOGS')
    data = query((HERE.parent / 'sql/measurements.sql').read_text(), run=run)
    writer = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    rows = csv.reader(io.StringIO(data), delimiter='\t')
    writer.writerow([*next(rows), 'bucket'])
    for row in rows:
        bucket, expected = samples.pop(tuple(row[:3]))
        if not int(row[7]) or (expected and int(row[7]) != expected):
            raise ValueError(row)
        writer.writerow([*row, bucket])
    if samples:
        raise ValueError('Missing query log rows')


if __name__ == '__main__':
    measure(chain(lookups(query, 3), analytics(5)))
