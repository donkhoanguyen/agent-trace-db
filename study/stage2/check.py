"""Check that every design holds the same data, and measure how much disk each one uses."""
import hashlib
import json

from cases import ROOT

FILES = ROOT / 'study/iceberg/files.sql'
SIZES = ['design', 'part', 'bytes', 'word_index_bytes']


def snapshot(clickhouse, metadata, stores):
    """Return the one Iceberg snapshot behind every design. `stores` maps a folder to shared_messages."""
    pin = json.loads(metadata.read_text())['current-snapshot-id']
    ids = clickhouse.query("""SELECT snapshot_id FROM system.iceberg_history
                              WHERE database='tracedb' AND table='iceberg_trace'""").split()
    if ids != [str(pin)]:
        raise ValueError(f'ClickHouse has snapshot {ids}. {metadata} has snapshot {pin}')
    tables = ['spans_trace', 'split_time', 'iceberg_trace']
    counts = [int(clickhouse.query(f'SELECT count() FROM tracedb.{table}')) for table in tables]
    if len(set(counts)) != 1:
        raise ValueError(f'Different row counts: {dict(zip(tables, counts))}')
    for folder, shared in stores.items():
        found = json.loads((folder / 'store.json').read_text())
        for name, expected in dict(snapshot=pin, rows=counts[0], shared_messages=shared).items():
            if found[name] != expected:
                raise ValueError(f'{folder}: {name} is {found[name]}, expected {expected}')
    return pin


def checksum(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def checksums(folders):
    """Map each file to its SHA-256 checksum. This also reads every file into memory."""
    out = {}
    for folder in folders:
        for path in sorted(p for p in folder.rglob('*') if p.is_file()):
            out[f'{folder.name}/{path.relative_to(folder)}'] = checksum(path)
    return out


def parts(clickhouse):
    """Identify the live files of the native tables. A merge or an insert changes this."""
    return clickhouse.query("""SELECT table, name, hash_of_all_files FROM system.parts
        WHERE database='tracedb' AND active AND table IN ('spans_trace', 'split_time') ORDER BY ALL""")


def sizes(clickhouse, stores):
    """Yield the bytes on disk of each part of each design. `stores` maps a name to a folder."""
    data = clickhouse.query("""SELECT table, sum(bytes_on_disk), sum(secondary_indices_compressed_bytes)
        FROM system.parts WHERE database='tracedb' AND active AND table IN ('spans_trace', 'split_time')
        GROUP BY table ORDER BY table""")
    for table, size, index in (line.split('\t') for line in data.splitlines()):
        yield dict(design='clickhouse_split', part=table, bytes=int(size), word_index_bytes=int(index))
    [(_, content, _, _, size)] = [
        line.split('\t') for line in clickhouse.query(FILES.read_text(), table='iceberg_trace').splitlines()]
    if content != 'DATA':
        raise ValueError(f'Unexpected {content} files in iceberg_trace')
    yield dict(design='iceberg', part='data files', bytes=int(size), word_index_bytes=0)
    for name, folder in stores.items():
        for path in sorted(folder.iterdir()):
            size = path.stat().st_size
            index = size if path.name == 'words.parquet' else 0
            yield dict(design=name, part=path.name, bytes=size, word_index_bytes=index)
