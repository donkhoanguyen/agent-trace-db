"""Copy the two native Exgentic tables to Iceberg. Run python3 -B study/iceberg/load.py."""
import argparse
import hashlib
import time
from pathlib import Path

from tables import ICEBERG, ORDER, create, server, snapshot, sql


def checksums(path):
    """List every file under the table. sha256sum -c can check this list later."""
    for file in sorted(p for p in path.rglob('*') if p.is_file()):
        with file.open('rb') as f:
            yield f'{hashlib.file_digest(f, "sha256").hexdigest()}  {file}\n'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, default=Path('.local/iceberg-results'))
    parser.add_argument('--rows', type=int, default=626278, help='expected rows in each table')
    args = parser.parse_args()
    # IcebergLocal can only use paths below this server directory.
    root = Path(server("SELECT value FROM system.server_settings WHERE name='user_files_path'").strip())
    root = root / 'iceberg'
    for layout in ORDER:
        if (root / ICEBERG[layout]).exists():
            raise SystemExit(f'{root / ICEBERG[layout]} exists. See "Remove the copies" in the README.')
        rows = int(server(f'SELECT count() FROM tracedb.spans_{layout}'))
        if rows != args.rows:
            raise SystemExit(f'spans_{layout} has {rows} rows. Expected {args.rows}.')
    args.out.mkdir(parents=True, exist_ok=True)
    print('table\trows\ttraces\tsum_check\txor_check\tsnapshot\tfiles\tdata_bytes\tmetadata_bytes\tcopy_and_check_s')
    for layout, table in ICEBERG.items():
        start = time.monotonic()
        totals = create(server, layout, root / table)
        elapsed = time.monotonic() - start
        pin, content, files, records, size = server(sql('files.sql'), table=table).split()
        if content != 'DATA':
            raise SystemExit(f'Unexpected {content} files in {table}')
        if pin != snapshot(server, layout) or int(records) != args.rows:
            raise SystemExit(f'Unexpected snapshot or row count in {table}')
        metadata = sum(p.stat().st_size for p in (root / table / 'metadata').iterdir())
        with (args.out / f'{table}.sha256').open('w') as f:
            f.writelines(checksums(root / table))
        print(table, totals, pin, files, size, metadata, f'{elapsed:.0f}',
              sep='\t', flush=True)
