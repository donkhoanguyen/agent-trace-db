"""Repeat the Writes append sequence with a word index on every tracestore part.

Without --auto no merge runs, like the published append times. With --auto the time of
an append includes the merges that it starts.
"""
import argparse
import csv
import json
import shutil
from pathlib import Path

from writes import bench as writes

ROOT = Path(__file__).resolve().parents[2]


def measure(test):
    reference = ROOT / 'results/stage2.1/writes/append.tsv'
    with reference.open() as file:
        sizes = {(int(r['batch_steps']), int(r['batch'])): int(r['text_bytes'])
                 for r in csv.DictReader(file, delimiter='\t') if r['design'] == 'tracestore'}
    write = test.writer(
        'indexed_auto' if test.auto else 'indexed',
        ['batch_steps', 'batch', 'text_bytes', 'seconds', 'merges', 'parts', 'index_bytes'])
    store = test.fresh('append')
    total = 626_278 - writes.LATER
    keys = 'SELECT trace_id, span_id FROM {} ORDER BY start_time, trace_id, span_id'
    engine = writes.Tracestore(test.binary, store)
    try:
        for count, number in writes.SIZES:
            for i, (path, steps, text) in enumerate(writes.batches(test, f'size{count}')):
                assert steps == count and sizes.pop((steps, i)) == text
                result, seconds, *_ = test.run(store, 'append', '--from', path)
                done = json.loads(result)
                assert done['added'] == steps and (test.auto or not done['merges'])
                parts = json.loads((store / 'store.json').read_text())['parts']
                # Every part has an index, also a part that an automatic merge made.
                index = sum((store / part['folder'] / 'words.parquet').stat().st_size for part in parts)
                write(steps, i, text, seconds, done['merges'], len(parts), index)
            total += count * number
            expected = test.http.run(keys.format('split_time') + f' LIMIT {total}', {})
            assert engine.run(keys.format('spans'), {}).digest == expected.digest
            print(f'{total} ordered keys match', flush=True)
        assert not sizes
    finally:
        engine.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data', type=Path, required=True, help='ClickHouse input folder')
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--auto', action='store_true', help='let appends merge small parts')
    parser.add_argument('--port', type=int, default=19091)
    parser.add_argument('--tracestore', type=Path, default=ROOT / 'target/release/tracestore')
    args = parser.parse_args()
    writes.PREFIX = 'stage21_speed_append_'
    test = writes.Test(args)
    folders = [test.store(name) for name in ('files', 'iceberg', 'base', 'append')]
    if any(path.exists() for path in folders):
        raise FileExistsError('An earlier append test still has data here')
    try:
        writes.prepare(test)
        measure(test)
    finally:
        test.ch(f'DROP TABLE IF EXISTS tracedb.{writes.PREFIX}iceberg SYNC')
        test.http.close()
        for path in folders:
            if path.exists():
                shutil.rmtree(path)


if __name__ == '__main__':
    main()
