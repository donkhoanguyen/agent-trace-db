#!/usr/bin/env python3
"""Measure the Stage 2 reader with a ready answer. No SQL or escaping runs."""
import csv
import json
import sys
from pathlib import Path


def send():
    """Act like tracestore serve. Prepare the bytes before the first request."""
    chunk = b'x' * (4 << 20)
    for line in sys.stdin:
        left = json.loads(line)['params']['size'] - 1
        out = sys.stdout.buffer
        while left:
            length = min(left, len(chunk))
            out.write(f'{length}\n'.encode())
            out.write(chunk[:length])
            left -= length
        out.write(b'1\n\n0\n{"rows":1}\n')
        out.flush()


def measure():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'stage2'))
    from engines import Tracestore, answer
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(['connection', 'bytes', 'repeat', 'ms'])
    for connection in ['pipe', 'tcp']:
        reader = Tracestore(Path(__file__).resolve(), '.', connection=connection)
        try:
            for size in [93_235_471, 271_000_000]:
                expected = answer(0, [b'x' * (size - 1), b'\n'])
                for repeat in range(8):
                    received = reader.run('', dict(size=size))
                    if received.digest != expected.digest:
                        raise ValueError('Wrong bytes')
                    if repeat:
                        out.writerow([connection, size, repeat, f'{received.ms:.3f}'])
        finally:
            reader.close()


if __name__ == '__main__':
    if '--store' in sys.argv:
        send()
    else:
        measure()
