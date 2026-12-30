"""Send one query to ClickHouse or to tracestore and time the complete answer.

Both engines run as warm processes and return the same tab-separated text. The clock
starts when we send the query and stops when we have read the last byte.
"""
import hashlib
import http.client
import json
import subprocess
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
# Compare work, not saved answers. Print Iceberg and native times in the same zone.
SETTINGS = {'database': 'tracedb', 'session_timezone': 'UTC', 'use_query_cache': 0,
            'use_query_condition_cache': 0, 'http_write_exception_in_output_format': 0}


class ClickHouse:
    def __init__(self, port=19091):
        self.http = http.client.HTTPConnection('127.0.0.1', port, timeout=600)

    def run(self, sql, params, text=True, **settings):
        query = SETTINGS | settings | {f'param_{k}': v for k, v in params.items()}
        query['default_format'] = 'TabSeparated' if text else 'Null'
        digest, size = hashlib.sha256(), 0
        start = time.perf_counter()
        self.http.request('POST', '/?' + urllib.parse.urlencode(query), sql.encode())
        answer = self.http.getresponse()
        # An error after the first rows breaks the chunked answer, so read() raises.
        parts = [answer.read()] if answer.status != 200 else list(iter(lambda: answer.read(1 << 20), b''))
        elapsed = time.perf_counter() - start
        if answer.status != 200:
            raise RuntimeError(parts[0].decode()[:2000])
        for part in parts:
            digest.update(part)
            size += len(part)
        return elapsed * 1000, digest.hexdigest(), size

    def close(self):
        self.http.close()


class Tracestore:
    def __init__(self, store, iceberg=None, control=None, binary=ROOT / 'target/release/tracestore'):
        extra = [f'--iceberg={iceberg}'] if iceberg else []
        extra += [f'--control={control}'] if control else []
        self.process = subprocess.Popen([binary, '--store', store, 'serve', *extra],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def run(self, sql, params, text=True):
        request = json.dumps({'sql': sql, 'params': params, 'format': 'tsv' if text else 'null'})
        out, parts = self.process.stdout, []
        start = time.perf_counter()
        self.process.stdin.write(request.encode() + b'\n')
        self.process.stdin.flush()
        while length := int(out.readline()):
            parts.append(out.read(length))
        status = json.loads(out.readline())
        elapsed = time.perf_counter() - start
        if 'error' in status:
            raise RuntimeError(status['error'])
        digest = hashlib.sha256()
        for part in parts:
            digest.update(part)
        return elapsed * 1000, digest.hexdigest(), sum(map(len, parts))

    def peak_memory(self):
        """Largest resident memory so far, in bytes."""
        status = Path(f'/proc/{self.process.pid}/status').read_text()
        return next(int(line.split()[1]) * 1024 for line in status.splitlines() if line.startswith('VmHWM'))

    def close(self):
        self.process.stdin.close()
        if self.process.wait():
            raise RuntimeError('tracestore failed')
