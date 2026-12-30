"""Send one query to ClickHouse or to tracestore and time the complete answer.

Both engines run as warm processes and return the same tab-separated text. The clock
starts when we send the query and stops when we have read the last byte.
"""
import hashlib
import http.client
import json
import socket
import subprocess
import time
import urllib.parse
from pathlib import Path
from typing import NamedTuple

# Compare work, not saved answers. Print Iceberg and native times in the same zone.
SETTINGS = {'database': 'tracedb', 'session_timezone': 'UTC', 'use_query_cache': 0,
            'use_query_condition_cache': 0, 'http_write_exception_in_output_format': 0}


class Answer(NamedTuple):
    ms: float
    digest: str
    size: int
    rows: int


def answer(ms, parts):
    # TabSeparated escapes new lines inside a value, so each line is one row.
    digest = hashlib.sha256()
    for part in parts:
        digest.update(part)
    return Answer(ms, digest.hexdigest(), sum(map(len, parts)), sum(p.count(b'\n') for p in parts))


class ClickHouse:
    def __init__(self, port=19091):
        self.http = http.client.HTTPConnection('127.0.0.1', port, timeout=600)

    def connect(self):
        """Make sure that the connection is open before the clock starts.

        ClickHouse closes it after 30 idle seconds. Another design can take that long.
        """
        for last in (False, True):
            try:
                self.http.request('GET', '/ping')
                self.http.getresponse().read()
                return
            except ConnectionError:
                self.http.close()
                if last:
                    raise

    def send(self, sql, params, text=True, **settings):
        query = SETTINGS | settings | {f'param_{k}': v for k, v in params.items()}
        query['default_format'] = 'TabSeparated' if text else 'Null'
        self.connect()
        try:
            start = time.perf_counter()
            self.http.request('POST', '/?' + urllib.parse.urlencode(query), sql.encode())
            reply = self.http.getresponse()
            # An error after the first rows cuts the answer short, so read() raises.
            parts = list(iter(lambda: reply.read(1 << 20), b''))
            elapsed = time.perf_counter() - start
        except BaseException:
            self.http.close()  # The next query opens a new connection.
            raise
        if reply.status != 200:
            raise RuntimeError(b''.join(parts).decode()[:2000])
        return elapsed * 1000, parts

    def run(self, sql, params, text=True, **settings):
        return answer(*self.send(sql, params, text, **settings))

    def query(self, sql, flags=(), /, **params):
        """Return the text of an untimed answer. Works in place of the functions that call scripts/ch."""
        if flags:
            raise ValueError('Command-line flags do not work over HTTP')
        return b''.join(self.send(sql, params)[1]).decode()

    def close(self):
        self.http.close()


def tcp_pair():
    """Two ends of one local TCP connection."""
    with socket.create_server(('127.0.0.1', 0)) as server:
        ours = socket.create_connection(server.getsockname())
        theirs, _ = server.accept()
    for end in ours, theirs:
        end.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return ours, theirs


class Tracestore:
    def __init__(self, binary, store, iceberg=None, control=None, connection='pipe'):
        extra = [f'--iceberg={iceberg}'] if iceberg else []
        extra += [f'--control={control}'] if control else []
        command = [binary, '--store', store, 'serve', *extra]
        if connection == 'pipe':
            self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            self.requests, self.answers = self.process.stdin, self.process.stdout
        else:
            # ClickHouse answers over local TCP. Give tracestore the same kind of connection.
            ours, theirs = tcp_pair()
            with ours, theirs:
                self.process = subprocess.Popen(command, stdin=theirs, stdout=theirs)
                self.requests, self.answers = ours.makefile('wb'), ours.makefile('rb')

    def line(self):
        line = self.answers.readline()
        if not line:
            raise RuntimeError(f'tracestore stopped with exit code {self.stop()}')
        return line

    def run(self, sql, params, text=True):
        request = json.dumps({'sql': sql, 'params': params, 'format': 'tsv' if text else 'null'})
        parts = []
        start = time.perf_counter()
        self.requests.write(request.encode() + b'\n')
        self.requests.flush()
        while length := int(self.line()):
            parts.append(self.answers.read(length))
        status = json.loads(self.line())
        elapsed = time.perf_counter() - start
        if 'error' in status:
            raise RuntimeError(status['error'])
        found = answer(elapsed * 1000, parts)
        if text and found.rows != status['rows']:
            raise RuntimeError(f"tracestore sent {found.rows} rows but counted {status['rows']}")
        return found._replace(rows=status['rows'])

    def peak_memory(self):
        """Largest resident memory so far, in bytes."""
        status = Path(f'/proc/{self.process.pid}/status').read_text()
        return next(int(line.split()[1]) * 1024 for line in status.splitlines() if line.startswith('VmHWM'))

    def stop(self):
        self.requests.close()
        self.answers.close()
        return self.process.wait()

    def close(self):
        if self.process.poll() is None and self.stop():
            raise RuntimeError('tracestore failed')
