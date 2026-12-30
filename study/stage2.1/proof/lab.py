"""Start and stop private copies of the programs, and measure their memory and files.

The shared ClickHouse server stays untouched. We copy its table files into a second
server, so we can restart it, empty its caches and read its own peak memory.
"""
import ctypes
import http.client
import json
import mmap
import os
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(ROOT / 'study/stage2'), str(ROOT / 'study')]
from engines import ClickHouse, answer  # noqa: E402

DATA = Path(os.environ.get('TRACEDB_LOCAL', ROOT / '.local')).resolve()
INPUT = DATA / 'input'
LAB = INPUT / 'stage21_proof_lab'
SHARED, PRIVATE, DELAY, GATEWAY, STORE = 19091, 19191, 19095, 19096, 19092
KEYS = dict(AWS_ACCESS_KEY_ID='labuser', AWS_SECRET_ACCESS_KEY='labsecret', AWS_REGION='us-east-1',
            AWS_ENDPOINT_URL=f'http://127.0.0.1:{DELAY}')
TRACESTORE = ROOT / 'target/release/tracestore'
EXAMPLES = ROOT / 'target/release/examples'


class Program:
    """A child process and its memory."""

    def __init__(self, command, ready, **environment):
        log = (LAB / f'{Path(command[0]).name}.log').open('ab')
        self.process = subprocess.Popen(list(map(str, command)), env=os.environ | environment,
                                        stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        deadline = time.monotonic() + 60
        while not reachable(ready):
            if self.process.poll() is not None or time.monotonic() > deadline:
                self.process.kill()
                raise RuntimeError(f'{command[0]} did not start. See {log.name}')
            time.sleep(0.05)

    def memory(self, field='VmHWM'):
        """VmHWM is the largest resident memory since the last reset. VmRSS is the memory now."""
        lines = Path(f'/proc/{self.process.pid}/status').read_text().splitlines()
        return next(int(line.split()[1]) * 1024 for line in lines if line.startswith(field))

    def reset_peak(self):
        Path(f'/proc/{self.process.pid}/clear_refs').write_text('5')

    def alive(self):
        return self.process.poll() is None

    def stop(self):
        if self.alive():
            self.process.terminate()
        return self.process.wait(60)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()


def reachable(port):
    try:
        connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
        connection.request('GET', '/ping')
        connection.getresponse().read()
        return True
    except OSError:
        return False


def clickhouse(folder='db'):
    """Tables on S3 are in the folder db_s3, because ClickHouse cannot start when their files are gone."""
    LAB.mkdir(exist_ok=True)
    text = (HERE / 'clickhouse.xml').read_text()
    if folder == 'db':
        # ClickHouse connects to every disk when it starts. Most tests run without the S3 server.
        before, _, rest = text.partition('<storage_configuration>')
        text = before + rest.partition('</storage_configuration>')[2]
    config = LAB / f'{folder}.xml'
    config.write_text(text)
    program = Program(
        [DATA / 'bin/clickhouse', 'server', f'--config-file={config}'], PRIVATE,
        LAB_DB=f'{LAB}/{folder}/', LAB_INPUT=f'{INPUT}/', LAB_LOG=f'{LAB}/clickhouse-server.log',
        LAB_CACHE=f'{LAB}/cache/', CLICKHOUSE_WATCHDOG_ENABLE='0')
    ClickHouse(PRIVATE).run('CREATE DATABASE IF NOT EXISTS tracedb', {}, database='default')
    return program


def tracestore(store, *flags):
    return Program([TRACESTORE, '--store', store, 'http', '--listen', f'127.0.0.1:{STORE}', *flags], STORE, **KEYS)


def gateway():
    """The S3 server. Its buckets are folders below LAB/s3."""
    (LAB / 's3/lab').mkdir(parents=True, exist_ok=True)
    return Program([DATA / 'bin/versitygw', '--access', KEYS['AWS_ACCESS_KEY_ID'], '--secret',
                    KEYS['AWS_SECRET_ACCESS_KEY'], '--port', f'127.0.0.1:{GATEWAY}', '--quiet',
                    'posix', LAB / 's3'], GATEWAY)


def delay():
    """Everything that reads from S3 goes through this counter."""
    return Program([EXAMPLES / 'delay', f'127.0.0.1:{DELAY}', f'127.0.0.1:{GATEWAY}'], DELAY)


def control(command):
    with urllib.request.urlopen(f'http://127.0.0.1:{DELAY}/_{command}') as reply:
        return reply.read()


def counts():
    """Requests and bytes since the last call."""
    return json.loads(control('count'))


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client('s3', endpoint_url=KEYS['AWS_ENDPOINT_URL'], region_name=KEYS['AWS_REGION'],
                        aws_access_key_id=KEYS['AWS_ACCESS_KEY_ID'],
                        aws_secret_access_key=KEYS['AWS_SECRET_ACCESS_KEY'],
                        config=Config(s3=dict(addressing_style='path')))


class Store(ClickHouse):
    """Send the same kind of HTTP request to tracestore."""

    def __init__(self, port=STORE):
        super().__init__(port)

    def send(self, sql, params, text=True):
        self.connect()
        body = request(sql, params, text)
        try:
            start = time.perf_counter()
            self.http.request('POST', '/', body)
            reply = self.http.getresponse()
            parts = list(iter(lambda: reply.read(1 << 20), b''))
            elapsed = time.perf_counter() - start
        except BaseException:
            self.http.close()
            raise
        if reply.status != 200:
            raise RuntimeError(b''.join(parts).decode()[:2000])
        return elapsed * 1000, parts

    def run(self, sql, params, text=True):
        return answer(*self.send(sql, params, text))


def request(sql, params, text=True):
    return json.dumps({'sql': sql, 'params': params, 'format': 'tsv' if text else 'null'}).encode()


def native(sql, params, port=PRIVATE, **settings):
    """The URL and body of a ClickHouse query, for the load generator."""
    from engines import SETTINGS
    query = SETTINGS | settings | {f'param_{k}': v for k, v in params.items()}
    return f'http://127.0.0.1:{port}/?' + urllib.parse.urlencode(query | {'default_format': 'TabSeparated'}), sql


def copy_tables(names):
    """Copy the files of finished tables from the shared server and attach them here."""
    shared, private = ClickHouse(SHARED), ClickHouse(PRIVATE)
    for name in names:
        if private.query(f"EXISTS TABLE tracedb.{name}").strip() == '1':
            continue
        private.query(shared.query(f'SHOW CREATE TABLE tracedb.{name} FORMAT TSVRaw'))
        target = Path(private.query("SELECT data_paths[1] FROM system.tables WHERE database='tracedb' "
                                    f"AND name='{name}'").strip())
        parts = shared.query("SELECT name, path FROM system.parts WHERE active AND database='tracedb' "
                             f"AND table='{name}'").splitlines()
        for part, path in (line.split('\t') for line in parts):
            shutil.copytree(path, target / 'detached' / part)
            private.query(f"ALTER TABLE tracedb.{name} ATTACH PART '{part}'")
        same = [c.query(f'SELECT count() FROM tracedb.{name}') for c in (shared, private)]
        if same[0] != same[1]:
            raise ValueError(f'{name}: {same}')


LIBC = ctypes.CDLL(None, use_errno=True)
LIBC.mmap.restype = ctypes.c_void_p
LIBC.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
LIBC.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
LIBC.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p]


def cached(folders):
    """Return (bytes in the file cache, all bytes) for the files of some folders."""
    inside = total = 0
    for path in files(folders):
        size = path.stat().st_size
        if not size:
            continue
        with path.open('rb') as f:
            at = LIBC.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, f.fileno(), 0)
            if at in (None, ctypes.c_void_p(-1).value):
                raise OSError(ctypes.get_errno(), path)
            pages = ctypes.create_string_buffer((size + mmap.PAGESIZE - 1) // mmap.PAGESIZE)
            if LIBC.mincore(at, size, pages):
                raise OSError(ctypes.get_errno(), path)
            LIBC.munmap(at, size)
        inside += sum(byte & 1 for byte in pages.raw) * mmap.PAGESIZE
        total += size
    return min(inside, total), total


def forget(folders):
    """Ask Linux to drop these files from its cache. This needs no root rights."""
    for path in files(folders):
        with path.open('rb') as f:
            os.fsync(f.fileno())
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def files(folders):
    return [p for folder in folders for p in Path(folder).rglob('*') if p.is_file()]
