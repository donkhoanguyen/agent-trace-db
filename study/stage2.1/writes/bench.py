"""Add the same steps to tracestore and to ClickHouse, and time writes, merges and queries.

Run `prepare` once, then the other tests. Each test checks that both programs give the
same answers before it accepts a time.
"""
import argparse
import csv
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(ROOT / 'study/stage2')]
import cases  # noqa: E402
from engines import ClickHouse, Tracestore  # noqa: E402

# The last 126,000 steps by start time arrive later. The rest is the first build.
LATER, SMALL = 126_000, 1000
# (steps in a batch, batches). Use the first 122,000 later steps once.
SIZES = [(100, 20), (1000, 20), (10_000, 5), (50_000, 1)]
KEY = '(start_time, trace_id, span_id)'
PREFIX = 'stage21_writes_'
QUERIES = ['trace', 'full', 'window', 'stats', 'sessions']
WINDOW = dict(start='2026-01-28 14:58:00', end='2026-01-28 15:03:00')


class Peak:
    """The largest size of some folders while other work runs."""

    def __init__(self, folders):
        self.folders, self.bytes, self.done = folders, 0, threading.Event()
        self.thread = threading.Thread(target=self.watch)

    def watch(self):
        while not self.done.wait(0.05):
            self.bytes = max(self.bytes, sum(map(size, self.folders)))

    def __enter__(self):
        self.bytes = sum(map(size, self.folders))
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()


class Test:
    def __init__(self, args):
        self.data, self.out, self.binary = args.data, args.out, args.tracestore
        self.auto = getattr(args, 'auto', False)
        self.files = args.data / f'{PREFIX}files'
        self.http = ClickHouse(args.port)
        self.out.mkdir(parents=True, exist_ok=True)

    def ch(self, sql, **params):
        return self.http.query(sql, (), **params)

    def store(self, name):
        return self.data / f'{PREFIX}{name}'

    def fresh(self, name):
        """A new copy of the first build. Parts never change, so links are safe."""
        shutil.rmtree(self.store(name), ignore_errors=True)
        shutil.copytree(self.store('base'), self.store(name), copy_function=os.link)
        return self.store(name)

    def run(self, store, *args):
        """Run one command. Return its answer, seconds, peak memory and peak disk use."""
        if args[0] == 'append' and not self.auto:
            args = (*args, '--no-auto-merge')
        with Peak([store]) as peak:
            start = time.perf_counter()
            process = subprocess.Popen([self.binary, '--store', store, *map(str, args)],
                                       stdout=subprocess.PIPE, text=True)
            text = process.stdout.read()
            _, status, usage = os.wait4(process.pid, 0)
            seconds = time.perf_counter() - start
        process.returncode = os.waitstatus_to_exitcode(status)
        if process.returncode:
            raise RuntimeError(f'{args} failed')
        return text, seconds, usage.ru_maxrss * 1024, peak.bytes

    def tables(self, name, index=True, sync=True):
        """The split design: the full table, and the small table that a view keeps up to date."""
        self.drop(name)
        full, small, view = (f'{PREFIX}{name}_{kind}' for kind in ('trace', 'time', 'view'))
        tail = f'SETTINGS fsync_after_insert={int(sync)}, fsync_part_directory={int(sync)}'
        spans = (ROOT / 'sql/spans.sql').read_text().rstrip()
        self.ch(f'{spans} ORDER BY (trace_id, start_time, span_id) {tail}', table=full)
        if index:
            self.ch((ROOT / 'sql/text_index.sql').read_text(), table=full)
        schema = (ROOT / 'study/split/schema.sql').read_text().split(';')
        self.ch(f'{schema[0]} {tail}'.replace('tracedb.split_time', f'tracedb.{small}'))
        fields = re.search(r'SELECT (.*?)\nFROM', schema[1], re.S)[1]
        self.ch(f'CREATE MATERIALIZED VIEW tracedb.{view} TO tracedb.{small} AS SELECT {fields} FROM tracedb.{full}')
        return full, small

    def drop(self, name):
        for kind in ('view', 'trace', 'time'):
            self.ch(f'DROP TABLE IF EXISTS tracedb.{PREFIX}{name}_{kind} SYNC')

    def insert(self, table, path):
        """Send one Parquet file. The answer comes when both tables have the steps."""
        body = path.read_bytes()
        query = urllib.parse.urlencode(dict(
            query=f'INSERT INTO tracedb.{table} FORMAT Parquet', input_format_parquet_case_insensitive_column_matching=0))
        self.http.connect()
        start = time.perf_counter()
        self.http.http.request('POST', f'/?{query}', body)
        reply = self.http.http.getresponse()
        text = reply.read()
        if reply.status != 200:
            raise RuntimeError(text.decode()[:2000])
        return time.perf_counter() - start

    def disk(self, name):
        where = f"database='tracedb' AND table IN ('{PREFIX}{name}_trace', '{PREFIX}{name}_time')"
        found = self.ch(f'SELECT count(), sum(bytes_on_disk) FROM system.parts WHERE {where} AND active')
        return tuple(map(int, found.split()))

    def folders(self, name):
        """Where ClickHouse keeps the files of the two tables."""
        found = self.ch(f"""SELECT arrayJoin(data_paths) FROM system.tables
            WHERE database='tracedb' AND name IN ('{PREFIX}{name}_trace', '{PREFIX}{name}_time')""")
        return [Path(line) for line in found.splitlines()]

    def writer(self, name, fields):
        file = (self.out / f'{name}.tsv').open('w')
        out = csv.writer(file, delimiter='\t', lineterminator='\n')
        out.writerow(fields)

        def write(*row):
            out.writerow([f'{value:.4f}' if isinstance(value, float) else value for value in row])
            file.flush()
        return write

    def fill(self, name, index=True, sync=True):
        """Load the steps of the first build into ClickHouse and let it finish merging."""
        full, small = self.tables(name, index, sync)
        cut = (self.files / 'cut').read_text()
        self.ch(f'INSERT INTO tracedb.{full} SELECT * FROM tracedb.spans_trace WHERE {KEY} < {cut} '
                'SETTINGS max_threads=2, max_block_size=1024')
        for table in (full, small):
            self.ch(f'OPTIMIZE TABLE tracedb.{table} FINAL')
        return full, small


def size(folder):
    total = 0
    for path, _, names in os.walk(folder):
        for name in names:
            try:
                total += os.stat(os.path.join(path, name)).st_size
            except FileNotFoundError:
                pass  # A merge deletes files while we look.
    return total


def questions(full, small, runs):
    """Yield (name, item, SQL and settings for both programs)."""
    for name in QUERIES:
        ours = cases.datafusion(name, 'summary' if name == 'window' else 'spans')
        if name == 'window':
            theirs = cases.clickhouse(name, small, '')
        else:
            theirs = cases.clickhouse(name, 'spans_trace', '').replace('spans_trace', full)
        examples = [WINDOW] if name == 'window' else [cases.PARAMS.get(name, {})]
        if name in ('trace', 'full'):
            examples = [dict(trace=run) for run in runs]
        for item, params in enumerate(examples):
            yield name, item, ours, theirs, params


def ask(test, engine, full, small, runs, repeats, write, *label):
    """Time every question on both programs and compare the answers."""
    for name, item, ours, theirs, params in questions(full, small, runs):
        for repeat in range(repeats + 1):
            answers = {'tracestore': engine.run(ours, params), 'clickhouse': test.http.run(theirs, params)}
            if len({answer.digest for answer in answers.values()}) != 1:
                raise ValueError(f'{label} {name} {params}: different answers')
            if repeat:  # The first one warms the files.
                for program, answer in answers.items():
                    write(*label, name, item, program, repeat, answer.ms, answer.size)


def prepare(test):
    test.files.mkdir(exist_ok=True)
    cut = test.ch(f'SELECT {KEY} FROM tracedb.split_time ORDER BY {KEY} DESC LIMIT 1 OFFSET {LATER - 1}').strip()
    (test.files / 'cut').write_text(cut)
    # An Iceberg table is the normal source of a first build.
    test.ch(f'DROP TABLE IF EXISTS tracedb.{PREFIX}iceberg SYNC')
    path = test.data / f'{PREFIX}iceberg'
    shutil.rmtree(path, ignore_errors=True)
    flags = 'allow_insert_into_iceberg=1, write_full_path_in_iceberg_metadata=1'
    table = (ROOT / 'study/iceberg/table.sql').read_text()
    test.http.run(f'{table} ORDER BY (trace_id, start_time, span_id)',
                  dict(table=f'{PREFIX}iceberg', path=f'{path}/'), allow_insert_into_iceberg=1,
                  write_full_path_in_iceberg_metadata=1)
    test.ch(f'INSERT INTO tracedb.{PREFIX}iceberg SELECT * FROM tracedb.spans_trace WHERE {KEY} < {cut} '
            f'ORDER BY trace_id, start_time, span_id SETTINGS {flags}, max_threads=1, max_insert_threads=1, '
            'max_block_size=256, min_insert_block_size_bytes=67108864, min_insert_block_size_rows=0')
    shutil.rmtree(test.store('base'), ignore_errors=True)
    [metadata] = path.glob('metadata/v2.metadata.json')
    text, seconds, *_ = test.run(test.store('base'), 'build', '--from', metadata)
    print(f'First build: {seconds:.1f} s', text)
    # The later steps, by start time. Different batch sizes use different steps.
    keys = [tuple(line.split('\t')) for line in test.ch(
        f"SELECT start_time, trace_id, span_id FROM tracedb.split_time WHERE {KEY} >= {cut} ORDER BY {KEY}").splitlines()]
    assert len(keys) == LATER
    write = test.writer('batches', ['file', 'steps', 'parquet_bytes', 'text_bytes'])
    plan, start = [], 0
    for count, batches in SIZES:
        for i in range(batches):
            plan.append((f'size{count}-{i:03}', start, start + count))
            start += count
    plan += [(f'small-{i:03}', at, at + SMALL) for i, at in enumerate(range(0, LATER, SMALL))]
    for name, start, end in plan:
        low, high = ("('{}', '{}', '{}')".format(*key) for key in (keys[start], keys[end - 1]))
        file = test.files / f'{name}.parquet'
        where = f"FROM tracedb.spans_trace WHERE {KEY} BETWEEN {low} AND {high}"
        _, parts = test.http.send(f'SELECT * {where} ORDER BY {KEY} FORMAT Parquet', {})
        file.write_bytes(b''.join(parts))
        # Uncompressed bytes of all fields, as ClickHouse counts them.
        text = test.ch(f'SELECT count(), sum(byteSize(*)) {where}').split()
        assert int(text[0]) == end - start, (name, text)
        write(name, end - start, file.stat().st_size, int(text[1]))


def batches(test, kind):
    with (test.out / 'batches.tsv').open() as file:
        for row in csv.DictReader(file, delimiter='\t'):
            if row['file'].startswith(kind + '-'):
                yield test.files / f"{row['file']}.parquet", int(row['steps']), int(row['text_bytes'])


def append(test):
    """The same files into every design. Each one waits until the steps are safe to read."""
    write = test.writer('append', ['design', 'batch_steps', 'batch', 'text_bytes', 'seconds', 'peak_memory'])
    # Check every key in order against the source after each batch size.
    expected = {}
    total = 626_278 - LATER
    store = test.fresh('append')
    engine = Tracestore(test.binary, store)
    keys = 'SELECT trace_id, span_id FROM {} ORDER BY start_time, trace_id, span_id'
    for count, number in SIZES:
        for i, (path, steps, text) in enumerate(batches(test, f'size{count}')):
            result, seconds, memory, _ = test.run(store, 'append', '--from', path)
            assert json.loads(result)['added'] == steps
            write('tracestore', count, i, text, seconds, memory)
        total += count * number
        expected[count] = test.http.run(keys.format('split_time') + f' LIMIT {total}', {}).digest
        assert engine.run(keys.format('spans'), {}).digest == expected[count]
    engine.close()
    shutil.rmtree(store)
    for index in (True, False):
        for sync in (True, False):
            name = f"clickhouse{'' if index else '_no_index'}{'' if sync else '_no_sync'}"
            full, small = test.fill('append', index, sync)
            for count, _ in SIZES:
                for i, (path, steps, text) in enumerate(batches(test, f'size{count}')):
                    write(name, count, i, text, test.insert(full, path), 'NA')
                for table in (full, small):
                    assert test.http.run(keys.format(table), {}).digest == expected[count]
    test.drop('append')


def runs(test):
    """Three runs of different sizes from the first build, and three that arrive in many batches."""
    cut = (test.files / 'cut').read_text()
    out = []
    for where in (f'max({KEY}) < {cut}', f'min({KEY}) >= {cut}'):
        found = test.ch(f'''SELECT trace_id FROM (SELECT trace_id, ntile(3) OVER (ORDER BY count(), trace_id) AS third
            FROM tracedb.split_time GROUP BY trace_id HAVING {where})
            ORDER BY third, cityHash64(trace_id) LIMIT 1 BY third''').split()
        assert len(found) == 3, found
        out += found
    return out


def grow(test):
    """Add small parts one by one. Time the questions on the way, then merge."""
    stops = [0, 1, 5, 10, 25, 50, 100, LATER // SMALL]
    times = test.writer('parts', ['later_parts', 'clickhouse_parts', 'question', 'item', 'program', 'repeat', 'ms', 'bytes'])
    writes = test.writer('grow', ['program', 'batch', 'seconds', 'parts', 'disk_bytes', 'peak_memory'])
    merges = test.writer('merge', ['program', 'what', 'seconds', 'before_bytes', 'peak_bytes', 'after_bytes', 'peak_memory'])
    bounds = test.writer('bounds', ['batches', 'parts', 'item', 'outside_range']) if test.auto else None
    store, chosen = test.fresh('grow'), runs(test)
    full, small = test.fill('grow')
    engine = Tracestore(test.binary, store)
    files = [path for path, *_ in batches(test, 'small')]
    for i in range(len(files) + 1):
        if i in stops:
            ask(test, engine, full, small, chosen, 5, times, i, test.disk('grow')[0])
            if bounds:
                # How many scans could a minimum and maximum run ID rule out?
                listing = json.loads((store / 'store.json').read_text())
                ranges = []
                for part in listing.get('parts', [dict(folder='.')]):
                    path = (store / part['folder'] / 'summary.parquet').relative_to(test.data)
                    ranges.append(test.ch(f"SELECT min(trace_id), max(trace_id) FROM file('{path}')").split())
                for item, run in enumerate(chosen):
                    bounds(i, len(ranges), item, sum(not low <= run <= high for low, high in ranges))
        if i < len(files):
            text, seconds, memory, _ = test.run(store, 'append', '--from', files[i])
            writes('tracestore', i, seconds, json.loads(text)['parts'], size(store), memory)
            seconds = test.insert(full, files[i])
            writes('clickhouse', i, seconds, *test.disk('grow'), 'NA')
    engine.close()  # Hard links in the copy share reader locks with the original.
    metadata = test.data / 'iceberg/iceberg_trace/metadata/v2.metadata.json'
    print(test.run(store, 'verify', '--from', metadata)[0])
    many = store.with_name(store.name + '_many')
    shutil.rmtree(many, ignore_errors=True)
    shutil.copytree(store, many, copy_function=os.link)
    before = size(many)
    before_small = len(json.loads((many / 'store.json').read_text())['parts'])
    text, seconds, memory, peak = test.run(many, 'compact', '--below', 50)
    assert 2 <= json.loads(text)['parts'] <= (before_small if test.auto else 2)
    merges('tracestore', 'small parts', seconds, before, peak, size(many), memory)
    engine_many = Tracestore(test.binary, many)
    ask(test, engine_many, full, small, chosen, 5, times, 'small parts merged', test.disk('grow')[0])
    engine_many.close()
    shutil.rmtree(many)
    before = size(store)
    engine = Tracestore(test.binary, store)
    assert engine_count(engine, 'SELECT count(*) FROM spans') == 626_278
    before_parts = len(json.loads((store / 'store.json').read_text())['parts'])
    # The program that answers queries still has the old parts open, so they stay.
    text, seconds, memory, peak = test.run(store, 'compact')
    assert json.loads(text)['cleaned']['in_use'] == before_parts
    merges('tracestore', 'all parts, reader open', seconds, before, peak, size(store), memory)
    ask(test, engine, full, small, chosen, 1, lambda *_: None)
    assert json.loads(test.run(store, 'compact')[0])['cleaned']['in_use'] == 0
    merges('tracestore', 'after the reader moved on', 0, before, size(store), size(store), 0)
    before = sum(map(size, test.folders('grow')))
    with Peak(test.folders('grow')) as peak:
        start = time.perf_counter()
        for table in (full, small):
            test.ch(f'OPTIMIZE TABLE tracedb.{table} FINAL')
        seconds = time.perf_counter() - start
    # `after` leaves out the old files. ClickHouse deletes them some minutes later.
    merges('clickhouse', 'all parts', seconds, before, peak.bytes, test.disk('grow')[1], 'NA')
    ask(test, engine, full, small, chosen, 5, times, 'all merged', test.disk('grow')[0])
    engine.close()
    print(test.run(store, 'verify', '--from', metadata)[0])
    shutil.rmtree(store)
    test.drop('grow')


def live(test):
    """Ask questions while one batch of 1,000 steps arrives each second."""
    write = test.writer('live', ['program', 'writer', 'question', 'ms', 'seconds_since_start'])
    lag = test.writer('live_writes', ['program', 'batch', 'started', 'seconds'])
    files, chosen = [path for path, *_ in batches(test, 'small')][:100], runs(test)
    full, small = test.fill('live')
    store = test.fresh('live')
    # These runs ended before the cut. Their exact answers are known during every write.
    plan = [(name, sql, theirs, params, test.http.run(theirs, params).digest)
            for name, _, sql, theirs, params in questions(full, small, chosen[:3])
            if name in ('trace', 'full', 'window')]
    count = {'tracestore': 'SELECT count(*) FROM spans', 'clickhouse': f'SELECT count() FROM {full}'}
    merging = []

    def ours(i, path):
        test.run(store, 'append', '--from', path)
        if not test.auto and i % 20 == 19:  # Original manual schedule.
            merging.append(subprocess.Popen([test.binary, '--store', store, 'compact', '--below', '50'],
                                            stdout=subprocess.DEVNULL))

    engine = Tracestore(test.binary, store)
    for program, reader, add in [('tracestore', engine, ours),
                                 ('clickhouse', ClickHouse(test.http.http.port), lambda _, path: test.insert(full, path))]:
        for state in ('idle', 'writing'):
            begin, errors = time.perf_counter(), []

            def feed():
                try:
                    for i, path in enumerate(files):
                        time.sleep(max(0, begin + i - time.perf_counter()))
                        start = time.perf_counter()
                        add(i, path)
                        lag(program, i, start - begin, time.perf_counter() - start)
                except BaseException as error:
                    errors.append(error)

            feeder = threading.Thread(target=feed if state == 'writing' else lambda: time.sleep(20))
            feeder.start()
            last = 626_278 - LATER
            while feeder.is_alive():
                for name, sql, theirs, params, expected in plan:
                    answer = reader.run(sql if program == 'tracestore' else theirs, params)
                    assert answer.digest == expected, (program, name, params)
                    write(program, state, name, answer.ms, time.perf_counter() - begin)
                _, parts = reader.send(count[program], {}) if program == 'clickhouse' else (0, None)
                rows = int(b''.join(parts)) if parts else engine_count(engine, count[program])
                if rows < last or rows > 626_278 - LATER + len(files) * SMALL or rows % SMALL != (626_278 - LATER) % SMALL:
                    raise ValueError(f'{program} showed {rows} steps after {last}')
                last = rows
            feeder.join()
            if errors:
                raise errors[0]
            want = 626_278 - LATER + (len(files) * SMALL if state == 'writing' else 0)
            if program == 'clickhouse':
                assert int(reader.query(count[program])) == want
            else:
                assert engine_count(engine, count[program]) == want
    for process in merging:
        assert process.wait() == 0
    ask(test, engine, full, small, chosen, 1, lambda *_: None)
    engine.close()
    shutil.rmtree(store)
    test.drop('live')


def engine_count(engine, sql):
    """The answer itself, not only its digest."""
    engine.process.stdin.write(json.dumps({'sql': sql}).encode() + b'\n')
    engine.process.stdin.flush()
    text = b''
    while length := int(engine.line()):
        text += engine.process.stdout.read(length)
    status = json.loads(engine.line())
    assert 'error' not in status, status
    return int(text)


def kill(test):
    """Inject SIGKILL at selected system calls. Then read the store and retry."""
    write = test.writer('kill', ['command', 'call', 'number', 'steps_after', 'result'])
    path = test.files / 'size1000-000.parquet'
    calls = 'fsync,rename,renameat,renameat2,unlink,unlinkat,mkdir,mkdirat,openat,flock'
    for command in ('append', 'compact'):
        for call in calls.split(','):
            for number in range(1, 2000, 1 if call not in ('openat',) else 7):
                store = test.fresh('kill')
                start = 626_278 - LATER
                if command == 'compact':
                    test.run(store, 'append', '--from', path)
                args = ['append', '--from', path] if command == 'append' else ['compact', '--below', '50']
                if command == 'compact':
                    test.run(store, 'append', '--from', test.files / 'size1000-001.parquet')
                done = subprocess.run(['strace', '-f', '-qq', '-o', '/dev/null', '-e', f'trace={call}',
                                       '-e', f'inject={call}:signal=SIGKILL:when={number}',
                                       test.binary, '--store', store, *args], stdout=subprocess.DEVNULL)
                stopped = done.returncode in (-signal.SIGKILL, 128 + signal.SIGKILL)
                assert stopped or done.returncode == 0, done
                engine = Tracestore(test.binary, store)
                steps = engine_count(engine, 'SELECT count(*) FROM spans')
                short = engine_count(engine, 'SELECT count(*) FROM summary')
                engine.close()
                allowed = {start, start + 1000} if command == 'append' else {start + 2000}
                assert steps == short and steps in allowed, (command, call, number, steps, short)
                # The next writer must work without a repair, and add nothing twice.
                test.run(store, *args)
                engine = Tracestore(test.binary, store)
                final = engine_count(engine, 'SELECT count(*) FROM spans')
                engine.close()
                assert final == max(allowed), (command, call, number, final)
                write(command, call, number, steps, 'stopped' if stopped else 'finished')
                if not stopped:
                    break
    shutil.rmtree(test.store('kill'))


def interrupt(test):
    """Stop the first automatic merge after the fifth append is durable."""
    assert test.auto
    write = test.writer('interrupt', ['call', 'number', 'steps', 'parts', 'after_retry'])
    paths = [path for path, *_ in batches(test, 'small')][:5]
    # Linux arm64 uses renameat. Other platforms may use rename instead.
    call = 'renameat' if os.uname().machine == 'aarch64' else 'rename'
    for number in (3, 4):
        store = test.fresh('interrupt')
        for path in paths[:-1]:
            test.run(store, 'append', '--from', path)
        args = ['append', '--from', paths[-1]]
        done = subprocess.run(['strace', '-f', '-qq', '-o', '/dev/null', '-e', f'trace={call}',
                               '-e', f'inject={call}:signal=SIGKILL:when={number}',
                               test.binary, '--store', store, *args])
        assert done.returncode in (-signal.SIGKILL, 128 + signal.SIGKILL)
        parts = len(json.loads((store / 'store.json').read_text())['parts'])
        assert parts in (2, 6)
        rows = 626_278 - LATER + 5 * SMALL
        keys = 'SELECT trace_id, span_id FROM {} ORDER BY start_time, trace_id, span_id'
        expected = test.http.run(keys.format('split_time') + f' LIMIT {rows}', {}).digest
        engine = Tracestore(test.binary, store)
        assert engine.run(keys.format('spans'), {}).digest == expected
        result = json.loads(test.run(store, *args)[0])
        assert result['added'] == 0 and result['parts'] == 2
        assert engine.run(keys.format('spans'), {}).digest == expected
        engine.close()
        write(call, number, rows, parts, result['parts'])
        shutil.rmtree(store)


def clean(test):
    for name in ('append', 'grow', 'live'):
        test.drop(name)
    test.ch(f'DROP TABLE IF EXISTS tracedb.{PREFIX}iceberg SYNC')
    for path in test.data.glob(f'{PREFIX}*'):
        shutil.rmtree(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    tests = dict(prepare=prepare, append=append, grow=grow, live=live, kill=kill, interrupt=interrupt, clean=clean)
    parser.add_argument('test', choices=tests)
    parser.add_argument('--auto', action='store_true', help='use automatic merges instead of the original schedule')
    parser.add_argument('--data', type=Path, required=True, help='the folder .local/input of the ClickHouse server')
    parser.add_argument('--out', type=Path, default=ROOT / 'results/stage2.1/writes')
    parser.add_argument('--tracestore', type=Path, default=ROOT / 'target/release/tracestore')
    parser.add_argument('--port', type=int, default=19091)
    args = parser.parse_args()
    tests[args.test](Test(args))


if __name__ == '__main__':
    main()
