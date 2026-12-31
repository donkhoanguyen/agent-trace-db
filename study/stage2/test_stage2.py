"""Test the Stage 2 comparison on made-up steps. This does not contact the real server.

Run from the repo root: python3 -B study/stage2/test_stage2.py
Set CLICKHOUSE if the program is not at .local/bin/clickhouse. Set TRACESTORE to test the
Rust program too. The test starts its own ClickHouse server in a temporary folder.
"""
import contextlib
import csv
import io
import json
import os
import socket
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

import bench
import cases
import check
import summary
from engines import Answer, ClickHouse, Tracestore

import smoke  # noqa: E402  cases.py adds study/iceberg to the path
import tables  # noqa: E402

ROOT = cases.ROOT
BIN = os.environ.get('CLICKHOUSE', str(ROOT / '.local/bin/clickhouse'))
TRACESTORE = os.environ.get('TRACESTORE')
# Spread the smoke test's 2,000 steps over 200 minutes, so there are enough periods to choose from.
# Half of the runs repeat a growing list of messages, like real inputs.
TEXT = "concat('caf\\u00e9\\t', repeat('history\\n', s))"
LIST = """concat('[', arrayStringConcat(arrayMap(i -> concat('{"role": "user", "content": "step ',
          toString(i), '"}'), range(s + 1)), ', '), ']')"""
ROWS = smoke.ROWS.replace('number * 300', 'number * 6000').replace(TEXT, f'if(t % 2, {TEXT}, {LIST})')


# A store with the documented layout: cut each input after its third byte and number the pieces.
STEPS = """SELECT * EXCEPT (n, input_messages),
    if(input_messages IS NULL, [], [2 * n, 2 * n + 1]) AS input_pieces FROM
    (SELECT *, toInt64(countIf(input_messages IS NOT NULL) OVER (ORDER BY trace_id, start_time, span_id
                       ROWS UNBOUNDED PRECEDING)) - 1 AS n FROM tracedb.spans_trace)"""


def write_store(client, folder):
    fields = client("SELECT name FROM system.columns WHERE database='tracedb' AND table='iceberg_trace' "
                    'ORDER BY position').split()
    order = 'ORDER BY trace_id, start_time, span_id'
    columns = ', '.join('input_pieces' if f == 'input_messages' else f for f in fields)
    small = client("SELECT name FROM system.columns WHERE database='tracedb' AND table='split_time' "
                   'ORDER BY position').split()
    for name, sql in {
        'steps': f'SELECT {columns} FROM ({STEPS}) {order}',
        'pieces': f"""SELECT trace_id, toInt64(input_pieces[1] + p.1) AS piece_id, p.2 AS text FROM (
                        SELECT trace_id, start_time, span_id, input_pieces, input_messages
                        FROM ({STEPS}) AS a JOIN tracedb.spans_trace AS b USING (trace_id, start_time, span_id)
                        WHERE input_messages IS NOT NULL)
                    ARRAY JOIN [(0, substring(assumeNotNull(input_messages), 1, 3)),
                                (1, substring(assumeNotNull(input_messages), 4))] AS p
                    ORDER BY piece_id""",
        'summary': f'SELECT {", ".join(small)} FROM tracedb.split_time ORDER BY start_time, trace_id, span_id',
    }.items():
        client(f"INSERT INTO FUNCTION file('{folder}/{name}.parquet') {sql}")


def rows(text):
    return list(csv.DictReader(io.StringIO(text), delimiter='\t'))


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def setUpModule():
    """Start a server with the same config, tables and Iceberg copy as the real one."""
    global PORT, DATA
    folder = tempfile.TemporaryDirectory(prefix='tracedb-stage2-')
    unittest.addModuleCleanup(folder.cleanup)
    DATA = Path(folder.name)
    (DATA / 'input').mkdir()
    tcp, PORT = free_port(), free_port()
    env = os.environ | {'TRACEDB_DB': f'{DATA}/db/', 'TRACEDB_INPUT': f'{DATA}/input/',
                        'TRACEDB_LOG': f'{DATA}/server.log'}
    server = subprocess.Popen(
        [BIN, 'server', f'--config-file={ROOT}/scripts/clickhouse.xml', '--',
         f'--tcp_port={tcp}', f'--http_port={PORT}', '--keep_alive_timeout=1'],
        cwd=DATA, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop():
        server.terminate()
        server.wait(60)
    unittest.addModuleCleanup(stop)
    for _ in range(300):
        with contextlib.suppress(OSError), socket.create_connection(('127.0.0.1', PORT)):
            break
        if server.poll() is not None:
            raise RuntimeError('ClickHouse did not start')
        time.sleep(0.1)

    def client(sql, flags=(), /, **params):
        return subprocess.run(
            [BIN, 'client', '--host=127.0.0.1', f'--port={tcp}', '-q', sql, *flags,
             *(f'--param_{k}={v}' for k, v in params.items())],
            check=True, stdout=subprocess.PIPE, text=True).stdout

    client('CREATE DATABASE tracedb')
    client((ROOT / 'sql/spans.sql').read_text() + (ROOT / 'sql/by_trace.sql').read_text(),
           table='spans_trace')
    client((ROOT / 'sql/text_index.sql').read_text(), table='spans_trace')
    client(ROWS, table='spans_trace')
    # 80 runs, so that every size group keeps some after it gives up the ten largest.
    client(ROWS.replace("leftPad(toString(t), 4, '0')", "leftPad(toString(t + 40), 4, '0')"),
           table='spans_trace')
    # Fewer matches than the limit of 20.
    client(ROWS.replace("leftPad(toString(t), 4, '0')", "leftPad(toString(t + 80), 4, '0')")
           .replace("'an error here'", "'a walrus here'") + ' WHERE t = 7', table='spans_trace')
    client('OPTIMIZE TABLE tracedb.spans_trace FINAL')
    for statement in (ROOT / 'study/split/schema.sql').read_text().split(';'):
        if statement.strip():
            client(statement)
    # Several files, as in the full copy.
    tables.create(client, 'trace', DATA / 'input/iceberg/iceberg_trace',
                  iceberg_insert_max_sort_buffer_bytes=20000, max_block_size=100,
                  min_insert_block_size_bytes=0, optimize_read_in_order=0)
    write_store(client, 'made_up')
    pin = json.loads((DATA / 'input/iceberg/iceberg_trace/metadata/v2.metadata.json').read_text())
    (DATA / 'input/made_up/store.json').write_text(json.dumps(
        dict(snapshot=pin['current-snapshot-id'], rows=4050, shared_messages=True)))


class ClickHouseClient(unittest.TestCase):
    def setUp(self):
        self.engine = ClickHouse(PORT)
        self.addCleanup(self.engine.close)

    def test_counts_rows_and_bytes_of_the_answer(self):
        answer = self.engine.run("SELECT 'a\\nb' FROM numbers({n:UInt8})", {'n': 3})
        self.assertEqual((answer.rows, answer.size), (3, 15))

    def test_null_output_sends_nothing(self):
        answer = self.engine.run('SELECT number FROM numbers(9)', {}, text=False)
        self.assertEqual((answer.rows, answer.size), (0, 0))

    def test_reports_a_bad_query(self):
        with self.assertRaisesRegex(RuntimeError, 'missing_table'):
            self.engine.run('SELECT * FROM missing_table', {})

    def test_reports_an_error_after_the_first_rows(self):
        with self.assertRaises(Exception):
            self.engine.run('SELECT number, throwIf(number = 5000000) FROM numbers(9000000)', {})

    def test_works_again_after_a_broken_answer(self):
        with contextlib.suppress(Exception):
            self.engine.run('SELECT number, throwIf(number = 5000000) FROM numbers(9000000)', {})
        self.assertEqual(self.engine.query('SELECT 1'), '1\n')

    def test_works_after_the_server_closes_an_idle_connection(self):
        self.engine.query('SELECT 1')
        time.sleep(3)
        self.assertEqual(self.engine.query('SELECT 1'), '1\n')


STUB = '''#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if request['sql'] == 'die':
        sys.exit(3)
    if request['sql'] == 'fail':
        print('2\\na', '0', json.dumps({'error': 'broken file'}), sep='\\n', flush=True)
        continue
    parts = ['a\\n', 'b\\nc\\n'] if request['format'] == 'tsv' else []
    for part in parts:
        print(len(part), part, sep='\\n', end='')
    print('0', json.dumps({'rows': 3}), sep='\\n', flush=True)
'''


class TracestoreClient(unittest.TestCase):
    connection = 'pipe'

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        stub = Path(folder.name) / 'stub'
        stub.write_text(STUB)
        stub.chmod(0o755)
        self.engine = Tracestore(stub, 'store', connection=self.connection)

    def test_joins_the_parts_of_an_answer(self):
        answer = self.engine.run('ok', {})
        self.assertEqual((answer.rows, answer.size), (3, 6))
        self.engine.close()

    def test_null_output_still_reports_its_rows(self):
        answer = self.engine.run('ok', {}, text=False)
        self.assertEqual((answer.rows, answer.size), (3, 0))
        self.engine.close()

    def test_an_error_does_not_break_the_next_query(self):
        with self.assertRaisesRegex(RuntimeError, 'broken file'):
            self.engine.run('fail', {})
        self.assertEqual(self.engine.run('ok', {}).rows, 3)
        self.engine.close()

    def test_says_when_the_program_stops(self):
        with self.assertRaisesRegex(RuntimeError, 'stopped with exit code 3'):
            self.engine.run('die', {})


class TracestoreOverTcp(TracestoreClient):
    connection = 'tcp'


class Fake:
    """Give fixed answers and remember which design ran."""

    def __init__(self, rows=2, digest='same'):
        self.answer, self.calls = Answer(1.0, digest, 10, rows), []

    def run(self, sql, params, text=True, **settings):
        self.calls.append(sql)
        return self.answer


class Measure(unittest.TestCase):
    def measure(self, engines, rows=2, repeats=3):
        plans = {name: (name, name, {}) for name in engines}
        out = []
        with contextlib.redirect_stderr(io.StringIO()):
            bench.measure(engines, 'full', plans, [('q1', rows, {})], repeats, out.append)
        return [dict(zip(bench.FIELDS, row)) for row in out]

    def test_leaves_out_the_warmup(self):
        found = self.measure({'a': Fake()})
        self.assertEqual([(r['repeat'], r['output']) for r in found],
                         [(n, output) for n in (1, 2, 3) for output in ('text', 'none')])

    def test_changes_which_design_runs_first(self):
        shared = Fake()
        self.measure({'a': shared, 'b': shared}, repeats=1)
        self.assertEqual(shared.calls, ['a', 'a', 'b', 'b', 'b', 'b', 'a', 'a'])

    def test_stops_when_answers_differ(self):
        with self.assertRaisesRegex(ValueError, 'different answer'):
            self.measure({'a': Fake(), 'b': Fake(digest='other')})

    def test_accepts_no_rows_only_when_expected(self):
        self.assertTrue(self.measure({'a': Fake(rows=0)}, rows=0))
        with self.assertRaisesRegex(ValueError, '0 rows, expected some'):
            self.measure({'a': Fake(rows=0)}, rows=None)

    def test_stops_when_every_design_misses_a_step(self):
        with self.assertRaisesRegex(ValueError, '2 rows, expected 5'):
            self.measure({'a': Fake(), 'b': Fake()}, rows=5)


class Summary(unittest.TestCase):
    def test_counts_each_item_once(self):
        fields = dict(question='full', design='d', output='text', answer_bytes=7)
        times = {0: ('q1', [1, 2, 90]), 1: ('q2', [10, 11, 12]), 2: ('q2', [20, 30, 40])}
        data = [fields | dict(item=item, bucket=bucket, rows=item + 1, ms=ms)
                for item, (bucket, values) in times.items() for ms in values]
        found = {r['bucket']: r for r in summary.summarize(data)}
        self.assertEqual(list(found), ['all', 'q1', 'q2'])
        self.assertEqual((found['all']['items'], found['all']['median_ms']), (3, '11.00'))
        self.assertEqual((found['q2']['median_ms'], found['q2']['max_ms']), ('20.50', '30.00'))
        self.assertEqual((found['all']['min_rows'], found['all']['max_rows']), (1, 3))


class Check(unittest.TestCase):
    def setUp(self):
        self.engine = ClickHouse(PORT)
        self.addCleanup(self.engine.close)
        self.metadata = DATA / 'input/iceberg/iceberg_trace/metadata/v2.metadata.json'

    def store(self, **changes):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        snapshot = json.loads(self.metadata.read_text())['current-snapshot-id']
        manifest = dict(snapshot=snapshot, rows=4050, shared_messages=True) | changes
        (Path(folder.name) / 'store.json').write_text(json.dumps(manifest))
        return Path(folder.name)

    def test_accepts_the_same_snapshot(self):
        pin = check.snapshot(self.engine, self.metadata, {self.store(): True})
        self.assertEqual(pin, json.loads(self.metadata.read_text())['current-snapshot-id'])

    def test_rejects_a_store_that_differs(self):
        for changes, message in [(dict(snapshot=5), 'snapshot'), (dict(rows=1999), 'rows'),
                                 (dict(shared_messages=False), 'shared_messages')]:
            with self.subTest(message), self.assertRaisesRegex(ValueError, message):
                check.snapshot(self.engine, self.metadata, {self.store(**changes): True})

    def test_rejects_another_metadata_file(self):
        other = self.store() / 'v2.metadata.json'
        other.write_text(json.dumps({'current-snapshot-id': 5}))
        with self.assertRaisesRegex(ValueError, 'snapshot'):
            check.snapshot(self.engine, other, {})

    def test_sees_a_changed_file(self):
        store = self.store()
        before = check.checksums([store])
        self.assertEqual(before, check.checksums([store]))
        (store / 'store.json').write_text('{}')
        self.assertNotEqual(before, check.checksums([store]))

    def test_sizes_cover_every_design(self):
        store = self.store()
        (store / 'pieces.parquet').write_bytes(b'x' * 100)
        found = {(r['design'], r['part']): r for r in check.sizes(self.engine, {'store': store})}
        self.assertEqual(found['store', 'pieces.parquet']['bytes'], 100)
        full = found['clickhouse_split', 'spans_trace']
        self.assertTrue(0 < full['word_index_bytes'] < full['bytes'])
        self.assertEqual(found['clickhouse_split', 'split_time']['word_index_bytes'], 0)
        files = (DATA / 'input/iceberg/iceberg_trace/data').iterdir()
        self.assertEqual(found['iceberg', 'data files']['bytes'], sum(f.stat().st_size for f in files))


class EndToEnd(unittest.TestCase):
    def bench(self, *flags):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        out = Path(folder.name) / 'out'
        with contextlib.redirect_stderr(io.StringIO()):
            bench.main(['--data', str(DATA), '--port', str(PORT), '--out', str(out), '--traces', '1',
                        '--rounds', '1', '--repeats', '1', *flags])
        return out

    def test_clickhouse_designs_agree_on_every_question(self):
        out = self.bench('--store', 'made_up',
                         '--designs', 'clickhouse_split', 'clickhouse_iceberg', 'clickhouse_store')
        found = rows((out / 'measurements.tsv').read_text())
        self.assertEqual({r['question'] for r in found}, set(bench.QUESTIONS))
        self.assertEqual({r['design'] for r in found},
                         {'clickhouse_split', 'clickhouse_split_no_index', 'clickhouse_iceberg', 'clickhouse_store'})
        self.assertNotIn('clickhouse_store', {r['design'] for r in found if r['question'] == 'token'})
        self.assertEqual({r['rows'] for r in found if r['question'] == 'full'}, {'50'})
        self.assertEqual(len({r['item'] for r in found if r['question'] == 'window'}), 16)
        # A full page of 20 lets a program stop early. The rare word must not fill it.
        self.assertEqual({r['rows'] for r in found if r['question'] == 'token'}, {'20'})
        self.assertTrue(all(0 < int(r['rows']) < 20 for r in found if r['question'] == 'rare'))
        self.assertIn('rare', {r['question'] for r in found})
        self.assertTrue(rows((out / 'summary.tsv').read_text()))
        self.assertTrue(rows((out / 'sizes.tsv').read_text()))
        environment = json.loads((out / 'environment.json').read_text())
        self.assertTrue(environment['snapshot'])
        self.assertNotIn(str(Path.home()), json.dumps(environment))

    def test_never_replaces_old_results(self):
        out = self.bench('--designs', 'clickhouse_split', '--questions', 'stats')
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            bench.main(['--data', str(DATA), '--port', str(PORT), '--out', str(out)])

    @unittest.skipUnless(TRACESTORE, 'TRACESTORE is not set')
    def test_all_designs_agree_on_every_question(self):
        metadata = DATA / 'input/iceberg/iceberg_trace/metadata/v2.metadata.json'
        for name, flags in [('store', []), ('store_whole', ['--whole-inputs'])]:
            subprocess.run([TRACESTORE, '--store', DATA / 'input' / name, 'build', '--from', metadata,
                            *flags], check=True, stdout=subprocess.DEVNULL)
        out = self.bench('--tracestore', TRACESTORE)
        found = rows((out / 'measurements.tsv').read_text())
        for question in bench.QUESTIONS:
            expected = set(cases.variants(question, 'store', 1))
            self.assertEqual({r['design'] for r in found if r['question'] == question}, expected)


if __name__ == '__main__':
    unittest.main()
