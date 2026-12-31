"""Check how often SWE-bench agents look at their own edits. Write totals only."""
import argparse
import csv
import json
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
WORKFLOWS = ROOT / 'study/workflows'
EXPECTED = {'spans': 626278, 'traces': 10581, 'sessions': 10573}


def ch(command, sql, output=None):
    with open(output or '/dev/null', 'wb') as file:
        subprocess.run(command, input=sql.encode(), stdout=file, check=True)


def extract(binary, folder, work):
    """Copy the SWE-bench tool calls to a private file. Reuse the kinds from the first study."""
    names = [line.split() for line in (ROOT / 'datasets/exgentic.sha256').read_text().splitlines()]
    subprocess.run(['sha256sum', '--check', '--quiet', str(ROOT / 'datasets/exgentic.sha256')], cwd=folder, check=True)
    source = f"{folder}/{{{','.join(name for _, name in names)}}}"
    with tempfile.TemporaryDirectory(prefix='db-', dir=work) as db:
        local = [binary, 'local', '--max_threads=1', '--max_memory_usage=4000000000', '--path', f'{db}/store']
        ch([*local, f'--param_input={source}'], """
            SELECT count() AS spans, uniqExact(trace) AS traces, uniqExact(session_id) AS sessions
            FROM (SELECT session_id, s.trace_id AS trace FROM file({input:String}, Parquet) ARRAY JOIN spans AS s)
            SETTINGS max_block_size = 10 FORMAT JSONEachRow""", f'{db}/count.json')
        count = {k: int(v) for k, v in json.loads(Path(f'{db}/count.json').read_text()).items()}
        if count != EXPECTED:
            sys.exit(f'Incomplete input: {count}')
        ch([*local, '--param_table=spans_trace'],
           'CREATE DATABASE tracedb;' + (ROOT / 'sql/spans.sql').read_text() + ' ORDER BY trace_id;')
        ch([*local, f'--param_input={source}'], (HERE / 'extract.sql').read_text())
        for name in ('calls', 'sessions'):
            ch([*local, '--param_table=spans_trace'], (WORKFLOWS / f'{name}.sql').read_text(), f'{db}/{name}.native')
        ch([*local, f'--param_dir={db}'], """
            SELECT c.session_id AS session, c.trace_id AS trace, c.span_id AS span, c.harness AS harness,
                   m.model AS model, c.tool_label AS label, toString(c.start_time) AS start, toString(c.end_time) AS end,
                   s.tool_arguments AS args, s.tool_result AS result
            FROM file(concat({dir:String}, '/calls.native'), Native) AS c
            JOIN tracedb.spans_trace AS s ON c.trace_id = s.trace_id AND c.span_id = s.span_id
            JOIN file(concat({dir:String}, '/sessions.native'), Native) AS m ON c.session_id = m.session_id
            ORDER BY c.trace_id, c.start_time, c.span_id
            FORMAT JSONEachRow""", work / 'calls.jsonl')


def write(path, rows):
    with path.open('w', newline='') as file:
        csv.writer(file, delimiter='\t', lineterminator='\n').writerows(rows)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clickhouse', default=str(ROOT / '.local/bin/clickhouse'))
    parser.add_argument('--input', type=Path, default=ROOT / '.local/input', help='folder with the Exgentic files')
    parser.add_argument('--work', type=Path, default=ROOT / '.local/edit-audit', help='private folder for trace text')
    parser.add_argument('--out', type=Path, default=ROOT / 'results/stage3/edit-audit')
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True, mode=0o700)
    work = args.work.resolve()
    if not (work / 'calls.jsonl').exists():
        extract(args.clickhouse, args.input.resolve(), work)
    from audit import audit, load, reports
    sessions, units, _ = audit(load(work / 'calls.jsonl'))
    args.out.mkdir(parents=True, exist_ok=True)
    for name, rows in reports(sessions, units).items():
        write(args.out / f'{name}.tsv', rows)
    print(f'Reports are in {args.out}')
