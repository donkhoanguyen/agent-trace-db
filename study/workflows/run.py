"""Count repeated tool actions and common sequences. Write totals only."""
import argparse
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
BIN = str(ROOT / '.local/bin/clickhouse')
REPORTS = ['coverage', 'tools', 'repeats', 'redundant-tools', 'outcomes']


def ch(command, sql, output=None):
    with open(output or '/dev/null', 'wb') as file:
        subprocess.run(command, input=sql.encode(), stdout=file, check=True)


def analyze(binary, source, out, table, minimum):
    # The working copy has hashes and IDs. Delete it even if a query fails.
    with tempfile.TemporaryDirectory(prefix='work-', dir=out) as work:
        for name in ['calls', 'sessions']:
            ch([*source, f'--param_table={table}'], (HERE / f'{name}.sql').read_text(), f'{work}/{name}.native')
        local = [binary, 'local', '--max_threads=1', '--max_memory_usage=4000000000',
                 '--path', f'{work}/db', f'--param_min={minimum}']
        ch([*local, f'--param_dir={work}'], (HERE / 'prepare.sql').read_text())
        for name in REPORTS:
            ch(local, (HERE / f'{name}.sql').read_text(), out / f'{name}.tsv')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--clickhouse', default=BIN, help='path to the ClickHouse binary')
    parser.add_argument('--table', default='spans_trace', choices=['spans_trace', 'sample_trace'])
    parser.add_argument('--out', type=Path, default=ROOT / '.local/workflows')
    parser.add_argument('--min-sessions', type=int, default=20, help='hide tools and patterns seen in fewer sessions')
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    client = [args.clickhouse, 'client', '--host=127.0.0.1', '--port=19090',
              '--max_threads=1', '--max_memory_usage=4000000000']
    analyze(args.clickhouse, client, out, args.table, args.min_sessions)
    print(f'Reports are in {out}')
