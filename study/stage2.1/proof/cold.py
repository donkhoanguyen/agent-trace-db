"""Time questions after Linux drops the data files from memory.

`files` keeps the program running, so its own caches for footers and indexes stay warm.
`start` also restarts the program. mincore() counts the pages left in memory, so each row shows
whether the files were really gone. The virtual disk below Linux can have its own cache.
"""
import argparse
import csv
import sys
import time

import lab
import questions
from engines import ClickHouse

FIELDS = ['state', 'question', 'design', 'item', 'rows', 'repeat', 'ms', 'cached_share_before', 'bytes_read']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--questions', nargs='+', default=questions.ALL)
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    out = csv.writer(sys.stdout, delimiter='\t', lineterminator='\n')
    out.writerow(FIELDS)
    store = (lab.INPUT / 'store').resolve()
    with lab.clickhouse():
        paths = ClickHouse(lab.PRIVATE).query("""SELECT path FROM system.parts WHERE active
            AND database='tracedb' AND table IN ('spans_trace', 'split_time')""").split()
    designs = {
        'clickhouse': (lab.clickhouse, lambda: ClickHouse(lab.PRIVATE), questions.native, paths),
        'store': (lambda: lab.tracestore(store), lab.Store, questions.ours, [store]),
    }
    for name in args.questions:
        examples = questions.examples(name)[:5] if name in ('full', 'trace', 'window') else questions.examples(name)
        answers = {}
        for design, (start, connect, write, folders) in designs.items():
            program = start()
            try:
                for state in ('warm', 'files', 'start'):
                    for repeat in range(args.repeats):
                        for i, (_, _, params) in enumerate(examples):
                            if state == 'start':
                                program.stop()
                                lab.forget(folders)
                                program = start()
                                time.sleep(1)
                            engine = connect()
                            if state == 'warm':
                                engine.run(write(name), params)
                            if state == 'files':
                                lab.forget(folders)
                            inside, total = lab.cached(folders)
                            before = blocks(program)
                            found = engine.run(write(name), params)
                            engine.close()
                            if answers.setdefault(i, found[1:]) != found[1:]:
                                raise ValueError(f'{design} gives another answer to {name} {i}')
                            out.writerow([state, name, design, i, found.rows, repeat, f'{found.ms:.3f}',
                                          f'{inside / total:.4f}', blocks(program) - before])
                            sys.stdout.flush()
            finally:
                program.stop()


def blocks(program):
    """Bytes that the kernel read from the disk for this process."""
    text = open(f'/proc/{program.process.pid}/io').read()
    return next(int(line.split()[1]) for line in text.splitlines() if line.startswith('read_bytes'))


if __name__ == '__main__':
    main()
