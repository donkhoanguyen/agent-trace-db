"""Time the same questions on native tables and Iceberg. Run python3 -B study/iceberg/compare.py."""
import argparse

from tables import ANALYTICS, LOOKUPS, ORDER, server, snapshot, variants
from queries import cohort
from run import measure


def cases(names, size, repeats):
    pins = {layout: snapshot(server, layout) for layout in ORDER}
    if set(names) & set(LOOKUPS):
        ids = cohort(server, 'spans_time', 'trace_id', size)
        for name in (n for n in LOOKUPS if n in names):
            for i, (key, rows, bucket) in enumerate(ids):
                yield name, bucket, i, int(rows), variants(name, pins, trace=key)
    for name in (n for n in ANALYTICS if n in names):
        for i in range(repeats):
            yield name, 'all', i, None, variants(name, pins, **ANALYTICS[name])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    known = [*LOOKUPS, *ANALYTICS]
    parser.add_argument('names', nargs='*', help=f'queries to run, from: {" ".join(known)}')
    parser.add_argument('--traces', type=int, default=3, help='traces per size group')
    parser.add_argument('--repeats', type=int, default=5, help='rounds of each summary query')
    args = parser.parse_args()
    if args.traces < 1 or args.repeats < 1:
        parser.error('--traces and --repeats must be positive')
    if unknown := set(args.names) - set(known):
        parser.error(f'unknown queries: {" ".join(sorted(unknown))}')
    # run.py calls scripts/ch, so start this from the repository root.
    measure(cases(args.names or known, args.traces, args.repeats))
