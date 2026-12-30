"""Summarize measurements. Run python3 -B study/stage2/summary.py < measurements.tsv > summary.tsv."""
import csv
import sys
from collections import defaultdict
from statistics import median

FIELDS = ['question', 'bucket', 'output', 'design', 'items', 'min_rows', 'max_rows',
          'median_ms', 'min_ms', 'max_ms']


def summarize(rows):
    """Take the median repeat of each item first, so each run or period counts once."""
    items = defaultdict(list)
    for r in rows:
        items[r['question'], r['output'], r['design'], int(r['item']), r['bucket'], int(r['rows'])].append(
            float(r['ms']))
    groups = defaultdict(list)
    for (question, output, design, _, bucket, count), times in items.items():
        for name in {bucket, 'all'}:
            groups[question, name, output, design].append((median(times), count))
    out = []
    for key, found in sorted(groups.items()):
        times, counts = zip(*found)
        out.append(dict(zip(FIELDS, [*key, len(found), min(counts), max(counts),
                                     *(f'{f(times):.2f}' for f in (median, min, max))])))
    return out


def write(rows, fields, out):
    writer = csv.DictWriter(out, fields, delimiter='\t', lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)


if __name__ == '__main__':
    write(summarize(csv.DictReader(sys.stdin, delimiter='\t')), FIELDS, sys.stdout)
