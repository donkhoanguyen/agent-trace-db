"""Time a different five-minute interval from each of 15 step-count ranges."""
from split import ORIGINALS, measure, server_query

PICK = """
WITH counts AS (
    SELECT toStartOfInterval(start_time, INTERVAL 5 MINUTE) AS t, count() AS n
    FROM tracedb.split_time GROUP BY t
    HAVING t != '2026-01-28 15:00:00'
), ranked AS (
    SELECT t, n, ntile(15) OVER (ORDER BY n, t) AS bucket FROM counts
)
SELECT toUnixTimestamp(t), n FROM ranked
ORDER BY bucket, cityHash64(t), t LIMIT 1 BY bucket
"""
SUMMARY = """
SELECT operation, count(), countIf(status_code=2), sum(input_tokens)
FROM tracedb.{table:Identifier}
WHERE start_time >= toDateTime({start:UInt32}, 'UTC')
  AND start_time < toDateTime({start:UInt32}, 'UTC') + INTERVAL 5 MINUTE
GROUP BY operation ORDER BY operation
"""


def intervals():
    rows = [row.split() for row in server_query(PICK).splitlines()]
    if len(rows) != 15 or len({t for t, _ in rows}) != 15:
        raise ValueError("Expected 15 different intervals")
    for i, (start, steps) in enumerate(rows):
        yield 'interval', 'steps_' + steps, i, None, {
            name: (SUMMARY, dict(table=table, start=start), [])
            for name, table in (ORIGINALS | {'split': 'split_time'}).items()
        }


if __name__ == '__main__':
    measure(intervals())
