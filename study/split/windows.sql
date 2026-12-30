-- The five-minute summary from study/queries.py, for every window at once.
SELECT toStartOfInterval(start_time, INTERVAL 5 MINUTE) AS window, operation,
       count(), countIf(status_code=2), sum(input_tokens)
FROM tracedb.{table:Identifier}
GROUP BY window, operation ORDER BY window, operation
SETTINGS max_threads=2
