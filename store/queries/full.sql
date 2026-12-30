SELECT *
FROM {table}
WHERE trace_id = $trace
ORDER BY start_time, span_id
