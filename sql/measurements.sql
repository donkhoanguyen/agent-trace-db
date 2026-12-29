-- Pass --param_run=tracedb-.../ with the trailing slash printed by benchmark.
WITH splitByChar('/', query_id) AS tag
SELECT tag[2] AS workload, tag[3] AS layout, toUInt32(tag[4]) AS iteration,
       dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds) AS server_us,
       read_rows, read_bytes, memory_usage, result_rows, result_bytes,
       ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu_us
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query
  AND startsWith(query_id, {run:String})
ORDER BY event_time_microseconds
FORMAT TSVWithNames
