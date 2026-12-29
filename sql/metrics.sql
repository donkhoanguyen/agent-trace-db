-- Each measured query ID is run/workload/layout/iteration.
WITH splitByChar('/', query_id) AS tag,
     dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds) AS us
SELECT tag[2] AS workload, tag[3] AS layout, count() AS runs,
       quantileExact(0.5)(us) / 1000 AS median_ms,
       quantileExact(0.95)(us) / 1000 AS p95_ms,
       round(avg(read_rows)) AS mean_rows,
       round(avg(read_bytes)) AS mean_logical_bytes,
       max(memory_usage) AS max_memory_bytes
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query
  AND startsWith(query_id, {run:String})
GROUP BY workload, layout
ORDER BY workload, layout
