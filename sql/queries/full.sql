SELECT *
FROM tracedb.{table:Identifier}
WHERE trace_id = {trace:String}
ORDER BY start_time, span_id
