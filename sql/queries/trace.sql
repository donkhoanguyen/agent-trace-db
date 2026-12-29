SELECT trace_id, span_id, parent_span_id, start_time, name, status_code,
       dateDiff('microsecond', start_time, end_time) / 1000 AS duration_ms,
       input_tokens, output_tokens
FROM tracedb.{table:Identifier}
WHERE trace_id = {trace:String}
ORDER BY start_time, span_id
