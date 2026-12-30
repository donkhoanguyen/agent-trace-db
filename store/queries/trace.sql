SELECT trace_id, span_id, parent_span_id, start_time, name, status_code,
       (CAST(end_time AS BIGINT) - CAST(start_time AS BIGINT)) / 1000.0 AS duration_ms,
       input_tokens, output_tokens
FROM {table}
WHERE trace_id = $trace
ORDER BY start_time, span_id
