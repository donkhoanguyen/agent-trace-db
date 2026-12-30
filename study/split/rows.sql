-- Compare every field that the small table copies. Row order does not matter.
SELECT count(), uniqExact(trace_id, span_id), sum(cityHash64(fields)), groupBitXor(sipHash64(fields))
FROM (
    SELECT trace_id, span_id, tuple(start_time, trace_id, span_id, operation, model,
        status_code, input_tokens, output_tokens) AS fields
    FROM tracedb.{table:Identifier}
)
SETTINGS max_threads=2
