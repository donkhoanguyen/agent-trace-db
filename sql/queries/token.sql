SELECT trace_id, span_id, start_time, name
FROM tracedb.{table:Identifier}
WHERE hasToken(payload, {text:String})
ORDER BY start_time DESC, trace_id, span_id
LIMIT {limit:UInt32}
