-- Send one run at a time. parts=1 reads every run; parts=16 reads the codec test's sample.
SELECT trace_id, toString(operation), ifNull(toString(actor_role), ''), input_messages
FROM tracedb.{table:Identifier}
WHERE cityHash64(trace_id) % {parts:UInt64} = 0
ORDER BY trace_id, start_time, span_id
SETTINGS max_threads = 1, max_block_size = 256, optimize_read_in_order = 1
FORMAT RowBinary
