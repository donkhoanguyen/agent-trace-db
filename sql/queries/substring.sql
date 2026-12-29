SELECT trace_id, span_id, start_time, name
FROM tracedb.{table:Identifier}
WHERE position(input_messages, {text:String}) > 0
   OR position(output_messages, {text:String}) > 0
   OR position(tool_arguments, {text:String}) > 0
   OR position(tool_result, {text:String}) > 0
ORDER BY start_time DESC, trace_id, span_id
LIMIT {limit:UInt32}
