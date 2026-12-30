SELECT trace_id, span_id, start_time, name
FROM {table}
WHERE has_token(input_messages, $text) OR has_token(output_messages, $text)
   OR has_token(tool_arguments, $text) OR has_token(tool_result, $text)
ORDER BY start_time DESC, trace_id, span_id
LIMIT $limit
