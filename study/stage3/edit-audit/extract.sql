-- Load the SWE-bench steps without the model messages. Dates use the same rules as sql/import.sql.
INSERT INTO tracedb.spans_trace
SELECT session_id, benchmark, harness, success, agent_cost,
       s.trace_id, s.span_id, s.parent_span_id, s.name,
       s.attributes.`gen_ai.operation.name`,
       s.attributes.`exgentic.actor.role`,
       coalesce(s.attributes.`gen_ai.response.model`, s.attributes.`gen_ai.request.model`),
       s.attributes.`gen_ai.tool.name`,
       parseDateTime64BestEffort(s.start_time, 6, 'UTC'),
       parseDateTime64BestEffortOrNull(s.end_time, 6, 'UTC'),
       s.status.code, s.status.message,
       NULL, NULL, NULL, NULL,
       s.attributes.`gen_ai.tool.call.arguments`, s.attributes.`gen_ai.tool.call.result`
FROM file({input:String}, Parquet)
ARRAY JOIN spans AS s
WHERE benchmark = 'swebench'
SETTINGS max_threads = 1, max_insert_threads = 1, input_format_null_as_default = 0,
         max_parsing_threads = 1, max_block_size = 10, min_insert_block_size_rows = 0,
         min_insert_block_size_bytes = 67108864
