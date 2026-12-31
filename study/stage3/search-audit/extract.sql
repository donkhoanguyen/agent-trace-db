-- Copy the BrowseCompPlus steps from the public Parquet files into a private work database.
-- Column names match sql/spans.sql so the first study's workflow rules can read the same rows.
CREATE DATABASE tracedb ENGINE = Atomic;
CREATE TABLE tracedb.spans_trace ENGINE = MergeTree ORDER BY (trace_id, start_time, span_id) AS
SELECT
    ifNull(session_id, '') AS session_id, ifNull(benchmark, '') AS benchmark, ifNull(harness, '') AS harness, success AS session_success,
    ifNull(s.trace_id, '') AS trace_id, ifNull(s.span_id, '') AS span_id,
    s.attributes.`gen_ai.operation.name` AS operation,
    s.attributes.`exgentic.actor.role` AS actor_role,
    coalesce(s.attributes.`gen_ai.response.model`, s.attributes.`gen_ai.request.model`) AS model,
    s.attributes.`gen_ai.tool.name` AS tool,
    s.attributes.`gen_ai.tool.call.id` AS call_id,
    parseDateTime64BestEffort(ifNull(s.start_time, ''), 6, 'UTC') AS start_time,
    parseDateTime64BestEffortOrNull(s.end_time, 6, 'UTC') AS end_time,
    s.status.code AS status_code,
    s.attributes.`gen_ai.usage.input_tokens` AS input_tokens,
    s.attributes.`gen_ai.input.messages` AS input_messages,
    s.attributes.`gen_ai.output.messages` AS output_messages,
    s.attributes.`gen_ai.tool.call.arguments` AS tool_arguments,
    s.attributes.`gen_ai.tool.call.result` AS tool_result
FROM file({files:String}, Parquet)
ARRAY JOIN spans AS s
WHERE benchmark = 'browsecompplus'
SETTINGS min_insert_block_size_bytes = 67108864, min_insert_block_size_rows = 0;
