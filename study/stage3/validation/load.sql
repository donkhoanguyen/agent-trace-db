-- Load one Exgentic file. Naming the fields up front keeps ClickHouse from reading the rest,
-- such as model messages. That takes megabytes of memory instead of gigabytes.
INSERT INTO tracedb.spans_trace (session_id, benchmark, harness, session_success, trace_id, span_id, operation,
    actor_role, model, tool, start_time, end_time, status_code, tool_arguments, tool_result)
SELECT session_id, benchmark, harness, success, s.trace_id, s.span_id,
       s.attributes.`gen_ai.operation.name`, s.attributes.`exgentic.actor.role`,
       coalesce(s.attributes.`gen_ai.response.model`, s.attributes.`gen_ai.request.model`),
       s.attributes.`gen_ai.tool.name`,
       parseDateTime64BestEffort(s.start_time, 6, 'UTC'), parseDateTime64BestEffortOrNull(s.end_time, 6, 'UTC'),
       s.status.code, s.attributes.`gen_ai.tool.call.arguments`, s.attributes.`gen_ai.tool.call.result`
FROM file({shard:String}, Parquet, 'session_id String, benchmark String, harness String, success Nullable(Bool),
    spans Array(Tuple(trace_id String, span_id String, start_time String, end_time Nullable(String),
        status Tuple(code Int64),
        attributes Tuple(
            `gen_ai.operation.name` String, `exgentic.actor.role` Nullable(String),
            `gen_ai.response.model` Nullable(String), `gen_ai.request.model` Nullable(String),
            `gen_ai.tool.name` Nullable(String),
            `gen_ai.tool.call.arguments` Nullable(String), `gen_ai.tool.call.result` Nullable(String))))')
ARRAY JOIN spans AS s
SETTINGS max_insert_threads = 1, input_format_null_as_default = 0, max_parsing_threads = 1,
         max_block_size = 10, min_insert_block_size_bytes = 67108864, min_insert_block_size_rows = 0;

-- Task, run and score fields that the main import leaves out. Keep a hash of the task text.
INSERT INTO tracedb.extra
WITH spans.attributes AS a,
     arrayDistinct(arrayFilter(x -> x != '', arrayMap(x -> ifNull(x.`exgentic.session.task_id`, ''), a))) AS ids,
     arrayDistinct(arrayFilter(x -> x != '', arrayMap(x -> ifNull(x.`exgentic.session.task`, ''), a))) AS texts,
     arrayFirst(x -> x != '', arrayMap(x -> ifNull(x.`exgentic.swebench.summary`, ''), a)) AS summary
SELECT session_id, benchmark, run_id, success, score, ids, arrayMap(x -> sipHash64(x), texts),
       arrayExists(x -> ifNull(x.`exgentic.score.is_finished`, '') = 'true', a),
       JSONExtractInt(summary, 'resolved_instances'), summary != ''
FROM file({shard:String}, Parquet, 'session_id String, benchmark String, run_id String, success Nullable(Bool),
    score Nullable(Float64),
    spans Array(Tuple(attributes Tuple(
        `exgentic.session.task_id` Nullable(String), `exgentic.session.task` Nullable(String),
        `exgentic.score.is_finished` Nullable(String), `exgentic.swebench.summary` Nullable(String))))')
SETTINGS input_format_null_as_default = 0, max_parsing_threads = 1, max_block_size = 10;
