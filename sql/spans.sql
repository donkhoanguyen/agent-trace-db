CREATE TABLE tracedb.{table:Identifier}
(
    session_id String,
    benchmark LowCardinality(String),
    harness LowCardinality(String),
    session_success Nullable(Bool),
    -- Session-level USD. Count once per session, never sum across spans.
    agent_cost Nullable(Float64),
    trace_id String,
    span_id String,
    parent_span_id Nullable(String),
    name String,
    operation LowCardinality(String),
    actor_role LowCardinality(Nullable(String)),
    model LowCardinality(Nullable(String)),
    tool LowCardinality(Nullable(String)),
    start_time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)),
    end_time Nullable(DateTime64(6, 'UTC')),
    status_code UInt8,
    status_message Nullable(String),
    input_tokens Nullable(Int64),
    output_tokens Nullable(Int64),
    input_messages Nullable(String) CODEC(ZSTD(3)),
    output_messages Nullable(String) CODEC(ZSTD(3)),
    tool_arguments Nullable(String) CODEC(ZSTD(3)),
    tool_result Nullable(String) CODEC(ZSTD(3)),
    payload String ALIAS arrayStringConcat([ifNull(input_messages, ''), ifNull(output_messages, ''),
        ifNull(tool_arguments, ''), ifNull(tool_result, '')], ' ')
)
ENGINE = MergeTree
