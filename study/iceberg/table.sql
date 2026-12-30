-- The same 23 stored fields as sql/spans.sql. ClickHouse 26.12.11.7 rejects
-- LowCardinality types and ALIAS columns here. Iceberg also has no UInt8, so
-- status_code reads back as Int32. Parquet uses ZSTD for every column.
CREATE TABLE tracedb.{table:Identifier}
(
    session_id String,
    benchmark String,
    harness String,
    session_success Nullable(Bool),
    -- Session-level USD. Count once per session, never sum across spans.
    agent_cost Nullable(Float64),
    trace_id String,
    span_id String,
    parent_span_id Nullable(String),
    name String,
    operation String,
    actor_role Nullable(String),
    model Nullable(String),
    tool Nullable(String),
    start_time DateTime64(6, 'UTC'),
    end_time Nullable(DateTime64(6, 'UTC')),
    status_code UInt8,
    status_message Nullable(String),
    input_tokens Nullable(Int64),
    output_tokens Nullable(Int64),
    input_messages Nullable(String),
    output_messages Nullable(String),
    tool_arguments Nullable(String),
    tool_result Nullable(String)
)
ENGINE = IcebergLocal({path:String}, 'Parquet')
