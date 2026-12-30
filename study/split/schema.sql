-- The small table. It has no prompts, messages or tool text.
-- Types and codecs match sql/spans.sql, so only the layout differs.
-- Use trace_id to find the full steps in tracedb.spans_trace.
CREATE TABLE tracedb.split_time (
    start_time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)),
    trace_id String,
    span_id String,
    operation LowCardinality(String),
    model LowCardinality(Nullable(String)),
    status_code UInt8,
    input_tokens Nullable(Int64),
    output_tokens Nullable(Int64)
) ENGINE=MergeTree ORDER BY (start_time, trace_id, span_id);

INSERT INTO tracedb.split_time
SELECT start_time, trace_id, span_id, operation, model, status_code, input_tokens, output_tokens
FROM tracedb.spans_trace
SETTINGS max_threads=1, max_insert_threads=1;

OPTIMIZE TABLE tracedb.split_time FINAL;
