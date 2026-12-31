CREATE TABLE tracedb.extra
(
    session_id String, benchmark LowCardinality(String), run_id String,
    success Nullable(Bool), score Nullable(Float64),
    task_ids Array(String), task_texts Array(UInt64),
    finished Bool, resolved Int64, graded Bool
)
ENGINE = MergeTree ORDER BY session_id;
