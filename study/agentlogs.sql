-- AgentLogs events are ordered session entries, not OTel spans. Do not invent
-- timestamps for tools, infer errors, or turn every event into a model call.
CREATE TABLE tracedb.study_session (
    session_id String,
    entry_index UInt64,
    event_type LowCardinality(String),
    model LowCardinality(String),
    created Nullable(DateTime64(3, 'UTC')),
    prompt_tokens Nullable(Int64),
    completion_tokens Nullable(Int64),
    -- A tuple of text arrays: content, delta content, tool arguments.
    messages String CODEC(ZSTD(3))
) ENGINE=MergeTree ORDER BY (session_id, entry_index);
CREATE TABLE tracedb.study_model AS tracedb.study_session
ENGINE=MergeTree ORDER BY (model, session_id, entry_index);
