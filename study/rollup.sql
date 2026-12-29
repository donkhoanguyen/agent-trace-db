-- Separate narrow feed to isolate incremental view maintenance on the same rows.
CREATE TABLE tracedb.study_feed (
    start_time DateTime64(6,'UTC'),
    model String,
    failed UInt8,
    tokens Int64
) ENGINE=MergeTree ORDER BY (start_time,model);

CREATE TABLE tracedb.study_daily (
    day Date, model String, calls UInt64, errors UInt64, input_tokens Int64
) ENGINE=SummingMergeTree ORDER BY (day,model);

CREATE MATERIALIZED VIEW tracedb.study_mv TO tracedb.study_daily AS
SELECT toDate(start_time) AS day, model, count() AS calls,
       sum(failed) AS errors, sum(tokens) AS input_tokens
FROM tracedb.study_feed
GROUP BY day, model;

-- Multiple blocks for each day test that partial sums are merged at read time.
INSERT INTO tracedb.study_feed
SELECT start_time, ifNull(model,''), status_code=2, ifNull(input_tokens,0)
FROM tracedb.spans_trace WHERE operation='chat'
SETTINGS max_threads=1, max_block_size=8192, min_insert_block_size_rows=8192,
         min_insert_block_size_bytes=0;
