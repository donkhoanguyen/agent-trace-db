CREATE DATABASE IF NOT EXISTS tracedb;
DROP TABLE IF EXISTS tracedb.swe_run SYNC;
DROP TABLE IF EXISTS tracedb.swe_model SYNC;
CREATE TABLE tracedb.swe_run (
    run_id UInt64,
    step UInt64,
    model LowCardinality(String),
    role Nullable(String),
    message Nullable(String) CODEC(ZSTD(3))
) ENGINE=MergeTree ORDER BY (run_id, step);
CREATE TABLE tracedb.swe_model AS tracedb.swe_run
ENGINE=MergeTree ORDER BY (model, run_id, step);

-- Each source row is a separate attempt. Several attempts share an issue ID.
-- Mix the row numbers so nearby attempts do not inherit the source file order.
INSERT INTO tracedb.swe_run
SELECT cityHash64(_row_number), pos, model_name, entry.role, entry.text
FROM file('swe.parquet', Parquet)
ARRAY JOIN trajectory AS entry, arrayEnumerate(trajectory) AS pos;
INSERT INTO tracedb.swe_model SELECT * FROM tracedb.swe_run;
