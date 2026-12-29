-- Keep the original time table unchanged. CLONE shares existing parts.
CREATE TABLE tracedb.study_projection CLONE AS tracedb.spans_time;
ALTER TABLE tracedb.study_projection
    ADD PROJECTION by_id (SELECT _part_offset ORDER BY trace_id);
ALTER TABLE tracedb.study_projection MATERIALIZE PROJECTION by_id SETTINGS mutations_sync = 1;
