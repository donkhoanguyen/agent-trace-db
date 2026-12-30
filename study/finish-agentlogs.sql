-- First verify each session contains distinct steps. The sorted table lets
-- ClickHouse check one group at a time instead of keeping 75M keys in memory.
SELECT throwIf(sum(n) != 75631136 OR countIf(empty(session_id) OR n != steps) > 0,
               'Incomplete AgentLogs import or duplicate entries'), count() AS sessions
FROM (
    SELECT session_id, count() AS n, uniqExact(entry_index) AS steps
    FROM tracedb.full_session GROUP BY session_id
) SETTINGS optimize_aggregation_in_order=1, max_threads=2;

OPTIMIZE TABLE tracedb.full_session FINAL;
TRUNCATE TABLE tracedb.full_model SYNC;
INSERT INTO tracedb.full_model SELECT * FROM tracedb.full_session
SETTINGS max_threads=2, max_insert_threads=1;
OPTIMIZE TABLE tracedb.full_model FINAL;
SELECT throwIf(count()!=75631136, 'Incomplete model table') FROM tracedb.full_model;
