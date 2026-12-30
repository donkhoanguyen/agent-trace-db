-- Runs in clickhouse local on the hashed rows.
CREATE TABLE sessions ENGINE = MergeTree ORDER BY session_id AS
SELECT * FROM file(concat({dir:String}, '/sessions.native'), Native);

-- Number the calls and keep running counts of changes, unknown actions and overlaps.
CREATE TABLE steps ENGINE = MergeTree ORDER BY (trace_id, pos) AS
SELECT *,
       sum(kind = 'change') OVER so_far AS changes,
       sum(kind = 'unknown') OVER so_far AS unknowns,
       sum(overlap) OVER so_far AS overlaps
FROM (
    SELECT *, row_number() OVER (PARTITION BY trace_id ORDER BY start_time, span_id) AS pos,
           -- Without both times we can't be sure of the order.
           end_time IS NULL OR (pos > 1 AND (
               start_time < max(ifNull(end_time, start_time)) OVER before
               OR start_time = max(start_time) OVER before)) AS overlap
    FROM file(concat({dir:String}, '/calls.native'), Native)
    WINDOW before AS (PARTITION BY trace_id ORDER BY start_time, span_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
)
WINDOW so_far AS (PARTITION BY trace_id ORDER BY pos ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW);

-- Compare each call with the last call that had the same tool and arguments in its trace.
-- The first matching reason wins.
CREATE TABLE repeats ENGINE = MergeTree ORDER BY (trace_id, pos) AS
SELECT session_id, benchmark, trace_id, pos, tool_label, kind, result_bytes,
       dateDiff('microsecond', start_time, end_time) / 1e6 AS seconds,
       multiIf(
           overlaps > last.2 - last.3, 'overlapping_calls',
           kind = 'check' AND changes > last.5, 'check_after_change',
           last.4, 'retry_after_error',
           failed, 'failed_repeat',
           kind = 'change', 'repeated_change',
           kind = 'unknown', 'unknown_action',
           changes > last.5, 'read_after_change',
           unknowns > last.6, 'unknown_action_between',
           NOT has_result OR NOT last.7, 'missing_data',
           result_hash != last.8, 'new_result_no_known_change',
           'same_result_no_change') AS reason,
       multiIf(reason = 'same_result_no_change', 'possible_redundant',
               reason = 'check_after_change', 'verification_after_change',
               reason IN ('retry_after_error', 'repeated_change', 'read_after_change', 'new_result_no_known_change'), 'may_be_required',
               'cannot_judge') AS category
FROM (
    SELECT *, lagInFrame(tuple(pos, overlaps, overlap, failed, changes, unknowns, has_result, result_hash)) OVER (
               PARTITION BY trace_id, call_hash ORDER BY pos
               ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last
    FROM steps
)
WHERE last.1 > 0 AND has_input;

-- Treat a run of the same tool as one step, then list every sequence of two to four steps.
CREATE TABLE sequences ENGINE = MergeTree ORDER BY (benchmark, item) AS
SELECT DISTINCT session_id, benchmark, size, arrayStringConcat(arraySlice(path, i, size), ' > ') AS item
FROM (
    SELECT session_id, benchmark, arrayCompact(arrayMap(x -> x.2, arraySort(groupArray((pos, tool_label))))) AS path
    FROM steps GROUP BY session_id, benchmark, trace_id
)
ARRAY JOIN range(1, length(path) + 1) AS i
ARRAY JOIN [2, 3, 4] AS size
WHERE i + size - 1 <= length(path);
