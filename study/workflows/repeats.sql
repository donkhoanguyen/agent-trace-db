-- Percentages use all tool calls in the benchmark, repeated or not.
SELECT r.benchmark AS benchmark, category, reason, count() AS calls, uniqExact(session_id) AS sessions,
       round(100 * calls / any(t.total), 2) AS percent_of_tool_calls,
       round(sum(seconds), 1) AS tool_seconds, sum(result_bytes) AS result_bytes
FROM repeats AS r
INNER JOIN (SELECT benchmark, count() AS total FROM steps GROUP BY benchmark) AS t ON r.benchmark = t.benchmark
GROUP BY ALL
ORDER BY benchmark, category, reason
FORMAT TSVWithNames
