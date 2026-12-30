-- Where to look for possible redundant calls.
SELECT benchmark, tool_label AS tool, count() AS calls, uniqExact(session_id) AS sessions,
       round(sum(seconds), 1) AS tool_seconds, sum(result_bytes) AS result_bytes
FROM repeats
WHERE category = 'possible_redundant'
GROUP BY ALL
HAVING sessions >= {min:UInt32}
ORDER BY benchmark, calls DESC, tool
LIMIT 10 BY benchmark
FORMAT TSVWithNames
