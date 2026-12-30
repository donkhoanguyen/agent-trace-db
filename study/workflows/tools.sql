-- Check that each tool has the right kind before you trust the repeat counts.
WITH named AS (
    SELECT benchmark, kind, session_id,
           if(uniqExact(session_id) OVER (PARTITION BY benchmark, tool_label) >= {min:UInt32}, tool_label, '(rare)') AS tool
    FROM steps
)
SELECT benchmark, tool, kind, count() AS calls, uniqExact(session_id) AS sessions
FROM named GROUP BY ALL
ORDER BY benchmark, calls DESC, tool, kind
FORMAT TSVWithNames
