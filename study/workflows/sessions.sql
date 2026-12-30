-- One row per session. Leave out models used as judges or simulated users.
WITH operation = 'chat' AND ifNull(actor_role, '') = '' AS by_agent,
     arraySort(groupUniqArrayIf(ifNull(toString(model), ''), by_agent AND ifNull(model, '') != '')) AS names
SELECT session_id, any(benchmark) AS benchmark, any(harness) AS harness,
       multiIf(empty(names), '(missing)', length(names) = 1, names[1], '(several)') AS model,
       any(session_success) AS success,
       count() AS spans, uniqExact(trace_id) AS traces, countIf(operation = 'execute_tool') AS calls
FROM tracedb.{table:Identifier}
GROUP BY session_id
FORMAT Native
