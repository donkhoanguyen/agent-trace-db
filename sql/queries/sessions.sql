SELECT session_id, any(benchmark) AS task_group, any(session_success) AS succeeded,
       count() AS spans, countIf(status_code = 2) AS errors,
       any(agent_cost) AS cost_usd
FROM tracedb.{table:Identifier}
GROUP BY session_id
ORDER BY cost_usd DESC NULLS LAST, session_id
LIMIT {limit:UInt32}
