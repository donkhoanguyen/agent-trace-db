-- Every step repeats these session fields, so max() returns the one value.
SELECT session_id, max(benchmark) AS task_group, bool_or(session_success) AS succeeded,
       count(*) AS spans, count(*) FILTER (WHERE status_code = 2) AS errors,
       max(agent_cost) AS cost_usd
FROM {table}
GROUP BY session_id
ORDER BY cost_usd DESC NULLS LAST, session_id
LIMIT $limit
