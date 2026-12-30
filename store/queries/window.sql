SELECT operation, count(*) AS spans, count(*) FILTER (WHERE status_code = 2) AS errors,
       sum(input_tokens) AS input_total
FROM {table}
WHERE start_time >= CAST($start AS TIMESTAMP) AND start_time < CAST($end AS TIMESTAMP)
GROUP BY operation
ORDER BY operation
