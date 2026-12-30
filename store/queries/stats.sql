-- p99_exact matches quantileExact(0.99) in sql/queries/stats.sql.
SELECT {dimension} AS category,
       count(*) AS spans, count(*) FILTER (WHERE status_code = 2) AS errors,
       sum(input_tokens) AS input_total, sum(output_tokens) AS output_total,
       p99_exact(CAST(end_time AS BIGINT) - CAST(start_time AS BIGINT)) / 1000.0 AS p99_ms
FROM {table}
WHERE $op = '' OR operation = $op
GROUP BY category
ORDER BY spans DESC, category NULLS LAST
LIMIT $limit
