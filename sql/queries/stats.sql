SELECT {dimension:Identifier} AS category,
       count() AS spans, countIf(status_code = 2) AS errors,
       sum(input_tokens) AS input_total, sum(output_tokens) AS output_total,
       quantileExact(0.99)(dateDiff('microsecond', start_time, end_time)) / 1000 AS p99_ms
FROM tracedb.{table:Identifier}
WHERE {op:String} = '' OR operation = {op:String}
GROUP BY category
ORDER BY spans DESC, category NULLS LAST
LIMIT {limit:UInt32}
