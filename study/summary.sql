-- .local/bin/clickhouse local --input-format TSVWithNames --queries-file study/summary.sql < measurements.tsv
-- Take the median of three repeats per item first, so each trace counts once.
SELECT workload, bucket, layout, count() AS items, min(result) AS min_rows, max(result) AS max_rows,
       round(quantileExact(ms), 1) AS median_ms, round(min(ms), 1) AS min_ms, round(max(ms), 1) AS max_ms,
       toUInt64(quantileExact(rows_read)) AS median_rows_read, round(quantileExact(mb), 2) AS median_read_mb
FROM (
    SELECT workload, bucket, layout, intDiv(iteration, 10) AS item, any(result_rows) AS result,
           quantileExact(server_us) / 1000 AS ms, quantileExact(read_rows) AS rows_read,
           quantileExact(read_bytes) / 1e6 AS mb
    FROM table ARRAY JOIN arrayDistinct([bucket, 'all']) AS bucket
    GROUP BY ALL
)
GROUP BY workload, bucket, layout
ORDER BY workload, bucket, layout
FORMAT TSVWithNames
