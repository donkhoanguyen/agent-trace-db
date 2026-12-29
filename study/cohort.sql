-- Equal-sized strata by number of rows. Keep the largest ten as a separate stress test.
WITH sizes AS (
    SELECT {id:Identifier} AS k, count() AS n
    FROM tracedb.{table:Identifier}
    GROUP BY k
), ranked AS (
    SELECT k, n, ntile(4) OVER (ORDER BY n, k) AS quartile,
           row_number() OVER (ORDER BY n DESC, k DESC) AS biggest
    FROM sizes
), grouped AS (
    SELECT k, n, biggest, if(biggest<=10, 'tail', concat('q',toString(quartile))) AS bucket
    FROM ranked
)
SELECT k, n, bucket
FROM grouped
ORDER BY bucket, if(bucket='tail', biggest, cityHash64(k)), k
LIMIT {size:UInt32} BY bucket
