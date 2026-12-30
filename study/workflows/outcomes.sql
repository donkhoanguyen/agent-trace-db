-- Compare sessions with and without each pattern. This cannot show cause.
-- The matched difference compares sessions with the same harness, model and rough
-- number of calls. Bands double in size: 1, 2-3, 4-7 and so on.
WITH marks AS (
    SELECT DISTINCT session_id, benchmark, 'repeat' AS kind, category AS item FROM repeats
    UNION ALL
    SELECT session_id, benchmark, 'sequence', item FROM sequences WHERE (benchmark, item) IN (
        -- The five most common sequences of each length.
        SELECT benchmark, item FROM sequences GROUP BY benchmark, size, item
        ORDER BY count() DESC, item LIMIT 5 BY benchmark, size)
), items AS (
    SELECT benchmark, kind, item, count() AS support FROM marks
    GROUP BY ALL HAVING support >= {min:UInt32}
), compared AS (
    SELECT i.benchmark AS benchmark, i.kind AS kind, i.item AS item, support,
           harness, model, floor(log2(calls)) AS band, success,
           (session_id, i.kind, i.item) IN (SELECT session_id, kind, item FROM marks) AS has
    FROM items AS i INNER JOIN sessions AS s ON i.benchmark = s.benchmark
    WHERE calls > 0
), groups AS (
    SELECT benchmark, kind, item, support, harness, model, band, countIf(has) AS marked,
           countIf(has AND success IS NOT NULL) AS n1, countIf(has AND ifNull(success, false)) AS y1,
           countIf(NOT has AND success IS NOT NULL) AS n0, countIf(NOT has AND ifNull(success, false)) AS y0
    FROM compared
    GROUP BY ALL
)
SELECT benchmark, kind, item, any(support) AS sessions,
       uniqExactIf(harness, marked > 0) AS harnesses, uniqExactIf(model, marked > 0) AS models,
       sum(n1) AS with_known, sum(y1) AS with_success, sum(n0) AS without_known, sum(y0) AS without_success,
       sumIf(n1, n0 > 0) AS compared_with, sumIf(n0, n1 > 0) AS compared_without,
       if(compared_with > 0, round(100 * sumIf((y1 * n0 - y0 * n1) / (n1 + n0), n1 > 0 AND n0 > 0)
           / sumIf(n1 * n0 / (n1 + n0), n1 > 0 AND n0 > 0), 1), NULL) AS matched_difference_points
FROM groups
GROUP BY benchmark, kind, item
ORDER BY benchmark, kind, sessions DESC, item
FORMAT TSVWithNames
