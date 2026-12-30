-- Count groups containing at least one step, independent of the query planner.
-- A mark starts at the sum of all earlier group sizes in this part.
WITH boundaries AS (
    SELECT part_name, mark_number,
           toUInt64(sum(rows_in_granule) OVER (PARTITION BY part_name ORDER BY mark_number
               ROWS UNBOUNDED PRECEDING) - rows_in_granule) AS first_row
    FROM mergeTreeIndex('tracedb', {source:String})
    WHERE rows_in_granule > 0
), hits AS (
    SELECT e.id AS id, count() AS n
    FROM (
        SELECT {key:Identifier} AS id, _part AS part_name, _part_offset AS pos
        FROM tracedb.{table:Identifier}
    ) AS e
    ASOF INNER JOIN boundaries AS b ON e.part_name = b.part_name AND e.pos >= b.first_row
    GROUP BY e.id, e.part_name, b.mark_number
), per_run AS (
    SELECT id, sum(n) AS steps, count() AS groups_used FROM hits GROUP BY id
)
SELECT count(), sum(steps), countIf(groups_used = 1), quantileExact(0.5)(groups_used),
       quantileExact(0.95)(groups_used), max(groups_used)
FROM per_run
