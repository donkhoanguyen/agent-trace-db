-- One row per session in the two benchmarks. Runs and tasks get plain numbers here,
-- so the Python step never sees an ID from the traces.
WITH
    -- Join back-to-back calls of one kind, as Stage 1.5 does. Keep where each block starts.
    paths AS (
        SELECT session_id, trace_id, arraySort(groupArray((pos, tool_label))) AS p,
               arrayFilter((x, i) -> i = 1 OR x.2 != p[i - 1].2, p, arrayEnumerate(p)) AS b,
               range(1, length(b) + 1) AS n,
               'shell:read' AS r, 'shell:change' AS c,
               arrayFilter(i -> b[i].2 = r AND b[i + 1].2 = c, n) AS pairs,
               arrayFilter(i -> b[i + 2].2 = r, pairs) AS triples,
               arrayMin(arrayMap(x -> x.1, arrayFilter(x -> x.2 = r, p))) AS first_read,
               arrayMin(arrayMap(x -> x.1, arrayFilter(x -> x.2 = c AND x.1 > first_read, p))) AS then_change
        FROM steps GROUP BY session_id, trace_id
    ),
    path_marks AS (
        SELECT session_id,
               minIf(b[pairs[1] + 1].1, notEmpty(pairs)) AS pair_at,
               minIf(b[triples[1] + 2].1, notEmpty(triples)) AS triple_at,
               max(notEmpty(pairs) AND b[pairs[1] + 2].2 = r) AS next_is_read,
               max(notEmpty(pairs) AND length(b) > pairs[1] + 1) AS has_next,
               max(first_read > 0 AND then_change > 0
                   AND arrayExists(x -> x.2 = r AND x.1 > then_change, p)) AS loose
        FROM paths GROUP BY session_id
    ),
    repeat_marks AS (
        SELECT session_id,
               countIf(category = 'possible_redundant') AS same,
               countIf(category = 'possible_redundant' AND tool_label = 'search') AS same_search,
               minIf(pos, category = 'possible_redundant') AS same_at,
               countIf(reason = 'new_result_no_known_change') AS fresh
        FROM repeats GROUP BY session_id
    ),
    ends AS (
        SELECT session_id, minIf(pos, tool_label IN ('submit', 'finish')) AS end_at FROM steps GROUP BY session_id
    )
SELECT s.benchmark AS benchmark, s.harness AS harness, s.model AS model,
       dense_rank() OVER (ORDER BY e.benchmark, run_id) AS run,
       -- Two BrowseCompPlus questions can share an ID, so use the text there.
       dense_rank() OVER (ORDER BY e.benchmark, if(e.benchmark = 'browsecompplus', toString(task_texts[1]), task_ids[1])) AS task,
       calls, toUInt8(ifNull(e.success, 0)) AS success, toUInt8(ifNull(score, 0) = 1) AS score,
       toUInt8(finished) AS finished, toUInt8(graded) AS graded, resolved,
       length(task_ids) AS ids, length(task_texts) AS texts,
       same, same_search, same_at, fresh, end_at,
       pair_at, triple_at, toUInt8(next_is_read) AS next_is_read, toUInt8(has_next) AS has_next, toUInt8(loose) AS loose
FROM sessions AS s
INNER JOIN file(concat({dir:String}, '/extra.native'), Native) AS e ON s.session_id = e.session_id
LEFT JOIN repeat_marks AS m ON s.session_id = m.session_id
LEFT JOIN path_marks AS p ON s.session_id = p.session_id
LEFT JOIN ends AS d ON s.session_id = d.session_id
WHERE s.benchmark IN ('browsecompplus', 'swebench')
ORDER BY run, task
FORMAT TSVWithNames
