SELECT toDate(start_time) AS day, model, count() AS calls,
       sum(failed) AS errors, sum(tokens) AS input_tokens
FROM tracedb.study_feed GROUP BY day, model ORDER BY day, model
