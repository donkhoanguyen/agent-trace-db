SELECT day, model, sum(calls), sum(errors), sum(input_tokens)
FROM tracedb.study_daily GROUP BY day, model ORDER BY day, model
