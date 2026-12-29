INSERT INTO tracedb.study_session
SELECT session.id, entry_index,
       multiIf(NOT parsed, 'unparsed', coalesce(data.kind, data.role, data.object, 'other')),
       ifNull(data.model, ''), data.created,
       data.usage.prompt_tokens, data.usage.completion_tokens,
       toJSONString((data.content.text, data.choices.delta.content,
           arrayMap(choice -> arrayMap(call -> call.function_arguments,
               choice.delta.tool_calls), data.choices)))
FROM file({shard:String}, Parquet)
SETTINGS max_threads=2, max_insert_threads=1
