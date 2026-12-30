-- Read this first. Large gaps limit what the other reports can say.
SELECT measure, value FROM (
    SELECT [('spans', sum(spans)), ('traces', sum(traces)), ('sessions', count()),
            ('sessions_with_tool_calls', countIf(calls > 0)),
            ('sessions_with_known_outcome', count(success)),
            ('sessions_with_success', countIf(ifNull(success, false)))] AS m FROM sessions
    UNION ALL
    SELECT [('tool_calls', count()), ('failed_calls', countIf(failed)),
            ('calls_without_name_or_arguments', countIf(NOT has_input)),
            ('calls_without_result', countIf(NOT has_result)),
            ('calls_of_unknown_kind', countIf(kind = 'unknown')),
            ('overlapping_calls', countIf(overlap))] FROM steps
    UNION ALL
    SELECT [('repeated_calls', count())] FROM repeats
)
ARRAY JOIN m.1 AS measure, m.2 AS value
FORMAT TSVWithNames
