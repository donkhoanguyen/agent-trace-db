-- One row per tool call. Keep hashes of the text, not the text.
-- Kinds are guesses from the tool name or shell command:
--   read, check (runs tests), change (may alter state), unknown.
-- Anything unclear must stay unknown, so we don't call a repeat redundant by mistake.
WITH
    ifNull(tool, '') AS raw_tool,
    ifNull(tool_arguments, '') AS args,
    replaceRegexpOne(raw_tool, '^mcp__.+?__', '') AS short_tool,
    -- spotify__show_song becomes show_song
    replaceRegexpOne(lower(short_tool), $$^.*(__|\.)$$, '') AS verb,
    match(verb, '^(bash|shell|sh|terminal|local_shell|shell_command|(execute|run|exec)_(bash|shell|command|shell_command))$') AS is_shell,
    multiIf(JSONExtractString(args, 'command') != '', JSONExtractString(args, 'command'),
            JSONExtractString(args, 'cmd') != '', JSONExtractString(args, 'cmd'), args) AS command,
    -- Hide quoted text so a | or ; inside it doesn't look like shell syntax.
    -- Keep double quotes that can run another command.
    replaceRegexpAll(replaceRegexpAll(command, $$'[^']*'$$, 'Q'), $$"(?:[^"\\$`]|\\.|\$[A-Za-z_{])*"$$, 'Q') AS unquoted,
    replaceRegexpAll(unquoted, $$[0-9&]?>>?\s*/dev/null|[0-9]?>&[0-9]$$, '') AS plain,
    arrayFilter(x -> x != '', arrayMap(
        x -> replaceRegexpOne(trim(BOTH ' \t\r' FROM x), $$^([A-Za-z_][A-Za-z0-9_]*=\S*\s+)+$$, ''),
        splitByRegexp($$&&|\|\||[;|\n]$$, plain))) AS parts,
    x -> match(x, $$^(cd|pwd|ls|cat|head|tail|grep|egrep|rg|find|wc|echo|which|file|stat|tree|diff|cut|uniq|sort|true|nl|sed\s+-n|git\s+(status|diff|log|show|grep|blame|ls-files))(\s|$)$$)
        -- These options write files or run other programs.
        AND NOT match(x, $$\s-(delete|exec|ok|fprint|fls|-output|-in-place|-pre)|^sed\s.*\s-\w*i|^sort(\s.*)?\s-\w*o$$) AS is_read,
    x -> match(x, $$^((python[0-9.]*\s+-m\s+)?(pytest|unittest|tox|nose2?)|python[0-9.]*\s+(\S*/)?(runtests|manage)\.py(\s+test)?|(\S*/)?runtests\.py|(cargo|go|npm|yarn|pnpm|make)\s+test)(\s|$)$$) AS is_check,
    x -> match(x, $$^(rm|mv|cp|mkdir|rmdir|touch|tee|chmod|ln|patch|truncate|apply_patch|sed\s+(-\S+\s+)*(-i|--in-place)|git\s+(add|apply|checkout|restore|reset|revert|stash|commit|clean|merge|rebase|rm|mv|switch|pull|cherry-pick)|(python[0-9.]*\s+-m\s+)?pip[0-9.]*\s+(install|uninstall)|(apt|apt-get|conda|npm)\s+(install|remove))(\s|$)$$) AS is_change,
    multiIf(
        position(plain, '>') > 0 OR arrayExists(is_change, parts), 'change',
        empty(parts) OR match(replaceAll(plain, '&&', ''), $$[`&<'"]|\$\($$), 'unknown',
        arrayAll(is_read, parts), 'read',
        arrayAll(x -> is_read(x) OR is_check(x), parts), 'check',
        'unknown') AS shell_kind,
    multiIf(
        is_shell, shell_kind,
        startsWith(verb, 'str_replace'), if(command = 'view', 'read', 'change'),
        verb IN ('reboot_device', 'grant_app_permission', 'reseat_sim_card', 'login', 'logout'), 'change',
        verb IN ('can_send_mms', 'run_speed_test'), 'read',
        match(verb, '^(run_tests?|test)$'), 'check',
        match(verb, '^(get|show|search|list|find|read|view|lookup|check|calculate|fetch|retrieve|grep|glob|ls|think)(_|$)'), 'read',
        match(verb, '^(add|apply|approve|book|cancel|clear|complete|create|delete|disable|edit|enable|exchange|finish|insert|like|modify|move|multiedit|pay|place|post|refuel|remove|reset|resume|return|send|set|submit|suspend|toggle|transfer|unlike|update|upload|write)(_|$)'), 'change',
        'unknown') AS kind
SELECT session_id, benchmark, harness, trace_id, span_id, start_time, end_time,
       -- Free text can appear as a tool name if a model makes one up.
       multiIf(is_shell, concat('shell:', kind), match(short_tool, '^[A-Za-z0-9_.:-]{1,64}$'), short_tool, '(other)') AS tool_label,
       kind,
       status_code = 2 AS failed,
       raw_tool != '' AND args != '' AS has_input,
       ifNull(tool_result, '') != '' AS has_result,
       sipHash64(raw_tool, args) AS call_hash,
       sipHash64(ifNull(tool_result, '')) AS result_hash,
       toUInt64(length(ifNull(tool_result, ''))) AS result_bytes
FROM tracedb.{table:Identifier}
WHERE operation = 'execute_tool'
FORMAT Native
