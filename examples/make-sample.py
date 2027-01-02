"""Write examples/sample.parquet: three made-up agent runs, with no real trace text.

Run from the repo root: python3 examples/make-sample.py
It uses the ClickHouse program from scripts/setup-clickhouse to write the Parquet file.
"""
import json
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
COLUMNS = {
    'session_id': 'String', 'benchmark': 'String', 'harness': 'String',
    'session_success': 'Nullable(Bool)', 'agent_cost': 'Nullable(Float64)',
    'trace_id': 'String', 'span_id': 'String', 'parent_span_id': 'Nullable(String)',
    'name': 'String', 'operation': 'String', 'actor_role': 'Nullable(String)',
    'model': 'Nullable(String)', 'tool': 'Nullable(String)',
    'start_time': "DateTime64(6, 'UTC')", 'end_time': "Nullable(DateTime64(6, 'UTC'))",
    'status_code': 'Int32', 'status_message': 'Nullable(String)',
    'input_tokens': 'Nullable(Int64)', 'output_tokens': 'Nullable(Int64)',
    'input_messages': 'Nullable(String)', 'output_messages': 'Nullable(String)',
    'tool_arguments': 'Nullable(String)', 'tool_result': 'Nullable(String)',
}
SYSTEM = 'You are a careful coding agent. Read the code, make a small change and test it.'
# Each run: name, model, success, cost, task, then (what the agent says, tool, input, result, failed).
RUNS = [
    ('fix-login', 'model-a', True, 0.12, 'Users cannot log in when their email has a capital letter.', [
        ('I will find the login code.', 'bash', 'grep -rn "def login" app/', 'app/auth.py:12:def login(email, password):', False),
        ('I will read it.', 'read', 'app/auth.py', 'def login(email, password):\n    user = USERS.get(email)\n    return user and user.check(password)', False),
        ('The lookup uses the email as typed. I will change it to lower case.', 'edit', 'USERS.get(email) -> USERS.get(email.lower())', 'Edited app/auth.py', False),
        ('I will run the tests.', 'bash', 'python -m pytest tests/test_auth.py', '6 passed', False),
    ]),
    ('fix-total', 'model-b', False, 0.31, 'The cart shows the wrong total when a discount applies.', [
        ('I will read the cart code.', 'read', 'shop/cart.py', 'def total(items, discount):\n    return sum(i.price for i in items) - discount', False),
        ('The discount is a percentage, so I will change the formula.', 'edit', '- discount -> * (1 - discount / 100)', 'Edited shop/cart.py', False),
        ('I will run the tests.', 'bash', 'python -m pytest tests/test_cart.py', '5 passed', False),
        ('I will tidy the code before I finish.', 'edit', 'remove the debug line', 'Edited shop/cart.py', False),
        ('I will check that it still loads.', 'bash', 'python -c "import shop.cart"', 'SyntaxError: unterminated string literal (shop/cart.py, line 9)', True),
    ]),
    ('add-export', 'model-a', True, 0.18, 'Add a button that exports the report as CSV.', [
        ('I will look for the report page.', 'bash', 'ls web/pages', 'home.py\nreport.py', False),
        ('I will read it.', 'read', 'web/pages/report.py', 'def report(rows):\n    return table(rows)', False),
        ('I will add the button.', 'edit', 'return table(rows) -> return table(rows) + csv_button(rows)', 'Edited web/pages/report.py', False),
        ('I will run the tests.', 'bash', 'python -m pytest tests/test_report.py', '1 error: name csv_button is not defined', True),
        ('I forgot the import.', 'edit', 'add: from web.parts import csv_button', 'Edited web/pages/report.py', False),
        ('I will run the tests again.', 'bash', 'python -m pytest tests/test_report.py', '4 passed', False),
    ]),
]


def steps():
    for number, (trace, model, success, cost, task, actions) in enumerate(RUNS, 1):
        clock = datetime(2026, 1, 5, 9 + number)
        count = 0

        def step(seconds, **fields):
            nonlocal clock, count
            count += 1
            start, clock = clock, clock + timedelta(seconds=seconds)
            return dict.fromkeys(COLUMNS) | {
                'session_id': f'session-{number}', 'benchmark': 'made-up', 'harness': 'example',
                'session_success': success, 'agent_cost': cost, 'trace_id': trace,
                'span_id': f'{trace}-{count:02}', 'status_code': 1,
                'start_time': start.isoformat(' ', 'microseconds'),
                'end_time': clock.isoformat(' ', 'microseconds'),
            } | fields

        def message(role, text):
            return {'role': role, 'parts': [{'type': 'text', 'content': text}]}

        talk = [message('system', SYSTEM), message('user', task)]
        for say, tool, arguments, result, failed in [*actions, ('I am done.', None, '', '', False)]:
            answer = message('assistant', say)
            text = json.dumps(talk)
            # Every request sends the whole conversation again. This is the part TraceDB saves once.
            yield step(3, name=f'chat {model}', operation='chat', actor_role='assistant', model=model,
                       input_tokens=len(text) // 4, output_tokens=len(say) // 4,
                       input_messages=text, output_messages=json.dumps([answer]))
            if tool:
                yield step(1, name=f'execute_tool {tool}', operation='execute_tool', tool=tool,
                           tool_arguments=arguments, tool_result=result, status_code=2 if failed else 1,
                           status_message=result if failed else None)
                talk += [answer, message('tool', result)]


rows = sorted(steps(), key=lambda row: (row['trace_id'], row['start_time'], row['span_id']))
subprocess.run(
    [ROOT / '.local/bin/clickhouse', 'local', '--input-format', 'JSONEachRow',
     '--structure', ', '.join(f'{name} {kind}' for name, kind in COLUMNS.items()),
     '--query', 'SELECT * FROM table ORDER BY trace_id, start_time, span_id FORMAT Parquet'],
    input='\n'.join(map(json.dumps, rows)).encode(),
    stdout=open(ROOT / 'examples/sample.parquet', 'wb'), check=True)
print(f'Wrote {len(rows)} steps')
