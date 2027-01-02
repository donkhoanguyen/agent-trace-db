# Use your own traces

`sample.parquet` holds three made-up agent runs with 33 steps. It contains no real trace text. `make-sample.py` writes it.

To use your own data, write one Parquet file with one row per step. `build` needs the rows sorted by `trace_id`, `start_time` and `span_id`. `append` accepts any order.

Include all 23 columns. The ready-made commands read most of them and stop if one is missing. Columns marked "may be empty" must exist, but can hold null. Use the same column types as the sample.

| Column | Type | May be empty | Meaning |
|---|---|---|---|
| `trace_id` | text | No | The run |
| `span_id` | text | No | The step. Unique inside its run |
| `parent_span_id` | text | Yes | The step that started this one |
| `start_time` | UTC time, microseconds | No | When the step started |
| `end_time` | UTC time, microseconds | Yes | When the step ended |
| `name` | text | No | A short label for the step |
| `operation` | text | No | `chat` for a request to a model, `execute_tool` for a tool |
| `actor_role` | text | Yes | Who acted, such as `assistant` |
| `model` | text | Yes | The model that answered |
| `tool` | text | Yes | The tool that ran |
| `status_code` | integer | No | `2` marks an error |
| `status_message` | text | Yes | The error text |
| `input_tokens`, `output_tokens` | integer | Yes | Tokens in the request and the answer |
| `input_messages` | text | Yes | The whole conversation sent to the model, as a JSON list of messages |
| `output_messages` | text | Yes | The answer |
| `tool_arguments`, `tool_result` | text | Yes | What the tool received and returned |
| `session_id` | text | No | The session. Repeat these last five values on each row |
| `benchmark`, `harness` | text | No | The group of tasks, and the program that ran the agent |
| `session_success` | true or false | Yes | Whether the session succeeded |
| `agent_cost` | number | Yes | Cost of the whole session in US dollars |

TraceDB splits `input_messages` into messages and saves each one once per run. Text in any other form is still stored, but you may save no space.

If your columns have other names, describe them in a JSON file and pass it with `build --layout`. You can then use `sql` on your columns. The other query commands expect the names above.

Check the result against your file:

```sh
tracestore build --from steps.parquet
tracestore verify --from steps.parquet
```
