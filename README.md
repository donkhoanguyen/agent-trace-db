<img src="assets/icon.svg" width="64" height="64" alt="">

# TraceDB

**TL;DR:** We built a small database in Rust for AI agent runs and tested it against ClickHouse. It opened [all 15 test runs faster](results/stage2.1/README.md) and used less disk space on our main data set. ClickHouse was faster for totals, common words and queries during writes. On [two other data sets](results/stage2.1/proof/README.md#swe-agent-and-agentlogs), ClickHouse used 3% to 5% less space. For most teams, we would still choose ClickHouse. We then used the data to [study why agents repeat work](docs/stage-3.md). The planned work is finished. We have not tested Amazon S3, long loads or power cuts.

**[Watch the 10-second demo](https://donkhoanguyen.github.io/agent-trace-db/)** or [try it on your machine](#try-it-in-one-minute).

An AI agent can take hundreds of steps to finish a task. The record of those steps is called a **trace**. When an agent fails, you open its trace to see what it read, which tools it called and where it went wrong.

Traces are awkward to store. Many agents send the whole conversation again with every request, so the same messages appear many times. In our main data set, the inputs add up to 20.9 GB, and [95% of that text](results/context/README.md) had already appeared earlier in the same run.

This project asks two questions. Can a database made for traces beat a well-configured ClickHouse? And what can the traces tell us about how agents work?

## Results

We used 626,278 steps from the public [Exgentic](https://huggingface.co/datasets/Exgentic/traces-v2) data. Times are median milliseconds on one four-core ARM machine. Both programs read local files and sent answers over TCP.

| Task | ClickHouse | TraceDB |
|---|---:|---:|
| Open a run, 15 runs | 11.7 | **8.0** |
| Open the largest run, 271 MB | 246.1 | **159.0** |
| Find a rare word | 6.6 | 7.0 |
| Find a common word | **12.1** | 31.1 |
| Summarize each model | **23.2** | 38.1 |
| Find the 20 most expensive sessions | **16.1** | 22.6 |
| Disk space with a word index | 1,314 MB | **485 MB** |

Bold marks the better result. We treat gaps below one millisecond as equal. ClickHouse uses the best table design we found for it, not its default setup.

The connection matters for large answers. When TraceDB sent its answers through a pipe, it lost the two largest runs. [Read the full results and test conditions](results/stage2.1/README.md).

## How it works

TraceDB uses [Apache DataFusion](https://datafusion.apache.org/), a library that runs SQL. It keeps its data in Parquet files:

- **Steps**, sorted by run. All steps of one run sit together, so the program can read them quickly.
- **Messages**, saved once per run. Each step keeps a list of message numbers. The program joins the messages again when you ask for the full text, and the result matches the original byte for byte.
- **A summary**, sorted by time. It holds only the short fields that totals need.
- **A word index**, which lists the messages that contain each word.

You can add steps while other programs read. TraceDB can also read a store from S3 and answer questions over HTTP. [Stage 2](docs/stage-2.md) explains the design. [Stage 2.1](docs/stage-2.1.md) explains the index, writes and S3.

## Should you use it?

Use ClickHouse if you need one database for many kinds of questions.

TraceDB may be useful if you mostly open single runs and your agents resend the whole conversation. It is a research program. The HTTP server has no login and only accepts connections from the same machine.

## Try it in one minute

You need curl, tar and Linux on ARM64 or x86-64 with glibc 2.28 or later. Most systems since 2019 have it, but Alpine does not. The sample holds three made-up agent runs.

```sh
curl -fL "https://github.com/donkhoanguyen/agent-trace-db/releases/download/v0.1.0/tracestore-v0.1.0-$(uname -m)-linux.tar.gz" | tar xz
cd tracestore-v0.1.0-$(uname -m)-linux
./tracestore build --from sample.parquet
./tracestore sessions
./tracestore trace fix-total
./tracestore search SyntaxError
```

The last command finds the test that failed after a made-up agent broke the code. Add `--full` to `trace` to see the messages. To load your own data, [write a Parquet file with these columns](examples/README.md).

We have not tested macOS. The program does not run on Windows.

## Try 150 real sessions

You need Linux on ARM64 or x86-64, stable Rust with Cargo, a C linker, Bash, curl, tar, dpkg-deb and sha256sum. You do not need Docker or root access.

The example uses ClickHouse to turn the public files into one row per step. The scripts install a fixed version inside the project folder. Its server has no password and listens on `127.0.0.1`, so use a machine that only you can access.

1. Download ClickHouse and the sample. Start the server and leave this terminal open.

   ```sh
   scripts/setup-clickhouse
   scripts/fetch-exgentic --sample
   scripts/ch server
   ```

2. Open a second terminal in the same folder. Build both programs. The first build can take more than ten minutes.

   ```sh
   cargo build --release --locked --workspace
   ```

3. Load the sample, export its steps and build a TraceDB store.

   ```sh
   target/release/tracedb --sample ingest exgentic
   scripts/ch -q "SELECT * FROM tracedb.sample_trace
     ORDER BY trace_id, start_time, span_id FORMAT Parquet" > .local/sample.parquet
   target/release/tracestore build --from .local/sample.parquet
   target/release/tracestore verify --from .local/sample.parquet
   ```

   `verify` should report that all fields match in 15,093 steps.

4. Ask some questions.

   ```sh
   target/release/tracestore search error --limit 3
   target/release/tracestore trace d35ef400ff7ca6e2943c4f34e9040e21
   target/release/tracestore stats --by model
   target/release/tracestore sessions --limit 5
   target/release/tracestore sql 'SELECT count(*) FROM spans'
   ```

Add `--full` to `trace` to see the messages. Press Ctrl+C in the first terminal to stop ClickHouse. TraceDB does not need it after step 3.

Everything you download or build goes into `.local/` and `target/`. Git ignores both. `build` never replaces a store. To repeat step 3, delete `.local/store` first.

The project has two programs. `tracestore` is the TraceDB database. `tracedb` is the tool we used to load and test ClickHouse. The [ClickHouse guide](docs/clickhouse-guide.md) covers `tracedb` and the full data.

## What we learned

| Stage | Question | Short answer |
|---|---|---|
| [1. ClickHouse](docs/stage-1.md) | How much does row order matter? | Often a lot. One question took 539 ms in one order and 23 ms in another. |
| [1.5. Storage designs](docs/stage-1.5.md) | What is the best design to beat? | One full table sorted by run and a small one sorted by time. It cut ClickHouse from 3.88 to 1.31 GB. |
| [2. First version](docs/stage-2.md) | Can our own store beat that? | Only for small runs. Large runs and searches were slow. |
| [2.1. Current version](docs/stage-2.1.md) | Can we fix the slow parts? | Mostly. It now opens runs faster, but ClickHouse is still better for general use. |
| [3. Repeated work](docs/stage-3.md) | Do agents waste steps? | Sometimes. But some steps that look wasted catch mistakes. |

## Limits

- We tested on one machine with files already in memory. We used a local copy of the S3 service, not Amazon S3.
- We chose the questions ourselves. We have not checked them with people who investigate agent runs.
- Stage 3 studies past runs. It does not prove that skipping a step saves money or helps an agent.

Each results page lists its own limits and how to repeat the test.

## Find your way around

| Folder | Contents |
|---|---|
| [`store/`](store) | The TraceDB database, `tracestore` |
| [`src/`](src) and [`sql/`](sql) | The ClickHouse tool, `tracedb`, and its queries |
| [`docs/`](docs) | One article per stage, and the ClickHouse guide |
| [`examples/`](examples) | A made-up sample, and how to use your own data |
| [`results/`](results) | Findings, with the measurements behind them |
| [`study/`](study) | Code and steps to repeat each test |

## Run the tests

```sh
cargo fmt --all --check
cargo clippy --release --workspace --all-targets -- -D warnings
cargo test
cargo test --release -p tracestore
```

This test compares both databases on made-up steps. It needs Python 3.11 or later and `scripts/setup-clickhouse`.

```sh
TRACESTORE="$PWD/target/release/tracestore" python3 -B study/stage2/test_stage2.py
```

These tests need the ClickHouse server and the sample from step 3.

```sh
cargo test -- --ignored --test-threads=1
```

## License and data

The code uses the [Apache License 2.0](LICENSE). The data sets keep their own licenses.

This repository holds measurements and a made-up sample, not real trace text. The scripts download the data from its publishers:

- [Exgentic Traces v2](https://huggingface.co/datasets/Exgentic/traces-v2), CDLA-Permissive-2.0
- [AgentLogs](https://huggingface.co/datasets/risenlab/agentlogs) by RISEN Lab, CC BY 4.0
- [SWE-agent trajectories](https://huggingface.co/datasets/nebius/SWE-agent-trajectories) by Nebius, CC BY 4.0
