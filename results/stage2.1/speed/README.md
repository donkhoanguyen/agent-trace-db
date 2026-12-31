# Stage 2.1 speed tests

The word index cut the time to find the newest 20 steps with `error` from 567.58 to 26.28 ms. ClickHouse still took only 12.17 ms. For rare words such as `walrus`, the two stores were within 0.4 ms. Small runs are also a little faster than before. On the same kind of local TCP connection, tracestore returned the three largest runs faster than ClickHouse. Over a pipe it still lost on the two largest runs. With 64 clients and some searches in the mix, tracestore went from 34.83 to 206.22 requests per second.

These comparisons still lose:

- Common words take two to three times as long as in ClickHouse, even with the index.
- Without an index, the newest matches for `the` take about twice as long as before. `error` is also slightly slower.
- Model summaries and session ranking are not faster, and ClickHouse still wins both.
- An index makes appends slower.

We used one four-core Linux machine and the same 626,278 steps in each store. The query tests used one client unless stated otherwise. The tests checked the complete tab-separated answer against ClickHouse before accepting a time. They compared SHA-256 digests outside the timer. The times below include sending the answer. Each engine ran once to warm up before timed repeats. The [machine and versions](search/environment.json) and the raw measurements are included here. "Before" is the Stage 2 program at commit `2f24058`.

## Word search

The [six-word test](search/measurements.tsv) asked for up to 20 newest matches. Times are medians of three repeats in milliseconds. Tracestore used a pipe. ClickHouse used HTTP over local TCP. The last column shows ClickHouse with its word index disabled.

| Word | Matching steps | Before | After, no index | After, indexed | ClickHouse | ClickHouse, no index |
|---|---:|---:|---:|---:|---:|---:|
| the | 429,706 | 302.07 | 576.16 | 41.46 | 13.08 | 44.74 |
| error | 257,697 | 567.58 | 595.08 | 26.28 | 12.17 | 42.71 |
| refund | 46,777 | 2,303.01 | 596.14 | 24.30 | 12.39 | 150.79 |
| kubernetes | 37 | 2,975.27 | 582.90 | 6.66 | 6.74 | 3,993.40 |
| walrus | 12 | 3,079.82 | 575.25 | 6.33 | 6.70 | 4,482.24 |
| zzqxabsent | 0 | 3,099.42 | 573.96 | 4.20 | 5.86 | 4,468.65 |

**Without an index, the newest 20 matches for `the` took 576.16 ms. The old query took 302.07 ms.** The new scan checks every saved message. The old query can stop early when it finds enough recent matches. `build`, `append` and `compact` add an index by default, so this affects only stores built with `--no-index` or before this change.

This table counts all matches. Times are in milliseconds.

| Word | Before | After, no index | After, indexed | ClickHouse | ClickHouse, no index |
|---|---:|---:|---:|---:|---:|
| the | 2,348.37 | 558.53 | 18.17 | 3.97 | 3,589.51 |
| error | 2,844.38 | 582.54 | 9.46 | 4.01 | 4,132.97 |
| refund | 2,987.23 | 586.62 | 9.21 | 4.14 | 4,365.18 |
| kubernetes | 3,037.23 | 570.75 | 3.94 | 4.13 | 4,331.40 |
| walrus | 3,102.55 | 572.33 | 4.51 | 4.46 | 4,359.19 |
| zzqxabsent | 3,018.32 | 571.58 | 3.30 | 4.05 | 4,309.55 |

The [first indexed search](search/first.tsv) fills a cache of the pieces each step uses. A piece is one saved message. In three fresh processes, the median first and second searches took 108.024 and 43.342 ms for `the`, 97.458 and 30.607 ms for `error`, and 14.788 and 6.379 ms for `walrus`. We opened the store with `SELECT 1` first. The operating system could still have the files in memory.

### Build cost

We [built the same snapshot twice](build.tsv), first without an index and then with one. Both copies matched the source in every field. The steps, pieces and summary files were byte-identical. The [index](after_pipe/sizes.tsv) added 122,643,927 bytes to 362,798,494 bytes of Parquet files. ClickHouse used 248,534,109 bytes for its index. Build time increased from 77.16 to 90.05 seconds. This is one pair of runs, so it includes any difference in file caching.

The `index` command adds the index to an existing store. It took [13.07 seconds and at most 221,356 KiB of memory](index.tsv). It wrote the same bytes as `build`.

## Full runs

The [Stage 2 benchmark](../../../study/stage2/bench.py) selected 15 runs. A [test that alternates the programs](full/summary.tsv) timed each run seven times. Rows group the runs by their number of steps, with three runs in each group. Times are medians in milliseconds. ClickHouse used HTTP over local TCP. Tracestore used the same chunk format over a pipe or a local TCP socket.

| Steps | Before, pipe | After, pipe | Before, TCP | After, TCP | ClickHouse |
|---:|---:|---:|---:|---:|---:|
| 10 to 19 | 7.97 | 7.43 | 7.87 | 7.46 | 10.24 |
| 27 to 36 | 8.05 | 6.88 | 8.16 | 6.81 | 10.31 |
| 41 to 52 | 8.94 | 7.58 | 8.90 | 7.50 | 12.06 |
| 77 to 154 | 14.50 | 11.88 | 13.43 | 10.96 | 13.75 |
| 805 to 1,214 | 438.45 | 120.14 | 375.76 | 66.62 | 96.40 |

These are the three largest runs from the same test:

| Answer bytes | Steps | Before, pipe | After, pipe | Before, TCP | After, TCP | ClickHouse |
|---:|---:|---:|---:|---:|---:|---:|
| 24,252,147 | 805 | 108.04 | 30.50 | 97.75 | 19.57 | 33.61 |
| 93,235,471 | 1,214 | 438.45 | 120.14 | 375.76 | 66.62 | 96.40 |
| 270,934,729 | 836 | 1,353.51 | 307.24 | 1,183.75 | 158.95 | 271.90 |

The pipe itself is slow. The [transfer test](transfer.tsv) sent ready bytes to the same Python reader without running a query. Across seven repeats, 93,235,471 bytes took a median 88.948 ms over the pipe and 43.796 ms over TCP. For 271,000,000 bytes the medians were 260.112 and 127.114 ms. This measures both ends of the connection, including the reader. It does not isolate Python from the operating system.

The peak memory of the tracestore process over a pipe fell from 902,995,968 to 230,019,072 bytes.

## Many clients

The [HTTP test](../../../study/stage2.1/proof/users.py) sent 256 requests from 64 clients. Twelve requests searched for `error`. The others opened runs, listed time windows and asked for summaries. It repeated this three times. Both programs used HTTP over local TCP. The table shows the [median round](http/users.tsv).

| Program | Requests per second | Highest peak memory, bytes |
|---|---:|---:|
| tracestore before, [published by the server test](../proof/users.tsv) | 34.83 | 2,275,598,336 |
| tracestore after | 206.22 | 243,978,240 |
| ClickHouse | 191.60 | 1,608,978,432 |
| ClickHouse, one thread per query | 212.46 | 1,486,290,944 |

No request failed or was refused. Every answer was correct. Tracestore was slightly faster than ClickHouse with its default threads and slightly slower than ClickHouse with one thread per query. Tracestore ran at most four queries at once. In ClickHouse with default threads, the [median time by question](http/questions.tsv) was lower for a run's steps, time windows and word search. The before row comes from an earlier run of the same test, in which ClickHouse served 204.39 requests per second.

## Appends with an index

This test repeats the [published append sequence](../writes/README.md) with an index on every part. A part is a folder of files that one append adds. ClickHouse also kept its word index and synced each insert to disk. Its times come from the published test. The table shows steps per second, from the total time of all batches.

| Steps × batches | [Indexed, no merges](append/indexed.tsv) | [Indexed, automatic merges](append/indexed_auto.tsv) | [No index, no merges](../writes/append.tsv) | [ClickHouse, indexed](../writes/append.tsv) |
|---|---:|---:|---:|---:|
| 100 × 20 | 324.8 | 278.5 | 500.3 | 112.0 |
| 1,000 × 20 | 1,819.6 | 1,673.3 | 2,408.4 | 994.0 |
| 10,000 × 5 | 7,150.9 | 6,261.8 | 8,415.1 | 2,889.5 |
| 50,000 × 1 | 6,969.4 | 7,166.1 | 7,625.1 | 2,654.3 |

**The first column used `--no-auto-merge`, and no merge ran.** Compare it with the published numbers, which also had no merges. The second column used the default. Nine appends started one automatic merge each, and their times include it. The store ended with 11 parts instead of 47. Its indexes used 125,244,685 bytes instead of 139,399,268. ClickHouse merges in the background, so some of its merge work may fall outside its insert times. These are single sequences. One slow ClickHouse insert of 9.8323 seconds is in the 100-step total.

After each batch size, the test compared the ordered keys of every step with ClickHouse. All 622,278 keys matched at the end of both sequences.

## Summaries

The [before](before_pipe/summary.tsv) and [after](after_pipe/summary.tsv) tests used five rounds of three repeats. Model summaries took 35.75 ms before and 35.81 ms after. Session ranking went from 20.77 to 22.27 ms. ClickHouse took 23.33 and 16.29 ms in the after test.

We tried turning off early filtering in the Parquet reader. Model summaries went from about 39 to 29 ms, but opening a small run went from about 8 to 24 ms. We kept the filter on. A setting for each query could help summaries later.

## What changed

The [search code](../../../store/src/search.rs) finds matching saved messages. It checks which steps use those messages and searches the other text fields by step. It passes the matching row numbers to the Parquet reader. An input can repeat a message many times. That step still counts once.

The [splitter](../../../store/src/storage/split.rs) cuts immediately after a message. The next byte is a space, tab, carriage return, line feed, comma or closing bracket. Each separates words. Inputs the splitter cannot divide stay whole. A word therefore cannot cross a cut. The [word rules](../../../store/src/functions.rs) preserve case. Only ASCII letters and digits are valid in a query word. Non-ASCII bytes belong to the surrounding word, so `caf` does not match `café`. The [search tests](../../../store/tests/search.rs) compare the results with whole inputs, including missing values, combinations of filters and limits.

Each local part can have a [word index](../../../store/src/search/index.rs). It lists words in order and stores the gaps between successive message or step numbers for each field. Search reads the relevant pages and caches ranges of message numbers used by steps. Without the index, it scans the saved text. The timed tests cover one local part.

Some searches do not use the index. A condition with `NOT` rebuilds the inputs and checks them. So does every search in a store on S3. Stores with other column layouts search their own columns. These searches give the same answers but do not gain the speed measured here. [Tests](../../../store/tests/places.rs) check remote and custom layouts.

An automatic merge builds an index for its new part. A [test](../../../store/tests/writes.rs) appends runs until a merge happens. It checks 15 searches after every append against a store that keeps inputs whole. It also checks a reader that opened the store before the merge.

For large answers, the old plan copied the rebuilt text again while merging sorted rows. In the [15-run test](full/summary.tsv), it needed up to 277.36 ms to produce an answer without sending rows. The new plan needed up to 32.95 ms. The [new plan](../../../store/src/rebuild.rs) sorts or merges the rows first and joins the messages last. It skips a merge when it reads one sorted file, which helps small runs. It prepares up to four jobs at a time and keeps their order. When joined inputs are the last operation, it escapes each saved piece once and writes directly from those bytes. Escapes replace individual bytes, so joining escaped pieces gives the same output. Other plans still rebuild the requested inputs.

## Which program made each measurement

| Measurement | Commit |
|---|---|
| Builds, transfer test, before tests in `before_pipe` and `before_tcp` | `291f992`, with the Stage 2 binary for the before tests |
| Word search, full runs, summaries | `9cec4c9` |
| Appends, HTTP, `index` command | `c10565f` |

Commit `c10565f` adds automatic merging from main. That changes appends but not the code that answers queries.

## How to repeat the measurements

Use the [Stage 2 setup](../../../study/stage2/README.md) with ClickHouse on port 19091. Use the same four cores for each program. Set `L` to the directory that contains `input/`. Set `OLD` to the release binary from `2f24058`. Set `NEW` to the new release binary. Run from the repository root. Choose unused output directories.

```bash
I=$L/input
M=$I/iceberg/iceberg_trace/metadata/v2.metadata.json
P=$I/stage21_speed_new_plain
N=$I/stage21_speed_new_indexed
/usr/bin/time -f '%e %M' "$NEW" --store "$P" build --from "$M" --no-index
"$NEW" --store "$P" verify --from "$M"
/usr/bin/time -f '%e %M' "$NEW" --store "$N" build --from "$M"
"$NEW" --store "$N" verify --from "$M"
python3 -B study/stage2.1/transfer.py > transfer.tsv
for tag in before after; do
    bin=$OLD
    store=store
    if [ "$tag" = after ]; then
        bin=$NEW
        store=stage21_speed_new_indexed
    fi
    for link in pipe tcp; do
        questions=(full stats sessions token rare)
        if [ "$link" = tcp ]; then questions=(full); fi
        python3 -B study/stage2/bench.py --data "$L" --tracestore "$bin" \
            --store "$store" --out "${tag}_$link" --connection "$link" \
            --designs clickhouse_split datafusion_store --questions "${questions[@]}" \
            --traces 3 --repeats 3
    done
done
python3 -B study/stage2.1/speed.py --before "$OLD" --after "$NEW" \
    --old-store "$P" --new-store "$N" --out search --parts newest count --repeats 3
python3 -B study/stage2.1/speed.py --before "$OLD" --after "$NEW" \
    --old-store "$P" --new-store "$N" --out full --parts full --traces 3 --repeats 7
```

Run the HTTP and append tests with the new binary in `target/release`. `users.py` needs a new directory for its private ClickHouse server. See the [server test](../proof/README.md) for its setup.

```bash
cargo build --release -p tracestore --example load
TRACEDB_LOCAL=$L python3 -B study/stage2.1/proof/users.py --store "$N" \
    --lab "$I/stage21_speed_lab" --copy-tables --requests 512 --rounds 3 \
    --clients 64 --mixes with_search --by-question questions.tsv > users.tsv
python3 -B study/stage2.1/append_indexed.py --data "$I" --out append
python3 -B study/stage2.1/append_indexed.py --data "$I" --out append --auto
```

The before runs used a hard-linked copy of `store` named `stage21_speed_plain`. The [before](before_pipe/environment.json) and [after](after_pipe/environment.json) files give the snapshot, binary and file checksums. To add missing indexes to an existing local store, run `"$NEW" --store "$P" index` after the tests. Reopen the store to use them. Append and compact index new parts that share messages.
