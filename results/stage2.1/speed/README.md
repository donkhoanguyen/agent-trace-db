# Stage 2.1 speed tests

The word index cut the time to find the newest 20 steps with `error` from 618.94 to 28.89 ms. ClickHouse still took only 12.64 ms. For `walrus`, the two stores were within 0.36 ms. On the same kind of local TCP connection, tracestore returned both large answers faster than ClickHouse. It still lost over a pipe.

We used one four-core Linux machine, one client and the same 626,278 steps in each store. The tests checked the complete tab-separated answer against ClickHouse before accepting a time. They compared SHA-256 digests outside the timer. Each test also ran without sending rows. The times below include sending the answer unless stated otherwise. Each engine ran once to warm up before timed repeats. The [machine and versions](search/environment.json) and the raw measurements are included here.

## Word search

The [six-word test](search/measurements.tsv) asked for up to 20 newest matches. Times are medians of three repeats in milliseconds. Tracestore used a pipe. ClickHouse used HTTP over local TCP. The last column shows ClickHouse with its word index disabled.

| Word | Matching steps | Before | After, no index | After, indexed | ClickHouse | ClickHouse, no index |
|---|---:|---:|---:|---:|---:|---:|
| the | 429,706 | 296.33 | 596.38 | 39.32 | 14.17 | 40.13 |
| error | 257,697 | 618.94 | 595.75 | 28.89 | 12.64 | 54.33 |
| refund | 46,777 | 2,241.35 | 606.75 | 26.41 | 12.20 | 143.22 |
| kubernetes | 37 | 2,939.64 | 579.66 | 6.18 | 7.18 | 3,891.54 |
| walrus | 12 | 3,063.55 | 590.96 | 6.80 | 6.44 | 4,420.41 |
| zzqxabsent | 0 | 3,042.82 | 578.45 | 4.21 | 6.18 | 4,342.51 |

**Without an index, the newest 20 matches for `the` took twice as long as before.** The new scan checks every saved message. The old query can stop early when it finds enough recent matches. For [counts of all matches](search/summary.tsv), the new scan beat the old query for all six words. With indexes, counting `the` took 19.45 ms against ClickHouse’s 4.17 ms. Counting `walrus` took 4.65 against 4.05 ms.

The [first indexed search](search/first.tsv) fills a cache of the pieces each step uses. In three fresh processes, the median first and second searches took 111.967 and 41.666 ms for `the`, 100.782 and 30.856 ms for `error`, and 14.872 and 6.758 ms for `walrus`. We opened the store with `SELECT 1` first. The operating system could still have the files in memory.

### Build cost

We [built the same snapshot twice](build.tsv), first without an index and then with one. Both copies matched the source in every field. The steps, pieces and summary files were byte-identical. The [index](after_pipe/sizes.tsv) added 122,643,927 bytes to 362,798,494 bytes of Parquet files. ClickHouse used 248,534,109 bytes for its index. Build time increased from 77.16 to 90.05 seconds. The 12.89 second difference is one pair of runs. It includes any difference in file caching.

## Full runs

The [Stage 2 benchmark](../../../study/stage2/bench.py) selected 15 runs. Each row below shows the median of three repeats in milliseconds for one of the largest answers. ClickHouse used HTTP over local TCP in all runs. Its column comes from the after test over TCP. Tracestore used the same chunk format over a pipe or a local TCP socket.

| Answer bytes | Steps | [Before pipe](before_pipe/measurements.tsv) | [After pipe](after_pipe/measurements.tsv) | [Before TCP](before_tcp/measurements.tsv) | [After TCP](after_tcp/measurements.tsv) | ClickHouse |
|---:|---:|---:|---:|---:|---:|---:|
| 24,252,147 | 805 | 105.99 | 37.24 | 95.45 | 23.83 | 39.20 |
| 93,235,471 | 1,214 | 428.30 | 116.56 | 379.34 | 64.70 | 92.40 |
| 270,934,729 | 836 | 1,350.42 | 312.86 | 1,182.55 | 159.61 | 235.78 |

The [transfer test](transfer.tsv) sent ready bytes to the same Python reader without running a query. Across seven repeats, 93,235,471 bytes took a median 88.948 ms over the pipe and 43.796 ms over TCP. For 271,000,000 bytes the medians were 260.112 and 127.114 ms. This measures both ends of the connection, including the reader. It does not isolate Python from the operating system.

A [second test](full/summary.tsv) alternated the order of both versions and ClickHouse. It used seven timed repeats per run. The three smallest runs by step count (10 to 19 steps) went from 7.73 to 7.99 ms over TCP and from 7.83 to 7.97 ms over a pipe. The next group (27 to 36 steps) went from 7.80 to 7.31 ms over TCP. The smallest group still needs work.

## Summaries

The [before](before_pipe/summary.tsv) and [after](after_pipe/summary.tsv) tests used five rounds of three repeats. Model summaries went from 35.75 to 39.40 ms and session ranking from 20.77 to 22.32 ms. ClickHouse took 23.75 and 16.64 ms in the after test. In a separate exploratory trial, disabling early Parquet filtering changed model summaries from 39.3 to 28.6 ms but session ranking from 20.8 to 22.8 ms. That trial did not check the answer bytes. We kept the existing setting.
## What changed

The [search code](../../../store/src/search.rs) finds matching saved messages. It checks which steps use those messages and searches the other text fields by step. It passes the matching row numbers to the Parquet reader. An input can repeat a message many times. That step still counts once.

The [splitter](../../../store/src/storage/split.rs) cuts immediately after a message. The next byte is a space, tab, carriage return, line feed, comma or closing bracket. Each separates words. Inputs the splitter cannot divide stay whole. A word therefore cannot cross a cut. The [word rules](../../../store/src/functions.rs) preserve case. Only ASCII letters and digits are valid in a query word. Non-ASCII bytes belong to the surrounding word, so `caf` does not match `café`. The [search tests](../../../store/tests/search.rs) compare the results with whole inputs, including missing values, combinations of filters and limits.

Each local part can have a [word index](../../../store/src/search/index.rs). It lists words in order and stores the gaps between successive message or step numbers for each field. Search reads the relevant pages and caches ranges of message numbers used by steps. Without the index, it scans the saved text. Negation and remote reads use the general evaluator, which can rebuild inputs. The timed tests cover one local part.

For large answers, [the old query](before_tcp/measurements.tsv) spent 113.67 ms producing the 93 MB result without sending rows and 379.34 ms sending the complete result over TCP. [The new query](after_tcp/measurements.tsv) took 18.82 ms and 64.70 ms. The old plan copied the rebuilt text again while merging sorted rows. The [new plan](../../../store/src/rebuild.rs) merges the rows first when the sort keys permit it. It prepares up to four jobs at a time and keeps their order. When joined inputs are the last operation, it escapes each saved piece once and writes directly from those bytes. Escapes replace individual bytes, so joining escaped pieces gives the same output. Other plans still rebuild the requested inputs.

## How to repeat the measurements

Use the [Stage 2 setup](../../../study/stage2/README.md) with ClickHouse on port 19091. Use the same four cores for each program. Set `L` to the directory that contains `input/`. Set `OLD` to the release binary from `2f24058`. Set `NEW` to the release binary from `291f992`. Run from the repository root. Choose unused output directories.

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

The before runs used a hard-linked copy of `store` named `stage21_speed_plain`. The [before](before_pipe/environment.json) and [after](after_pipe/environment.json) files give the snapshot, binary and file checksums. To add missing indexes to an existing local store, run `"$NEW" --store "$P" index` after the tests. Reopen the store to use them. Append and compact index new parts that share messages.
