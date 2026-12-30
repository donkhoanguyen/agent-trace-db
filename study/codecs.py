"""Measure ClickHouse column compression with the same rows and fixed granules."""
import csv
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def query(sql, *flags):
    return subprocess.check_output(
        [ROOT / "scripts/ch", "--format=TSV", *flags, "-q", sql], text=True
    ).strip()


def trial(layout, codec, full=False):
    # The source primary key gives a reproducible order without an external sort.
    key = {"time": "start_time,trace_id,span_id", "trace": "trace_id,start_time,span_id"}[layout]
    condition = "" if full else "WHERE cityHash64(trace_id) % 16 = 0"
    expected = "626278\t335077\t20898018014" if full else "39289\t21299\t1530795100"
    name = f"tracedb.study_codec_{time.time_ns()}"
    query(f"""CREATE TABLE {name} (body Nullable(String) CODEC({codec}))
              ENGINE=MergeTree ORDER BY tuple()
              SETTINGS index_granularity=256, index_granularity_bytes=0""")
    try:
        query(f"SYSTEM STOP MERGES {name}")
        start = time.monotonic()
        query(f"""INSERT INTO {name} SELECT input_messages FROM tracedb.spans_{layout} {condition}
                  ORDER BY {key} SETTINGS max_threads=1, max_insert_threads=1,
                  max_block_size=256, min_insert_block_size_rows=4096,
                  min_insert_block_size_bytes=0, max_compress_block_size=1048576""")
        seconds = round(time.monotonic() - start, 3)
        actual = query(f"SELECT count(), count(body), sum(length(body)) FROM {name}")
        if actual != expected:
            raise ValueError(f"Unexpected corpus counts: {actual}")
        sizes = query(f"""SELECT count(),sum(data_compressed_bytes),sum(bytes_on_disk)
                          FROM system.parts WHERE active AND database='tracedb'
                          AND table='{name.split('.')[1]}'""")
        return [layout, codec, seconds, *sizes.split("\t")]
    finally:
        query(f"DROP TABLE {name} SYNC")


if __name__ == "__main__":
    if sys.argv[1:] not in ([], ["--full"]):
        raise SystemExit("Usage: python3 study/codecs.py [--full]")
    out = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
    out.writerow(["order", "codec", "load_seconds", "parts", "column_bytes", "disk_bytes"])
    for codec in ["LZ4", "ZSTD(3)"]:
        for layout in ["time", "trace"]:
            out.writerow(trial(layout, codec, full="--full" in sys.argv))
            sys.stdout.flush()
