"""Store a bounded sample three ways, compare sizes, then rebuild and check every input.

Reads inputs.sql output on stdin. Uses a temporary clickhouse local folder, never the server.
"""
import argparse
import csv
from contextlib import nullcontext
from hashlib import blake2b, sha256
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile

from inputs import read_exact, read_size, read_string, rows, split

ROOT = Path(__file__).resolve().parents[2]
LIMIT = 2_000_000_000
# Match study/codecs.py so the raw sizes can be compared with codecs.tsv.
TABLE = "ENGINE=MergeTree ORDER BY {} SETTINGS index_granularity=256, index_granularity_bytes=0"
INSERT = """SETTINGS max_threads=1, max_insert_threads=1, max_block_size=256,
            min_insert_block_size_rows=4096, min_insert_block_size_bytes=0,
            max_compress_block_size=1048576"""


def number(n):
    out = bytearray()
    while n > 127:
        out.append(n & 127 | 128)
        n >>= 7
    return bytes([*out, n])


class Store:
    """Write each distinct piece once, plus the list of pieces that make each input."""

    def __init__(self, folder, name):
        self.name, self.ids, self.count = name, {}, 0
        self.pieces = open(folder / f"{name}_pieces.bin", "wb")
        self.lists = open(folder / f"{name}_lists.bin", "wb")

    def add(self, row, pieces):
        ids = []
        for piece in pieces or []:
            key = blake2b(piece, digest_size=16).digest()
            if key not in self.ids:
                self.ids[key] = self.count
                self.pieces.write(struct.pack("<I", self.count) + number(len(piece)) + piece)
                self.count += 1
            ids.append(self.ids[key])
        self.lists.write(struct.pack("<IB", row, pieces is not None) + number(len(ids))
                         + struct.pack(f"<{len(ids)}I", *ids))

    def close(self):
        self.pieces.close()
        self.lists.close()


def write_files(source, folder, include_raw=True):
    """Return a SHA-256 hash for each original input, with None for a missing input."""
    hashes, current = [], None
    per_run, shared = stores = Store(folder, "per_run"), Store(folder, "shared")
    with (open(folder / "raw.bin", "wb") if include_raw else nullcontext()) as raw:
        for row, (run, _, _, body) in enumerate(source):
            if run != current:
                per_run.ids, current = {}, run
            if include_raw:
                raw.write(b"\1" if body is None else b"\0" + number(len(body)) + body)
            hashes.append(None if body is None else sha256(body).digest())
            pieces = None if body is None else split(body)[0]
            for store in stores:
                store.add(row, pieces)
    for store in stores:
        store.close()
    return hashes


def local(clickhouse, folder, sql):
    return [clickhouse, "local", "--path", folder / "db", "--max_threads=1", "-q", sql]


def load(clickhouse, folder):
    def source(name, columns):
        return f"FROM file('{folder / name}.bin', RowBinary, '{columns}') {INSERT}"

    sql = ["CREATE DATABASE context ENGINE=Atomic"]
    if (folder / "raw.bin").exists():
        sql += [
           f"""CREATE TABLE context.raw (lz4 Nullable(String) CODEC(LZ4),
               zstd Nullable(String) CODEC(ZSTD(3))) {TABLE.format('tuple()')}""",
           "SYSTEM STOP MERGES context.raw",
           f"INSERT INTO context.raw SELECT body, body {source('raw', 'body Nullable(String)')}"]
    for name in ["per_run", "shared"]:
        # Pieces are short. Let compression blocks grow to the same 1 MiB limit as raw inputs.
        table = TABLE.format("id") + ", min_compress_block_size=1048576"
        sql += [f"""CREATE TABLE context.{name}_pieces (id UInt32 CODEC(Delta, ZSTD(3)),
                    lz4 String CODEC(LZ4), zstd String CODEC(ZSTD(3))) {table}""",
                f"""CREATE TABLE context.{name}_lists (id UInt32 CODEC(Delta, ZSTD(3)), present UInt8,
                    lz4 Array(UInt32) CODEC(Delta, LZ4), zstd Array(UInt32) CODEC(Delta, ZSTD(3))) {table}""",
                f"SYSTEM STOP MERGES context.{name}_pieces", f"SYSTEM STOP MERGES context.{name}_lists",
                f"INSERT INTO context.{name}_pieces SELECT id, body, body "
                + source(f"{name}_pieces", "id UInt32, body String"),
                f"INSERT INTO context.{name}_lists SELECT id, present, ids, ids "
                + source(f"{name}_lists", "id UInt32, present UInt8, ids Array(UInt32)")]
    sql.append("""SELECT table, column, sum(column_data_uncompressed_bytes), sum(column_data_compressed_bytes)
                  FROM system.parts_columns WHERE active AND database='context'
                  GROUP BY table, column FORMAT TSV""")
    out = subprocess.check_output(local(clickhouse, folder, ";\n".join(sql)), text=True)
    return {tuple(line[:2]): (int(line[2]), int(line[3]))
            for line in csv.reader(out.splitlines(), delimiter="\t")}


def sizes(columns):
    """Yield layout, codec, text before compression, compressed text, compressed list data and total."""
    for codec in ["lz4", "zstd"]:
        if ("raw", codec) in columns:
            before, text = columns["raw", codec]
            yield "raw", codec, before, text, 0, text
        for name in ["per_run", "shared"]:
            before, text = columns[f"{name}_pieces", codec]
            extra = sum(columns[key][1] for key in [
                (f"{name}_pieces", "id"), (f"{name}_lists", "id"),
                (f"{name}_lists", "present"), (f"{name}_lists", codec)])
            yield name, codec, before, text, extra, text + extra


def stream(clickhouse, folder, sql, read_row):
    with subprocess.Popen(local(clickhouse, folder, sql), stdout=subprocess.PIPE) as process:
        while first := process.stdout.read(1):
            yield read_row(process.stdout, first)
    if process.returncode:
        raise RuntimeError("clickhouse local failed")


def rebuild(clickhouse, folder, name, codec, hashes):
    """Read both tables back and compare every rebuilt input with its original hash."""
    def piece(data, first):
        return struct.unpack("<I", first + read_exact(data, 3))[0], read_string(data)

    def piece_list(data, first):
        row, present = struct.unpack("<IB", first + read_exact(data, 4))
        count = read_size(data)
        return row, present, struct.unpack(f"<{count}I", read_exact(data, count * 4))

    pieces = dict(stream(clickhouse, folder,
                         f"SELECT id, {codec} FROM context.{name}_pieces FORMAT RowBinary", piece))
    lists = stream(clickhouse, folder, f"""SELECT id, present, {codec}
        FROM context.{name}_lists ORDER BY id FORMAT RowBinary""", piece_list)
    checked = 0
    for expected_row, (row, present, ids) in enumerate(lists):
        actual = sha256(b"".join(pieces[i] for i in ids)).digest() if present else None
        if row != expected_row or row >= len(hashes) or actual != hashes[row]:
            raise ValueError(f"{name} {codec}: rebuilt input {row} does not match")
        checked += 1
    if checked != len(hashes):
        raise ValueError(f"{name} {codec}: rebuilt {checked} of {len(hashes)} rows")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect", nargs=3, type=int, required=True, metavar=("ROWS", "INPUTS", "BYTES"))
    parser.add_argument("--clickhouse", type=Path, default=ROOT / ".local/bin/clickhouse")
    parser.add_argument("--work", type=Path, help="folder for temporary files")
    parser.add_argument("--full", action="store_true",
                        help="Use all Exgentic inputs and omit the raw copy already tested in Stage 1")
    args = parser.parse_args()
    clickhouse = args.clickhouse.resolve(strict=True)
    if args.full and args.expect != [626278, 335077, 20898018014]:
        raise SystemExit("--full requires the full Exgentic input totals")
    if not args.full and args.expect[2] > LIMIT:
        raise SystemExit(f"This prototype stops at {LIMIT} input bytes. Choose a smaller sample.")
    with tempfile.TemporaryDirectory(prefix="context-", dir=args.work) as folder:
        folder = Path(folder).resolve()
        minimum = args.expect[2] if args.full else 4 * args.expect[2]
        if shutil.disk_usage(folder).free < minimum:
            raise SystemExit("Not enough free space for the temporary files.")
        hashes = write_files(rows(sys.stdin.buffer, args.expect), folder, include_raw=not args.full)
        results = list(sizes(load(clickhouse, folder)))
        for name in ["per_run", "shared"]:
            for codec in ["lz4", "zstd"]:
                rebuild(clickhouse, folder, name, codec, hashes)
    out = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
    out.writerow(["layout", "codec", "column_bytes_before_compression", "text_bytes", "list_bytes", "total_bytes"])
    out.writerows(results)
    print(f"Rebuilt {args.expect[1]} inputs from each layout and codec. Every hash matched.", file=sys.stderr)


if __name__ == "__main__":
    main()
