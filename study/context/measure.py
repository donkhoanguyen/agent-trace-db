"""Count repeated inputs, shared starts and repeated messages. Read inputs.sql output on stdin."""
import argparse
from collections import Counter
from hashlib import blake2b
import json
import statistics
import sys

from inputs import rows, split


def digest(data):
    return blake2b(data, digest_size=16).digest()


class Level:
    """Sort each unit into new, seen in this run, or seen only in another run.

    Totals don't depend on the order of runs or of steps inside a run.
    """

    def __init__(self):
        self.all, self.run = set(), set()
        self.units, self.bytes = Counter(), Counter()

    def add(self, key, size):
        where = "same_run" if key in self.run else "other_run" if key in self.all else "new"
        self.run.add(key)
        self.all.add(key)
        self.units[where] += 1
        self.bytes[where] += size
        return where

    def report(self):
        fields = ["same_run", "other_run", "new"]
        return {"total_units": self.units.total(), "total_bytes": self.bytes.total(),
                **{f"{f}_units": self.units[f] for f in fields},
                **{f"{f}_bytes": self.bytes[f] for f in fields}}


def measure(source):
    whole, start, piece = levels = Level(), Level(), Level()
    kinds, kind_bytes, facts = Counter(), Counter(), Counter()
    shares, current, run_bytes, run_shared, run_repeats = [], None, 0, 0, 0

    def finish():
        if run_bytes:
            shares.append(run_shared / run_bytes)
            facts["runs_with_exact_repeat"] += run_repeats > 0

    for run, operation, role, body in source:
        if run != current:
            finish()
            current, run_bytes, run_shared, run_repeats = run, 0, 0, 0
            for level in levels:
                level.run = set()
        facts["steps"] += 1
        if body is None:
            continue
        kinds[operation, role] += 1
        kind_bytes[operation, role] += len(body)
        pieces, is_list = split(body)
        facts["inputs"] += 1
        facts["inputs_kept_whole"] += not is_list
        facts["messages"] += len(pieces) - 1
        key = b""
        for part in pieces:
            # This key covers every piece so far. The same key means the same start.
            part_key = digest(part)
            key = digest(key + part_key)
            if start.add(key, len(part)) == "same_run":
                run_shared += len(part)
            piece.add(part_key, len(part))
        run_repeats += whole.add(key, len(body)) == "same_run"
        run_bytes += len(body)
    finish()
    quartiles = statistics.quantiles(shares, n=4, method="inclusive") if len(shares) > 1 else None
    return {
        "facts": {**facts, "runs_with_input_text": len(shares)},
        "levels": dict(zip(["whole_input", "shared_start", "message_anywhere"],
                           [level.report() for level in levels])),
        "same_run_shared_start_share_quartiles": quartiles,
        "inputs_by_kind": [{"operation": op, "role": role, "inputs": n, "bytes": kind_bytes[op, role]}
                           for (op, role), n in sorted(kinds.items())],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expect", nargs=3, type=int, required=True, metavar=("ROWS", "INPUTS", "BYTES"))
    args = parser.parse_args()
    json.dump(measure(rows(sys.stdin.buffer, args.expect)), sys.stdout, indent=2)
    print()
