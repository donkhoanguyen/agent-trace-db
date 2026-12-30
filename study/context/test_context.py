"""Check the counts on made-up inputs."""
import io
import json
from pathlib import Path
import random
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from inputs import rows, split
from measure import measure


def totals(source):
    bodies = [body for *_, body in source if body is not None]
    return len(source), len(bodies), sum(map(len, bodies))


def pack(source):
    def string(data):
        size, prefix = len(data), bytearray()
        while size > 127:
            prefix.append(size & 127 | 128)
            size >>= 7
        return bytes([*prefix, size]) + data
    return b"".join(string(run) + string(op.encode()) + string(role.encode())
                    + (b"\1" if body is None else b"\0" + string(body)) for run, op, role, body in source)


def random_source(seed):
    rng = random.Random(seed)
    messages = [json.dumps({"role": "user", "content": text}, ensure_ascii=False)
                for text in ["a", "é🙂", 'quote " ] , [', "line\nbreak", "x" * 300]]
    source = []
    for run in range(6):
        talk = []
        for _ in range(8):
            talk = talk[:rng.randrange(len(talk) + 1)] if rng.random() < .2 else talk + [rng.choice(messages)]
            body = rng.choice([None, b"", b"plain text", b"\xff"]) if rng.random() < .2 else \
                f"[{', '.join(talk)}]".encode()
            source.append((str(run).encode(), "chat", "agent", body))
    return source


def oracle(source, units):
    """Compare actual byte strings, not hashes."""
    result = dict.fromkeys(["same_run", "other_run", "new"], 0)
    everywhere, by_run = set(), {}
    for run, _, _, body in source:
        if body is None:
            continue
        here = by_run.setdefault(run, set())
        for key, size in units(body):
            where = "same_run" if key in here else "other_run" if key in everywhere else "new"
            here.add(key)
            everywhere.add(key)
            result[where] += size
    return result


class Split(unittest.TestCase):
    def test_exact_pieces(self):
        self.assertEqual(split(b' [ {"a":[1, 2]} ,"]" ]\n'), ([b' [ {"a":[1, 2]}', b' ,"]"', b" ]\n"], True))

    def test_never_changes_bytes(self):
        for body in [b"", b"[]", b" [ ] ", b"[1,]", b"[1", b"[1]x", b"{}", b"\xff", b'["\\ud800"]',
                     '["é🙂\u2028"]'.encode(), b'["a\nb", 1e400, NaN]', b"[" * 100_000, b"[" + b"1" * 5000 + b"]"]:
            with self.subTest(body=body[:20]):
                self.assertEqual(b"".join(split(body)[0]), body)


class Rows(unittest.TestCase):
    def test_round_trip_and_cut_streams(self):
        source = random_source(1)
        data = pack(source)
        self.assertEqual(list(rows(io.BytesIO(data), totals(source))), source)
        for cut in [data[:-1], pack(source[:-1]), b""]:
            with self.assertRaises(ValueError):
                list(rows(io.BytesIO(cut), totals(source)))

    def test_rejects_split_run(self):
        source = [(b"a", "", "", b"[]"), (b"b", "", "", b"[]"), (b"a", "", "", b"[]")]
        with self.assertRaisesRegex(ValueError, "next to each other"):
            list(rows(io.BytesIO(pack(source)), totals(source)))


class Measure(unittest.TestCase):
    def test_known_answer(self):
        source = [(b"a", "chat", "agent", b"[1]"), (b"a", "chat", "agent", b"[1,2]"),
                  (b"a", "chat", "agent", b"[1,2]"), (b"b", "chat", "agent", b"[1,3,2]"),
                  (b"b", "tool", "", None)]
        result = measure(source)
        got = {name: tuple(level[f"{w}_bytes"] for w in ["same_run", "other_run", "new"])
               for name, level in result["levels"].items()}
        # Run b shares only '[1' at the start. The message list also finds ',2' and ']'.
        self.assertEqual(got, {"whole_input": (5, 0, 15), "shared_start": (7, 2, 11),
                               "message_anywhere": (8, 5, 7)})
        self.assertEqual(result["facts"], {"steps": 5, "inputs": 4, "inputs_kept_whole": 0, "messages": 8,
                                           "runs_with_exact_repeat": 1, "runs_with_input_text": 2})

    def test_random_against_byte_oracle(self):
        def starts(body):
            end = 0
            for part in split(body)[0]:
                end += len(part)
                yield body[:end] if end < len(body) else (body, "end"), len(part)

        units = {"whole_input": lambda body: [(body, len(body))], "shared_start": starts,
                 "message_anywhere": lambda body: [(part, len(part)) for part in split(body)[0]]}
        for seed in range(30):
            source = random_source(seed)
            levels = measure(source)["levels"]
            repeats = []
            for name, unit in units.items():
                expected = oracle(source, unit)
                self.assertEqual({w: levels[name][f"{w}_bytes"] for w in expected}, expected)
                self.assertEqual(levels[name]["total_bytes"], totals(source)[2])
                repeats.append(expected["same_run"])
            self.assertEqual(repeats, sorted(repeats))
            # Reordering whole runs or steps inside runs must not change the totals.
            shuffled = source[:]
            random.Random(seed).shuffle(shuffled)
            shuffled.sort(key=lambda row: -int(row[0]))
            self.assertEqual(measure(shuffled)["levels"], levels)


if __name__ == "__main__":
    unittest.main()
