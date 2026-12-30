"""Read the rows from inputs.sql and cut each input between messages without changing a byte."""
import json
import re

SPACE = r"[ \t\r\n]*"
OPEN = re.compile(SPACE + r"\[" + SPACE)
EMPTY = re.compile(SPACE + r"\[" + SPACE + r"\]" + SPACE)
NEXT = re.compile(SPACE + r"([,\]])" + SPACE)
decode = json.JSONDecoder(strict=False).raw_decode


def read_exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise ValueError("Input stopped in the middle of a row")
    return data


def read_size(stream, first=None):
    # RowBinary writes string and array lengths seven bits at a time.
    size = shift = 0
    byte = first or read_exact(stream, 1)
    while byte[0] & 128:
        size |= (byte[0] & 127) << shift
        shift += 7
        byte = read_exact(stream, 1)
    return size | byte[0] << shift


def read_string(stream, first=None):
    return read_exact(stream, read_size(stream, first))


def rows(stream, expected):
    """Yield (run, operation, role, input). A step without an input yields None."""
    count = inputs = size = 0
    current, finished = None, set()
    while first := stream.read(1):
        run, operation, role = read_string(stream, first), read_string(stream), read_string(stream)
        body = None if read_exact(stream, 1) == b"\1" else read_string(stream)
        if run != current:
            if run in finished:
                raise ValueError("Rows from one run must be next to each other")
            finished.add(run)
            current = run
        count += 1
        if body is not None:
            inputs += 1
            size += len(body)
        yield run, operation.decode(), role.decode(), body
    # A failed query can end cleanly between rows. The totals catch it.
    if (count, inputs, size) != tuple(expected):
        raise ValueError(f"Expected {tuple(expected)} rows, inputs and bytes; got {(count, inputs, size)}")


def split(body):
    """Return (pieces, is_list). Joining the pieces always gives the original bytes.

    '[A, B]' becomes '[A', ', B', ']'. Anything except a JSON list stays whole.
    """
    try:
        text = body.decode()
        match = OPEN.match(text)
        if not match:
            return [body], False
        if EMPTY.fullmatch(text):
            return [body], True
        pieces, start, end = [], 0, match.end()
        while True:
            _, end = decode(text, end)
            pieces.append(text[start:end].encode())
            start = end
            match = NEXT.match(text, end)
            if not match:
                return [body], False
            end = match.end()
            if match[1] == "]":
                pieces.append(text[start:].encode())
                return (pieces, True) if end == len(text) else ([body], False)
    except (ValueError, RecursionError):
        return [body], False
