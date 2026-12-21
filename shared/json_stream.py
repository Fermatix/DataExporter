"""Incremental JSON I/O for large responses, reports and design documents."""
from collections.abc import Mapping
import json


encode_record = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode
_encode_line = json.JSONEncoder(ensure_ascii=False, separators=(",", ":")).encode


def json_line(record):
    """Keep Jira, Mattermost and catalog rows in their original wire format."""
    return _encode_line(record) + "\n"


class UnexpectedEnd(ValueError):
    """EOF while reading the next element or delimiter."""


class JsonStream:
    """Decode entries as needed; a single value can span multiple blocks."""
    def __init__(self, stream, block=64 * 1024):
        self.block = block
        self.stream = stream
        self.decoder = json.JSONDecoder()
        self.data = ""
        self.pos = 0

    def fill(self):
        chunk = self.stream.read(max(self.block, len(self.data) - self.pos))
        self.data = self.data[self.pos:] + chunk
        self.pos = 0
        return bool(chunk)

    def peek(self):
        while True:
            while self.pos < len(self.data):
                char = self.data[self.pos]
                if char not in " \t\r\n":
                    return char
                self.pos += 1
            if not self.fill():
                return ""

    def take(self):
        char = self.peek()
        if not char:
            raise UnexpectedEnd("Unexpected end of JSON")
        self.pos += 1
        return char

    def value(self, *, raw=False, object_only=False):
        first = self.peek()
        if not first:
            raise UnexpectedEnd("Missing JSON value")
        if object_only and first != "{":
            raise ValueError("Expected object")
        while True:
            try:
                value, end = self.decoder.raw_decode(self.data, self.pos)
            except json.JSONDecodeError as exc:
                # Strings, escapes and keywords can straddle block boundaries.
                if not object_only and exc.pos < len(self.data) - 8 and not exc.msg.startswith("Unterminated string"):
                    raise
                if not self.fill():
                    raise
                continue
            # A number can end at a block boundary or just before a split exponent.
            if type(value) in (int, float) and (end == len(self.data) or self.data[end] in ".eE"):
                if self.fill():
                    continue
                raise ValueError("Invalid number at end of JSON")
            if raw:
                value = self.data[self.pos:end]
            self.pos = end
            return value

    def entries(self, opening):
        """Yield each key (None for arrays); the caller consumes its value."""
        closing = "}" if opening == "{" else "]"
        if self.take() != opening:
            raise ValueError(f"Expected {opening!r}")
        if self.peek() == closing:
            self.pos += 1
            return
        while True:
            key = None
            if opening == "{":
                key = self.value()
                if not isinstance(key, str) or self.take() != ":":
                    raise ValueError("Expected JSON object key and colon")
            yield key
            delimiter = self.take()
            if delimiter == closing:
                return
            if delimiter != ",":
                raise ValueError("Expected JSON separator")

    def skip(self):
        """Validate unused report sections without materializing a list of records."""
        opening = self.peek()
        if opening not in ("{", "["):
            self.value()
            return
        read = self.skip if opening == "{" else self.value
        for _ in self.entries(opening):
            read()


def write_container(stream, value, emit):
    """Write a mapping or iterable without collecting its children in memory."""
    mapping = isinstance(value, Mapping)
    stream.write("{" if mapping else "[")
    items = value.items() if mapping else enumerate(value)
    first = True
    for key, child in items:
        if not first:
            stream.write(",")
        if mapping:
            stream.write(_encode_line(str(key)) + ":")
        emit(child)
        first = False
    stream.write("}" if mapping else "]")
