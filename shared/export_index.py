"""Bounded in-memory indexes, spilling larger exports to private temporary SQLite."""
from collections.abc import MutableMapping
import json
from pathlib import Path
import sqlite3
from threading import RLock
from typing import NamedTuple


class Index(MutableMapping):
    """Values are snapshots; assign again after mutating a record."""
    limit = 4096

    def __init__(self):
        self.small = {}
        self.db = None
        self.lock = RLock()
        self.size = 0

    @staticmethod
    def _encode(value):
        if type(value) is bool:
            return "b1" if value else "b0"
        if type(value) is int:
            return "i" + str(value)
        if isinstance(value, Path):
            return "p" + str(value)
        return ("t" if isinstance(value, tuple) else "j") + json.dumps(value, separators=(",", ":"))

    @staticmethod
    def _decode(raw):
        if raw[0] == "b":
            return raw == "b1"
        if raw[0] == "i":
            return int(raw[1:])
        if raw[0] == "p":
            return Path(raw[1:])
        value = json.loads(raw[1:])
        return tuple(value) if raw[0] == "t" else value

    def _spill(self):
        # SQLite removes a temporary database on close. Nothing here is resume state.
        self.db = sqlite3.connect("", check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=OFF")
        self.db.execute("PRAGMA cache_size=-512")
        self.db.execute("CREATE TABLE entries (key TEXT UNIQUE, value TEXT)")
        self.db.executemany("INSERT INTO entries VALUES (?,?)",
                            ((key, self._encode(value)) for key, value in self.small.items()))
        self.size = len(self.small)
        self.small.clear()

    @classmethod
    def from_json(cls, entries):
        """Bulk-load a large map of already validated JSON values without re-encoding them."""
        result = cls()
        result._spill()
        try:
            result.size = result.db.executemany("INSERT INTO entries VALUES (?,?)",
                                                ((key, "j" + raw) for key, raw in entries)).rowcount
        except sqlite3.IntegrityError as exc:
            raise ValueError("Duplicate key in report.json") from exc
        return result

    def __len__(self):
        return len(self.small) if self.db is None else self.size

    def insert(self, key, value):
        """Store only new keys without a separate lookup in the common case."""
        with self.lock:
            if self.db is None:
                before = len(self.small)
                self.small.setdefault(key, value)
                added = len(self.small) != before
                if len(self.small) > self.limit:
                    self._spill()
                return added
            data = "jnull" if value is None else self._encode(value)
            added = self.db.execute("INSERT OR IGNORE INTO entries VALUES (?,?)", (key, data)).rowcount
            self.size += added
            return bool(added)

    def __setitem__(self, key, value):
        with self.lock:
            if self.db is None:
                self.small[key] = value
                if len(self.small) > self.limit:
                    self._spill()
                return
            data = self._encode(value)
            if self.db.execute("INSERT OR IGNORE INTO entries VALUES (?,?)", (key, data)).rowcount:
                self.size += 1
            else:
                self.db.execute("UPDATE entries SET value=? WHERE key=?", (data, key))

    def __contains__(self, key):
        with self.lock:
            if self.db is None:
                return key in self.small
            return self.db.execute("SELECT 1 FROM entries WHERE key=?", (key,)).fetchone() is not None

    def __getitem__(self, key):
        with self.lock:
            if self.db is None:
                return self.small[key]
            row = self.db.execute("SELECT value FROM entries WHERE key=?", (key,)).fetchone()
            if row:
                return self._decode(row[0])
            raise KeyError(key)

    def __delitem__(self, key):
        with self.lock:
            if self.db is None:
                del self.small[key]
            elif self.db.execute("DELETE FROM entries WHERE key=?", (key,)).rowcount:
                self.size -= 1
            else:
                raise KeyError(key)

    def items(self, *, ordered=False):
        # Iterate only after the workers have joined.
        if self.db is None:
            yield from sorted(self.small.items()) if ordered else self.small.items()
        else:
            order = "key" if ordered else "rowid"
            for key, raw in self.db.execute("SELECT key,value FROM entries ORDER BY " + order):
                yield key, self._decode(raw)

    def __iter__(self):
        if self.db is None:
            yield from self.small
        else:
            for key, in self.db.execute("SELECT key FROM entries ORDER BY rowid"):
                yield key

    def values(self):
        for _, value in self.items():
            yield value

    def __del__(self):
        if self.db is not None:
            self.db.close()


class IdSet(Index):
    def add(self, key):
        """Insert once and report whether this was a new ID, even after spilling."""
        return self.insert(key, None)

    def add_many(self, keys):
        with self.lock:
            if self.db is None:
                self.small.update(dict.fromkeys(keys))
                if len(self.small) > self.limit:
                    self._spill()
            else:
                self.size += self.db.executemany("INSERT OR IGNORE INTO entries VALUES (?, 'jnull')",
                                                ((key,) for key in keys)).rowcount

    def discard(self, key):
        with self.lock:
            if self.db is None:
                return self.small.pop(key, False) is None
            removed = self.db.execute("DELETE FROM entries WHERE key=?", (key,)).rowcount
            self.size -= removed
            return bool(removed)

    def remove(self, key):
        del self[key]

    def issuperset(self, keys):
        return all(key in self for key in keys)


class Records:
    """Ordered JSON rows, appended after their last update."""
    def __init__(self):
        self.rows = Index()

    def append(self, value):
        self.rows[str(len(self.rows))] = value

    def __iter__(self):
        return self.rows.values()


class EncodedRow(NamedTuple):
    """Unmodified staged JSON, paired with its fields for catalog collection."""
    data: dict
    line: str


class GroupedRows:
    """Collect rows from parallel readers, then stream one JSONL per parent."""
    def __init__(self):
        self.db = sqlite3.connect("", check_same_thread=False)
        self.lock = RLock()
        self.db.execute("PRAGMA journal_mode=OFF")
        self.db.execute("PRAGMA cache_size=-2048")
        self.db.execute("CREATE TABLE records (bucket TEXT, id TEXT, data TEXT, UNIQUE(bucket,id))")
        self.db.execute("CREATE INDEX bucket_order ON records(bucket)")

    def add(self, bucket, row, key=None, *, merge=None, position=None):
        # A dedicated store may supply unique positions to preserve discovery
        # order even when workers finish out of order. NULL uses insertion order.
        with self.lock:
            if key is not None and merge:
                old = self.db.execute("SELECT data FROM records WHERE bucket=? AND id=?", (bucket, key)).fetchone()
                if old:
                    row = merge(json.loads(old[0]), row)
            data = json.dumps(row, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            self.db.execute("INSERT INTO records(rowid,bucket,id,data) VALUES (?,?,?,?) "
                            "ON CONFLICT(bucket,id) DO UPDATE SET data=excluded.data", (position, bucket, key, data))

    def count(self, bucket):
        return self.db.execute("SELECT COUNT(*) FROM records WHERE bucket=?", (bucket,)).fetchone()[0]

    def _lines(self, bucket):
        # Called only by the coordinator after workers have joined.
        for data, in self.db.execute("SELECT data FROM records WHERE bucket=? ORDER BY rowid", (bucket,)):
            yield data

    def rows(self, bucket):
        return map(json.loads, self._lines(bucket))

    def encoded(self, bucket):
        for line in self._lines(bucket):
            yield EncodedRow(json.loads(line), line)

    def buckets(self):
        for name, in self.db.execute("SELECT DISTINCT bucket FROM records ORDER BY bucket"):
            yield name

    def close(self):
        self.db.close()
