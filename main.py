# pylint: disable=missing-function-docstring,too-few-public-methods
# pylint: disable=too-many-public-methods
import inspect
import math
import os
import shlex
import sys
import time
from urllib.parse import quote, unquote

DB_FILE = "data.db"
STR, LIST, HASH = "string", "list", "hash"


class Entry:
    """A stored value: its key, kind (STR/LIST/HASH), payload and optional expiry."""

    __slots__ = ("key", "kind", "val", "exp")

    def __init__(self, key, kind, val, exp=None):
        self.key, self.kind, self.val, self.exp = key, kind, val, exp


class Table:
    """Chained hash table (FNV-1a hash) that doubles when load factor exceeds 0.75."""

    def __init__(self):
        self.clear()

    def clear(self):
        self.buckets = [[] for _ in range(16)]
        self.count = 0

    @staticmethod
    def _hash(key):
        h = 2166136261
        for b in key.encode("utf-8"):
            h = ((h ^ b) * 16777619) & 0xFFFFFFFF
        return h

    def get(self, key):
        for e in self.buckets[self._hash(key) % len(self.buckets)]:
            if e.key == key:
                return e
        return None

    def put(self, entry):
        """Insert or replace (last write wins)."""
        bucket = self.buckets[self._hash(entry.key) % len(self.buckets)]
        for i, e in enumerate(bucket):
            if e.key == entry.key:
                bucket[i] = entry
                return
        bucket.append(entry)
        self.count += 1
        if self.count > len(self.buckets) * 3 // 4:
            self._grow()

    def remove(self, key):
        bucket = self.buckets[self._hash(key) % len(self.buckets)]
        for i, e in enumerate(bucket):
            if e.key == key:
                del bucket[i]
                self.count -= 1
                return True
        return False

    def entries(self):
        out = []
        for bucket in self.buckets:
            out.extend(bucket)
        return out

    def _grow(self):
        old = self.entries()
        self.buckets = [[] for _ in range(len(self.buckets) * 2)]
        for e in old:
            self.buckets[self._hash(e.key) % len(self.buckets)].append(e)


def encode(tokens):
    """Turn a list of tokens into one log line (each token '='-prefixed, percent-encoded)."""
    return " ".join("=" + quote(str(t), safe="") for t in tokens)


def decode(line):
    """Inverse of encode(). Returns None if the line is malformed."""
    toks = []
    for part in line.split(" "):
        if not part.startswith("="):
            return None
        toks.append(unquote(part[1:]))
    return toks


class WrongType(Exception):
    """Raised when a command is used on a key holding a different kind of value."""


class CmdError(Exception):
    """Raised for user-facing command errors; the message is sent back as 'ERR ...'."""


class Store:
    """The database: in-memory index backed by a durable append-only log.

    Use as a context manager so the log file is always closed::

        with Store("data.db") as store:
            store.execute("SET a 1")
    """

    def __init__(self, path=DB_FILE):
        self.path = path
        self.t = Table()
        self.in_tx = False
        self.tx_buf = []
        self._replay()
        self.f = open(self.path, "ab")  # pylint: disable=consider-using-with

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # ---- recovery --------------------------------------------------------
    def _replay(self):
        """Rebuild in-memory state from the log and truncate any torn tail.

        Records inside TXBEGIN/TXCOMMIT are applied only once the COMMIT is seen,
        so an interrupted transaction leaves no trace.
        """
        self.t.clear()
        if not os.path.exists(self.path):
            return
        with open(self.path, "rb") as f:
            data = f.read()
        good = 0          # byte offset of the end of the last fully valid unit
        offset = 0
        pending = None    # records of an open transaction
        for raw in data.split(b"\n")[:-1]:   # last piece has no trailing \n
            offset += len(raw) + 1
            try:
                toks = decode(raw.decode("utf-8"))
            except UnicodeDecodeError:
                toks = None
            if toks is None:
                break                         # corrupt line: stop here
            if toks == ["TXBEGIN"]:
                pending = []
            elif toks == ["TXCOMMIT"]:
                if pending is None:
                    break
                for rec in pending:
                    self._apply(rec)
                pending = None
                good = offset
            elif pending is not None:
                pending.append(toks)
            else:
                self._apply(toks)
                good = offset
        if good != len(data):                 # drop torn / uncommitted tail
            with open(self.path, "r+b") as f:
                f.truncate(good)

    def _write(self, lines):
        """Append lines to the log and force them to disk."""
        self.f.write(("\n".join(lines) + "\n").encode("utf-8"))
        self.f.flush()
        os.fsync(self.f.fileno())

    # ---- applying records (no validation, deterministic) -----------------
    def _apply(self, r):
        try:
            self._apply_checked(r)
        except (IndexError, ValueError, AttributeError, TypeError):
            pass  # malformed record: ignore it instead of crashing replay

    def _apply_checked(self, r):
        """Apply one log record to the in-memory state via its _op_* handler."""
        handler = getattr(self, "_op_" + r[0].lower(), None)
        if handler:
            handler(*r[1:])

    def _op_set(self, k, v):
        self.t.put(Entry(k, STR, v))

    def _op_del(self, k):
        self.t.remove(k)

    def _op_expireat(self, k, ts):
        e = self.t.get(k)
        if e:
            e.exp = float(ts)

    def _op_hset(self, h, f, v):
        e = self.t.get(h)
        if e is None:
            e = Entry(h, HASH, Table())
            self.t.put(e)
        e.val.put(Entry(f, STR, v))

    def _list_entry(self, k):
        e = self.t.get(k)
        if e is None:
            e = Entry(k, LIST, [])
            self.t.put(e)
        return e

    def _op_lpush(self, k, v):
        self._list_entry(k).val.insert(0, v)

    def _op_rpush(self, k, v):
        self._list_entry(k).val.append(v)

    def _pop_item(self, k, idx):
        e = self.t.get(k)
        if e and e.kind == LIST and e.val:
            e.val.pop(idx)
            if not e.val:
                self.t.remove(k)              # empty lists vanish, as in Redis

    def _op_lpop(self, k):
        self._pop_item(k, 0)

    def _op_rpop(self, k):
        self._pop_item(k, -1)

    def _op_incrby(self, k, d):
        e = self.t.get(k)
        if e is None:
            e = Entry(k, STR, "0")
            self.t.put(e)
        e.val = str(int(e.val) + int(d))

    def _op_flushdb(self):
        self.t.clear()

    def mutate(self, *records):
        """Apply records now and make them durable (or buffer inside a tx).

        Several records written outside a transaction are framed as one atomic unit.
        """
        lines = [encode(r) for r in records]
        for r in records:
            self._apply(r)
        if self.in_tx:
            self.tx_buf.extend(lines)
        elif len(lines) == 1:
            self._write(lines)
        else:
            self._write([encode(["TXBEGIN"])] + lines + [encode(["TXCOMMIT"])])

    # ---- reads with lazy expiry -------------------------------------------
    def live(self, key):
        """Return the entry for key, deleting it first if its TTL has passed."""
        e = self.t.get(key)
        if e is not None and e.exp is not None and e.exp <= time.time():
            self.mutate(["DEL", key])         # logged so replay stays in sync
            return None
        return e

    def typed(self, key, kind):
        """Like live(), but raise WrongType if the entry is not of the given kind."""
        e = self.live(key)
        if e is not None and e.kind != kind:
            raise WrongType()
        return e

    @staticmethod
    def _int(s):
        """Parse s as an int or raise the standard Redis-style CmdError."""
        try:
            return int(s)
        except ValueError as exc:
            raise CmdError("value is not an integer or out of range") from exc

    # ---- commands ------------------------------------------------------------
    def cmd_set(self, k, v):
        self.live(k)
        self.mutate(["SET", k, v])
        return "OK"

    def cmd_get(self, k):
        e = self.typed(k, STR)
        return e.val if e else ""

    def cmd_del(self, *keys):
        n = 0
        for k in keys:
            if self.live(k):
                self.mutate(["DEL", k])
                n += 1
        return str(n)

    def cmd_exists(self, *keys):
        return str(sum(1 for k in keys if self.live(k)))

    def cmd_mset(self, *args):
        if len(args) % 2:
            raise CmdError("wrong number of arguments for 'MSET'")
        for i in range(0, len(args), 2):
            self.live(args[i])
        self.mutate(*[["SET", args[i], args[i + 1]] for i in range(0, len(args), 2)])
        return "OK"

    def cmd_mget(self, *keys):
        out = []
        for k in keys:
            e = self.live(k)
            out.append(e.val if e and e.kind == STR else "(nil)")
        return "\n".join(out)

    def cmd_expire(self, k, secs):
        s = self._int(secs)
        if not self.live(k):
            return "0"
        if s <= 0:
            self.mutate(["DEL", k])
        else:
            self.mutate(["EXPIREAT", k, repr(time.time() + s)])
        return "1"

    def cmd_ttl(self, k):
        e = self.live(k)
        if e is None:
            return "-2"
        if e.exp is None:
            return "-1"
        return str(max(0, math.ceil(e.exp - time.time())))

    def cmd_range(self, start, end):
        keys = sorted(e.key for e in self.t.entries()
                      if start <= e.key and (end == "" or e.key <= end)
                      and self.live(e.key))
        return "\n".join(keys + ["END"])

    def cmd_hset(self, h, f, v):
        e = self.typed(h, HASH)
        new = e is None or e.val.get(f) is None
        self.mutate(["HSET", h, f, v])
        return "1" if new else "0"

    def cmd_hget(self, h, f):
        e = self.typed(h, HASH)
        fe = e.val.get(f) if e else None
        return fe.val if fe else "(nil)"

    def cmd_hgetall(self, h):
        e = self.typed(h, HASH)
        if e is None or e.val.count == 0:
            return "(empty)"
        out = []
        for fe in sorted(e.val.entries(), key=lambda x: x.key):
            out.append(fe.key)
            out.append(fe.val)
        return "\n".join(out)

    def _push(self, op, k, v):
        self.typed(k, LIST)
        self.mutate([op, k, v])
        return str(len(self.t.get(k).val))

    def cmd_lpush(self, k, v):
        return self._push("LPUSH", k, v)

    def cmd_rpush(self, k, v):
        return self._push("RPUSH", k, v)

    def _pop(self, op, k):
        """Remove and return the head (LPOP) or tail (RPOP) item; '' if none."""
        e = self.typed(k, LIST)
        if e is None or not e.val:
            return ""
        item = e.val[0] if op == "LPOP" else e.val[-1]
        self.mutate([op, k])
        return item

    def cmd_lpop(self, k):
        return self._pop("LPOP", k)

    def cmd_rpop(self, k):
        return self._pop("RPOP", k)

    def cmd_lrange(self, k, start, stop):
        a, b = self._int(start), self._int(stop)
        e = self.typed(k, LIST)
        if e is None:
            return "(empty)"
        n = len(e.val)
        a = a + n if a < 0 else a
        b = b + n if b < 0 else b
        a, b = max(a, 0), min(b, n - 1)
        if a > b:
            return "(empty)"
        return "\n".join(e.val[a:b + 1])

    def _incr(self, k, d):
        e = self.typed(k, STR)
        if e is not None:
            self._int(e.val)
        self.mutate(["INCRBY", k, str(d)])
        return self.t.get(k).val

    def cmd_incr(self, k):
        return self._incr(k, 1)

    def cmd_decr(self, k):
        return self._incr(k, -1)

    def cmd_flushdb(self):
        self.mutate(["FLUSHDB"])
        return "OK"

    # ---- transactions ---------------------------------------------------------
    def cmd_begin(self):
        if self.in_tx:
            raise CmdError("transaction already in progress")
        self.in_tx, self.tx_buf = True, []
        return "OK"

    def cmd_commit(self):
        if not self.in_tx:
            raise CmdError("no transaction in progress")
        if self.tx_buf:
            self._write([encode(["TXBEGIN"])] + self.tx_buf + [encode(["TXCOMMIT"])])
        self.in_tx, self.tx_buf = False, []
        return "OK"

    def cmd_abort(self):
        if not self.in_tx:
            raise CmdError("no transaction in progress")
        self.in_tx, self.tx_buf = False, []
        self._replay()                        # committed state == the log
        return "OK"

    # ---- dispatch -------------------------------------------------------------
    def execute(self, line):
        """Run one command line and return its response string (None for blank input)."""
        try:
            parts = shlex.split(line)
        except ValueError:
            parts = line.split()
        if not parts:
            return None
        name, args = parts[0].upper(), parts[1:]
        fn = getattr(self, "cmd_" + name.lower(), None)
        if fn is None or name == "EXIT":
            return f"ERR unknown command '{parts[0]}'"
        try:
            inspect.signature(fn).bind(*args)
        except TypeError:
            return f"ERR wrong number of arguments for '{name}'"
        try:
            return fn(*args)
        except WrongType:
            return "ERR WRONGTYPE operation against a key holding the wrong kind of value"
        except CmdError as ex:
            return "ERR " + str(ex)

    def close(self):
        """Discard any uncommitted transaction and close the log file."""
        self.in_tx, self.tx_buf = False, []
        self.f.close()


def main():
    """Read commands from stdin, one per line, and print each response."""
    with Store(os.environ.get("KV_DB", DB_FILE)) as store:
        for line in sys.stdin:
            line = line.strip()
            if line.upper() == "EXIT":
                break
            out = store.execute(line)
            if out is not None:
                sys.stdout.write(out + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    main()

#AI prompts used
#1.Accept user input on STDIN and output on STDOUT in the form of simple commands:
#Basic: SET <key> <value> (Stores a value), GET <key> (Retrieves a value), EXIT (Gracefully closes the program)
#eletion & Existence: DEL <key> (Removes a key), EXISTS <key> (Checks if a key exists)
#Multi-ops: MSET <k1> <v1> ... (Sets multiple key-value pairs at once), MGET <k1> <k2> ... (Retrieves multiple keys at once)
#expiration: EXPIRE <key> <seconds> (Sets a time-to-live for a key), TTL <key> (Gets the remaining time-to-live)
#Range queries: RANGE <start> <end> (Retrieves keys within a lexicographical range)
#Transactions: BEGIN (Starts a transaction block), COMMIT (Saves the block to disk), ABORT (Rolls back the block)
#Hashes: HSET <hash> <key> <value> (Sets a field in a hash map), HGET <hash> <key> (Gets a hash field), HGETALL <hash> (Gets all fields in a hash)
#Lists: LPUSH <key> <value> (Prepends to a list), RPUSH <key> <value> (Appends to a list), LRANGE <key> <start> <stop> (Retu range of elements from a list)
#Counters: INCR <key> (Increments a numeric key), DECR <key> (Decrements a numeric key)
#Management: FLUSHDB (Deletes all keys and empties the database)
#Persistence All writes must be persisted to disk immediately
# using append-only writes to a file named data.db.
# Data must remain consistent after restarting the program.
# On startup, replay the log to rebuild the in-memory index.
#Indexing Implement your own in-memory index structure to store key-value pairs.
# You may choose a simple design (e.g., an array or linked list scanned linearly).
# Do not rely on built-in dictionary/map types from your language’s standard library.
# Ensure that “last write wins” semantics are enforced (the latest SET for a key replaces any previous value).

#2. fix  Expected empty or error response, got '(nil)' and "RANGE b d" returned wrong keys, expected [b c d END], got ││     │      │        │ [b c d]

#4 create test cases

#5 fix copied pylint logs and main.py
