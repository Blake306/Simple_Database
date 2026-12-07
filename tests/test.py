"""Tests for main.py."""
#pylint: disable=missing-function-docstring

import os
import subprocess
import sys
import time

import pytest  # pylint: disable=import-error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from main import Store  # pylint: disable=wrong-import-position


@pytest.fixture(name="path")
def path_fixture(tmp_path):
    return str(tmp_path / "data.db")


def run(path, *lines):
    """Open the store, run the commands, close it, and return the outputs."""
    with Store(path) as s:
        return [s.execute(line) for line in lines]


def test_data_file_created(path):
    run(path, "SET a 1")
    assert os.path.exists(path)


def test_set_get_overwrite(path):
    assert run(path, "SET a 1", "GET a", "SET a 2", "GET a") == ["OK", "1", "OK", "2"]


def test_get_missing_is_empty(path):
    assert run(path, "GET nope") == [""]


def test_persistence_after_restart(path):
    run(path, "SET a 1")
    assert run(path, "GET a") == ["1"]


def test_del_exists(path):
    assert run(path, "SET a 1", "EXISTS a", "DEL a", "EXISTS a") == ["OK", "1", "1", "0"]


def test_mset_mget(path):
    out = run(path, "MSET a 1 b 2", "MGET a b")
    assert out[1] == "1\n2"


def test_ttl(path):
    out = run(path, "SET a 1", "TTL a", "EXPIRE a 100", "TTL a", "TTL nope")
    assert out[1] == "-1" and out[2] == "1" and 0 < int(out[3]) <= 100 and out[4] == "-2"


def test_lazy_expiry(path):
    run(path, "SET a 1", "EXPIRE a 1")
    time.sleep(1.1)
    assert run(path, "GET a", "EXISTS a") == ["", "0"]


def test_range(path):
    run(path, "MSET a 1 b 2 c 3 d 4 e 5")
    assert run(path, "RANGE b d")[0] == "b\nc\nd\nEND"
    assert run(path, "RANGE x z")[0] == "END"


def test_range_unbounded_end(path):
    run(path, "MSET a 1 b 2 c 3 d 4 e 5")
    assert run(path, 'RANGE d ""')[0] == "d\ne\nEND"
    assert run(path, 'RANGE "" b')[0] == "a\nb\nEND"


def test_transaction_commit_and_persist(path):
    out = run(path, "BEGIN", "SET a 1", "GET a", "COMMIT")
    assert out == ["OK", "OK", "1", "OK"]
    assert run(path, "GET a") == ["1"]


def test_transaction_abort(path):
    run(path, "SET a 1")
    out = run(path, "BEGIN", "SET a 2", "SET b 3", "ABORT", "GET a", "GET b")
    assert out[-2:] == ["1", ""]


def test_uncommitted_tx_discarded_on_close(path):
    run(path, "SET a 1", "BEGIN", "SET a 2")
    assert run(path, "GET a") == ["1"]


def test_hash(path):
    out = run(path, "HSET h f1 v1", "HSET h f1 v2", "HSET h f2 x", "HGET h f1", "HGETALL h")
    assert out[:3] == ["1", "0", "1"]
    assert out[3] == "v2" and out[4] == "f1\nv2\nf2\nx"


def test_list_push_and_range(path):
    out = run(path, "RPUSH l a", "RPUSH l b", "LPUSH l c", "LRANGE l 0 -1")
    assert out == ["1", "2", "3", "c\na\nb"]


def test_lpop_rpop(path):
    run(path, "RPUSH l item1", "RPUSH l item2", "LPUSH l item3")
    assert run(path, "LPOP l") == ["item3"]
    assert run(path, "RPOP l") == ["item2"]
    assert run(path, "LRANGE l 0 -1") == ["item1"]


def test_pop_persists_across_restart(path):
    run(path, "RPUSH l a", "RPUSH l b", "LPOP l")
    assert run(path, "LRANGE l 0 -1") == ["b"]


def test_pop_empty_or_missing(path):
    assert run(path, "LPOP nope", "RPOP nope") == ["", ""]
    run(path, "RPUSH l a", "LPOP l")
    assert run(path, "LPOP l", "EXISTS l") == ["", "0"]


def test_incr_decr(path):
    assert run(path, "INCR n", "INCR n", "DECR n") == ["1", "2", "1"]
    run(path, "SET s abc")
    assert run(path, "INCR s")[0].startswith("ERR")


def test_wrong_type(path):
    run(path, "SET a 1")
    assert "WRONGTYPE" in run(path, "LPUSH a x")[0]


def test_flushdb(path):
    run(path, "SET a 1", "FLUSHDB")
    assert run(path, "GET a", "EXISTS a") == ["", "0"]


def test_errors(path):
    out = run(path, "NOPE", "GET", "GET a b")
    assert out[0].startswith("ERR unknown") and all(o.startswith("ERR") for o in out)


def test_torn_tail_is_truncated(path):
    run(path, "SET a 1")
    with open(path, "ab") as f:
        f.write(b"=SET =b")  # partial line, no newline
    assert run(path, "GET a", "GET b") == ["1", ""]


def test_cli_end_to_end(tmp_path):
    env = dict(os.environ, KV_DB=str(tmp_path / "cli.db"))
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    r = subprocess.run([sys.executable, os.path.join(root, "main.py")],
                       input="SET a 1\nGET a\nEXIT\n", capture_output=True,
                       text=True, env=env, check=False)
    assert r.stdout.split() == ["OK", "1"]
