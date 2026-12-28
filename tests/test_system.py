"""End-to-end tests: real processes, real sockets, deliberate failures.

Run with: python -m pytest
They use their own ports and a temporary folder, so a running system is safe.
"""

import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(tempfile.mkdtemp(prefix="minihdfs-test-"))
# Set MINIHDFS_TEST_PORT to run several groups of tests side by side.
os.environ.update(MINIHDFS_PORT_BASE=os.environ.get("MINIHDFS_TEST_PORT", "19400"),
                  MINIHDFS_DATA=str(DATA), PYTHONUTF8="1")
sys.path.insert(0, str(ROOT))

import client  # noqa: E402
from app import app  # noqa: E402
from config import CHECKPOINT_EDITS, CHUNK_SIZE  # noqa: E402

COMMANDS = {"namenode": ["namenode.py"], "datanode0": ["datanode0.py"],
            "datanode1": ["datanode1.py"], "secondary": ["secondary_namenode.py"]}


class Cluster:
    def __init__(self):
        self.processes = {}

    def start(self, name):
        self.processes[name] = subprocess.Popen(
            [sys.executable, *COMMANDS[name]], cwd=ROOT, stdout=subprocess.DEVNULL)

    def kill(self, name):
        self.processes[name].kill()
        self.processes[name].wait()


def wait_for(condition, timeout=25):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if condition():
                return
        except client.HdfsError:
            pass
        time.sleep(0.2)
    pytest.fail("timed out waiting for the cluster")


def online(*names):
    return lambda: {n["name"] for n in client.status()["nodes"] if n["alive"]} == set(names)


def entry(name):
    return next(f for f in client.status()["files"] if f["name"] == name)


def healthy(name):
    return lambda: entry(name)["health"] == "healthy"


def meta():
    return client.status()["metadata"]


def checkpoint():
    client.request_checkpoint()
    wait_for(lambda: meta()["pending"] == 0)


def put(name, data):
    client.upload(name, io.BytesIO(data), len(data))


def get(name):
    out = io.BytesIO()
    client.download(name, out)
    return out.getvalue()


def damage(node, chunk):
    path = DATA / node / chunk["id"]
    data = bytearray(path.read_bytes())
    data[0] ^= 0xFF
    path.write_bytes(data)


@pytest.fixture
def cluster():
    c = Cluster()
    try:
        for name in COMMANDS:
            c.start(name)
        wait_for(online("datanode0", "datanode1"))
        wait_for(lambda: meta()["secondary_alive"])
        yield c
    finally:
        for name in c.processes:
            c.kill(name)
        shutil.rmtree(DATA, ignore_errors=True)


def test_round_trip_and_placement(cluster):
    sizes = {"empty": 0, "one byte": 1, "exact.bin": CHUNK_SIZE,
             "over.bin": CHUNK_SIZE + 1, "my résumé (1).pdf": 5_000_000}
    contents = {name: os.urandom(n) for name, n in sizes.items()}
    for name, data in contents.items():
        put(name, data)
    for name, data in contents.items():
        assert get(name) == data
        assert all(len(set(c["nodes"])) == 2 for c in entry(name)["chunks"])
    assert [c["size"] for c in entry("over.bin")["chunks"]] == [CHUNK_SIZE, 1]


def test_datanode_failure_and_recovery(cluster):
    before, during = os.urandom(5_000_000), os.urandom(3_000_000)
    put("before", before)
    cluster.kill("datanode0")
    assert get("before") == before              # before the failure is even noticed
    wait_for(online("datanode1"))
    put("during", during)
    assert entry("during")["health"] == "under-replicated"
    assert get("during") == during

    cluster.start("datanode0")
    wait_for(healthy("during"))
    cluster.kill("datanode1")                   # the rebuilt copies must stand alone
    assert get("during") == during
    assert get("before") == before


def test_missed_heartbeats_alone_are_noticed(cluster):
    cluster.kill("datanode0")
    cluster.kill("datanode1")
    wait_for(online())
    with pytest.raises(client.HdfsError, match="No Datanode is online"):
        put("x", b"data")


def test_corrupt_replica_is_bypassed_and_repaired(cluster):
    data = os.urandom(5_000_000)
    put("f", data)
    for chunk in entry("f")["chunks"]:
        damage(chunk["nodes"][0], chunk)
    assert get("f") == data
    wait_for(healthy("f"))
    assert client.verify("f")["problems"] == []

    chunk = entry("f")["chunks"][1]
    damage("datanode1", chunk)
    assert client.verify("f")["problems"] == [
        {"chunk": 1, "node": "datanode1", "status": "CORRUPT"}]
    wait_for(healthy("f"))
    assert client.verify("f")["good"] == 6


def test_wiped_disk_is_rebuilt(cluster):
    data = os.urandom(5_000_000)
    put("f", data)
    cluster.kill("datanode0")
    shutil.rmtree(DATA / "datanode0")
    cluster.start("datanode0")                  # back before the timeout expires
    wait_for(lambda: len(list((DATA / "datanode0").glob("*.sha256"))) == 3)
    wait_for(healthy("f"))
    cluster.kill("datanode1")
    assert get("f") == data


def test_namenode_restart_keeps_files(cluster):
    data = os.urandom(3_000_000)
    put("f", data)
    cluster.kill("namenode")
    with pytest.raises(client.HdfsError):
        client.status()
    cluster.start("namenode")
    wait_for(healthy("f"))
    assert get("f") == data


def test_overwrite_and_delete_free_space(cluster):
    def stored():
        return sum(1 for n in ("datanode0", "datanode1") for _ in (DATA / n).iterdir())
    put("f", os.urandom(5_000_000))
    put("f", b"new")
    assert get("f") == b"new"
    wait_for(lambda: stored() == 4)             # 1 chunk + checksum, on both nodes
    cluster.kill("datanode0")
    client.delete("f")
    with pytest.raises(client.HdfsError, match="not found"):
        get("f")
    cluster.start("datanode0")                  # deletion reaches it when it returns
    wait_for(lambda: stored() == 0)


def test_interrupted_upload_leaves_no_file(cluster):
    with pytest.raises(client.HdfsError):
        client.upload("f", io.BytesIO(b"x" * 3_000_000), 9_000_000)
    assert client.status()["files"] == []


def test_checkpoint_merges_edits_and_survives_restart(cluster):
    contents = {f"f{i}": os.urandom(1000 + i) for i in range(5)}
    for name, data in contents.items():
        put(name, data)
    client.delete("f0")
    del contents["f0"]
    wait_for(lambda: meta()["pending"] >= 8)    # 5 adds, 1 delete, 2 clean-ups
    before = client.status()["files"]
    checkpoint()
    assert meta()["edits_bytes"] == 0
    assert len(list((DATA / "namenode").glob("edits_*"))) == 1
    image = json.loads((DATA / "namenode" / "fsimage.json").read_text())
    assert image["files"].keys() == contents.keys()

    put("later", b"after the checkpoint")       # this one exists only in the edit log
    cluster.kill("namenode")
    cluster.start("namenode")
    wait_for(healthy("later"))
    assert [f for f in client.status()["files"] if f["name"] != "later"] == before
    assert all(get(name) == data for name, data in contents.items())
    assert get("later") == b"after the checkpoint"


def test_long_edit_log_triggers_checkpoint(cluster):
    for _ in range(CHECKPOINT_EDITS):
        put("f", b"")
    wait_for(lambda: meta()["image_txid"] >= CHECKPOINT_EDITS)
    assert get("f") == b""


def test_namenode_works_without_secondary(cluster):
    cluster.kill("secondary")
    wait_for(lambda: not meta()["secondary_alive"])
    with pytest.raises(client.HdfsError, match="Secondary Namenode is not running"):
        client.request_checkpoint()
    put("f", b"data")
    assert meta()["pending"] > 0
    cluster.start("secondary")
    wait_for(lambda: meta()["secondary_alive"])
    checkpoint()
    assert get("f") == b"data"


def test_lost_metadata_is_restored_from_secondary(cluster):
    data = os.urandom(3_000_000)
    put("f", data)
    checkpoint()
    copy = DATA / "secondary" / "fsimage.json"
    wait_for(copy.exists)
    saved = copy.read_bytes()
    cluster.kill("namenode")
    shutil.rmtree(DATA / "namenode")
    cluster.start("namenode")                   # starts empty: a different filesystem
    wait_for(online("datanode0", "datanode1"))
    wait_for(lambda: meta()["secondary_alive"])
    put("other", b"x")
    client.request_checkpoint()
    wait_for(lambda: meta()["secondary_error"])
    assert copy.read_bytes() == saved           # the good copy was not overwritten

    cluster.kill("namenode")
    shutil.rmtree(DATA / "namenode")
    (DATA / "namenode").mkdir()
    shutil.copy(copy, DATA / "namenode")
    cluster.start("namenode")
    wait_for(healthy("f"))
    assert get("f") == data


def test_dashboard(cluster):
    web, data = app.test_client(), os.urandom(3_000_000)
    assert web.get("/").status_code == 200
    assert web.post("/api/files", data={}).status_code == 400
    assert web.post("/api/files", data={"file": (io.BytesIO(data), "a b#?.bin")}).status_code == 200
    url = "/api/files/a%20b%23%3F.bin"
    response = web.get(url)
    assert response.data == data
    response.close()
    assert web.post("/api/verify/a%20b%23%3F.bin").json["good"] == 4
    assert web.delete(url).status_code == 200
    assert web.get(url).status_code == 503
