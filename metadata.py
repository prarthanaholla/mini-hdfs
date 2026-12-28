"""Filesystem metadata: the FSImage, the edit log, and how they combine.

Every change is one numbered edit. The Namenode appends the edit to a log and
only then applies it in memory. The current state is therefore always:

    fsimage (a snapshot up to edit N)  +  edits N+1, N+2, ...

The Namenode and the Secondary Namenode share Namespace.apply, so replaying the
log gives exactly the state the Namenode had.
"""

import json
import os
import time
import uuid

from config import DATANODES
from protocol import write_atomic


class Namespace:
    """The filesystem state, changed only through apply()."""

    def __init__(self, image=None):
        image = image or {"namespace": uuid.uuid4().hex, "txid": 0, "files": {}, "garbage": {}}
        self.id = image["namespace"]    # tells one filesystem from another
        self.txid = image["txid"]       # number of the last edit included
        # name -> {size, sha256, uploaded, chunks: [{id, size, sha256, nodes}]}
        self.files = image["files"]
        # node -> chunk ids still to be deleted there (it may be offline now)
        self.garbage = {n: image["garbage"].get(n, []) for n in DATANODES}
        self.chunks = {c["id"]: c for f in self.files.values() for c in f["chunks"]}

    def to_image(self):
        return json.dumps({"namespace": self.id, "txid": self.txid, "created": time.time(),
                           "files": self.files, "garbage": self.garbage}).encode()

    def apply(self, edit):
        if edit["txid"] != self.txid + 1:
            raise ValueError(f"edit log gap: expected {self.txid + 1}, found {edit['txid']}")
        op = edit["op"]
        if op == "ADD_FILE":            # also replaces a file of the same name
            self._remove_file(edit["file"])
            self.files[edit["file"]] = edit["entry"]
            self.chunks.update((c["id"], c) for c in edit["entry"]["chunks"])
        elif op == "DELETE_FILE":
            self._remove_file(edit["file"])
        elif op == "ADD_REPLICA":
            nodes = self.chunks[edit["chunk"]]["nodes"]
            if edit["node"] not in nodes:
                nodes.append(edit["node"])
        elif op == "DROP_REPLICA":
            nodes = self.chunks[edit["chunk"]]["nodes"]
            if edit["node"] in nodes:
                nodes.remove(edit["node"])
        elif op == "DISCARD":           # chunks that must be deleted from nodes
            for node in edit["nodes"]:
                self.garbage[node].extend(edit["chunks"])
        elif op == "DISCARDED":         # a node confirmed the deletion
            done = set(edit["chunks"])
            self.garbage[edit["node"]] = [
                c for c in self.garbage[edit["node"]] if c not in done]
        else:
            raise ValueError(f"unknown edit {op}")
        self.txid = edit["txid"]

    def _remove_file(self, name):
        old = self.files.pop(name, None)
        for chunk in old["chunks"] if old else []:
            del self.chunks[chunk["id"]]
            for ids in self.garbage.values():
                ids.append(chunk["id"])


def parse_edits(data):
    return [json.loads(line) for line in data.splitlines()]


class MetadataStore:
    """The Namenode's metadata on disk. The caller does the locking.

    fsimage.json        the latest checkpoint
    edits_<first>.log   edits from number <first> on; the newest one is open
    """

    def __init__(self, folder):
        self.dir = folder
        self.dir.mkdir(parents=True, exist_ok=True)
        self.image_path = folder / "fsimage.json"
        self.log = None
        self._load()

    def _path(self, first):
        return self.dir / f"edits_{first:010d}.log"

    # ---------- startup ----------
    def _load(self):
        # Anything damaged stops the Namenode here on purpose. Starting empty
        # instead would silently forget every stored file.
        self.segments = sorted(int(p.stem[6:]) for p in self.dir.glob("edits_*.log"))
        old_format = self.dir / "metadata.json"     # used before the edit log existed
        if self.image_path.exists():
            image = json.loads(self.image_path.read_bytes())
        elif self.segments:
            raise ValueError(f"{self.image_path} is missing but edit logs exist")
        else:
            state = json.loads(old_format.read_bytes()) if old_format.exists() else {}
            image = json.loads(Namespace(
                {"namespace": uuid.uuid4().hex, "txid": 0, "files": state.get("files", {}),
                 "garbage": state.get("garbage", {})}).to_image())
            write_atomic(self.image_path, json.dumps(image).encode())
        old_format.unlink(missing_ok=True)

        self.namespace = Namespace(image)
        self._note_image(image)
        for first in self.segments:
            data = self._path(first).read_bytes()
            if first == self.segments[-1]:
                data = self._trim_torn_edit(first, data)
            for edit in parse_edits(data):
                if edit["txid"] > self.namespace.txid:
                    self.namespace.apply(edit)
        if not self.segments:
            self.segments = [self.namespace.txid + 1]
        self.log = open(self._path(self.segments[-1]), "ab")

    def _trim_torn_edit(self, first, data):
        """Drop a last line cut short by a crash; it was never acknowledged."""
        whole = data[:data.rfind(b"\n") + 1]
        if whole != data:
            os.truncate(self._path(first), len(whole))
        return whole

    def _note_image(self, image):
        self.image_txid, self.image_time = image["txid"], image["created"]

    # ---------- edits ----------
    def record(self, *edits):
        """Write edits to disk, then apply them. Nothing changes if writing fails."""
        numbered = [{"txid": self.namespace.txid + i, **e} for i, e in enumerate(edits, 1)]
        start = self.log.seek(0, os.SEEK_END)
        try:
            self.log.write(b"".join(json.dumps(e).encode() + b"\n" for e in numbered))
            self.log.flush()
            os.fsync(self.log.fileno())
        except OSError:
            # Reopen without the half-written edits, so the log stays readable.
            path = self._path(self.segments[-1])
            try:
                self.log.close()
            except OSError:
                pass
            os.truncate(path, start)
            self.log = open(path, "ab")
            raise
        for edit in numbered:
            self.namespace.apply(edit)

    # ---------- checkpoints ----------
    def roll(self):
        """Start a new log segment; return (fsimage, finished edits, last txid)."""
        txid = self.namespace.txid
        if self.segments[-1] <= txid:
            new = open(self._path(txid + 1), "ab")
            self.log.close()
            self.log = new
            self.segments.append(txid + 1)
        edits = b"".join(self._path(s).read_bytes() for s in self.segments[:-1])
        return self.image_path.read_bytes(), edits, txid

    def install(self, data):
        """Replace the fsimage with a merged one and drop the edits it contains."""
        image = json.loads(data)
        if image["namespace"] != self.namespace.id:
            raise ValueError("checkpoint belongs to a different filesystem")
        if not self.image_txid < image["txid"] < self.segments[-1]:
            raise ValueError("checkpoint is out of date")
        write_atomic(self.image_path, data)
        self._note_image(image)
        while len(self.segments) > 1 and self.segments[1] - 1 <= self.image_txid:
            try:
                self._path(self.segments[0]).unlink(missing_ok=True)
            except PermissionError:     # Windows: file briefly in use, try next time
                break
            self.segments.pop(0)

    def info(self):
        paths = [self._path(s) for s in self.segments]
        return {"txid": self.namespace.txid, "image_txid": self.image_txid,
                "image_time": self.image_time, "image_bytes": self.image_path.stat().st_size,
                "pending": self.namespace.txid - self.image_txid,
                "edits_bytes": sum(p.stat().st_size for p in paths)}
