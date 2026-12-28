"""Namenode: splits files into chunks, decides where they live, and keeps them safe.

Threads:
  listener     client requests (upload, download, list, verify, delete)
  heartbeat    receives heartbeats from the Datanodes
  health       marks Datanodes offline when heartbeats stop
  replication  re-creates missing copies and deletes unneeded chunks

Metadata changes go through record(), which writes them to the edit log first.
The Secondary Namenode regularly merges that log into the FSImage.
"""

import hashlib
import json
import threading
import time
import uuid
from collections import deque

from config import (CHUNK_SIZE, DATA_DIR, DATANODES, HEARTBEAT_ADDR,
                    HEARTBEAT_TIMEOUT, NAMENODE_ADDR, REPLICATION)
from metadata import MetadataStore
from protocol import connect, read_exact, receive, send, serve, sha256


class UploadFailed(Exception):
    pass


class Node:
    """What the Namenode knows about one Datanode."""

    def __init__(self):
        self.alive = False
        self.last_seen = None
        self.boot_id = None
        self.chunks = 0
        self.needs_report = False


class Namenode:
    def __init__(self):
        self.lock = threading.RLock()       # guards metadata and nodes
        self.nodes = {name: Node() for name in DATANODES}
        self.events = deque(maxlen=300)
        self.event_count = 0
        self.next_primary = 0
        self.wake_replication = threading.Event()

        self.store = MetadataStore(DATA_DIR / "namenode")
        self.namespace = self.store.namespace
        self.files = self.namespace.files   # read only; change through record()
        self.secondary_seen = None
        self.secondary_error = None
        self.checkpoint_requested = False

    def log(self, text, level="info"):
        with self.lock:
            self.event_count += 1
            self.events.append({"id": self.event_count, "time": time.time(),
                                "level": level, "text": text})
        print(f"{time.strftime('%H:%M:%S')} [namenode] {text}", flush=True)

    def record(self, *edits):
        with self.lock:
            self.store.record(*edits)

    # ---------- node health ----------
    def handle_heartbeat(self, stream):
        beat = receive(stream)
        with self.lock:
            node = self.nodes[beat["node"]]
            node.last_seen = time.monotonic()
            node.chunks = beat["chunks"]
            if not node.alive or node.boot_id != beat["boot_id"]:
                # New, returning, or restarted: check what it really has on disk.
                node.alive, node.boot_id = True, beat["boot_id"]
                node.needs_report = True
                self.log(f"{beat['node']} is ONLINE", "ok")
                self.wake_replication.set()

    def health_loop(self):
        while True:
            time.sleep(0.5)
            with self.lock:
                for name, node in self.nodes.items():
                    if node.alive and time.monotonic() - node.last_seen > HEARTBEAT_TIMEOUT:
                        self.mark_offline(name, f"no heartbeat for {HEARTBEAT_TIMEOUT}s")

    def mark_offline(self, name, reason):
        with self.lock:
            if self.nodes[name].alive:
                self.nodes[name].alive = False
                self.log(f"{name} is OFFLINE ({reason})", "error")

    def live_nodes(self):
        with self.lock:
            return [name for name, node in self.nodes.items() if node.alive]

    # ---------- talking to Datanodes ----------
    def store_on(self, name, chunk_id, data, checksum):
        try:
            with connect(DATANODES[name]) as stream:
                send(stream, op="STORE", chunk=chunk_id, size=len(data), sha256=checksum)
                stream.write(data)
                stream.flush()
                reply = receive(stream)
        except OSError as e:
            self.mark_offline(name, f"connection failed: {e}")
            return False
        if reply["status"] != "OK":
            self.log(f"{name} could not store {chunk_id[:12]}: "
                     f"{reply.get('error', reply['status'])}", "error")
        return reply["status"] == "OK"

    def fetch_from(self, name, chunk):
        """Return (status, data) for one replica, checked against our metadata."""
        try:
            with connect(DATANODES[name]) as stream:
                send(stream, op="RETRIEVE", chunk=chunk["id"])
                reply = receive(stream)
                data = read_exact(stream, reply["size"])
        except OSError as e:
            self.mark_offline(name, f"connection failed: {e}")
            return "OFFLINE", None
        status = reply["status"]
        if status == "OK" and sha256(data) != chunk["sha256"]:
            status = "CORRUPT"
        if status in ("CORRUPT", "NOT_FOUND"):
            self.drop_replica(name, chunk, status)
        return status, data if status == "OK" else None

    def drop_replica(self, name, chunk, reason):
        """Stop trusting a bad replica; the replication thread makes a new one."""
        with self.lock:
            if chunk["id"] not in self.namespace.chunks or name not in chunk["nodes"]:
                return
            self.record({"op": "DROP_REPLICA", "chunk": chunk["id"], "node": name})
        self.log(f"Bad replica of {chunk['id'][:12]} on {name}: {reason}", "warn")
        self.wake_replication.set()

    def read_chunk(self, chunk):
        """Return the chunk from the first live node with a good copy, else None."""
        for name in list(chunk["nodes"]):
            if name in self.live_nodes():
                status, data = self.fetch_from(name, chunk)
                if status == "OK":
                    return data, name
                self.log(f"Trying another replica of {chunk['id'][:12]}", "warn")
        return None, None

    # ---------- upload ----------
    def handle_upload(self, stream, request):
        name, size = request["file"], request["size"]
        if not name or len(name) > 255:
            return send(stream, status="ERROR", error="File name must be 1-255 characters.")
        if not self.live_nodes():
            return send(stream, status="ERROR", error="No Datanode is online.")
        send(stream, status="READY")
        self.log(f"Upload started: {name} ({size} bytes)")

        chunks, whole, remaining, error = [], hashlib.sha256(), size, None
        try:
            while remaining:
                data = read_exact(stream, min(CHUNK_SIZE, remaining))
                remaining -= len(data)
                whole.update(data)
                if error is None:  # after a failure, just drain the client's data
                    try:
                        self.place_chunk(chunks, data)
                    except UploadFailed as e:
                        error = str(e)
            if receive(stream)["sha256"] != whole.hexdigest():
                error = error or "File was damaged on the way to the Namenode."
        except (OSError, ValueError, KeyError):
            self.discard(chunks)
            self.log(f"Upload aborted: {name}", "warn")
            raise
        if error:
            self.discard(chunks)
            self.log(f"Upload failed: {name}: {error}", "error")
            return send(stream, status="ERROR", error=error)

        entry = {"size": size, "sha256": whole.hexdigest(),
                 "uploaded": time.time(), "chunks": chunks}
        self.record({"op": "ADD_FILE", "file": name, "entry": entry})
        self.log(f"Upload complete: {name} ({len(chunks)} chunks)", "ok")
        self.wake_replication.set()
        send(stream, status="OK", sha256=whole.hexdigest(), chunks=len(chunks))

    def place_chunk(self, chunks, data):
        """Store one chunk on REPLICATION live nodes, alternating the primary."""
        chunk = {"id": f"blk_{uuid.uuid4().hex}", "size": len(data),
                 "sha256": sha256(data), "nodes": []}
        chunks.append(chunk)
        with self.lock:
            live = self.live_nodes()
            turn = self.next_primary
            self.next_primary += 1
        for i in range(len(live)):
            if len(chunk["nodes"]) == REPLICATION:
                break
            target = live[(turn + i) % len(live)]
            if self.store_on(target, chunk["id"], data, chunk["sha256"]):
                chunk["nodes"].append(target)
        if not chunk["nodes"]:
            raise UploadFailed("No Datanode could store the data.")
        self.log(f"Chunk {len(chunks) - 1} ({chunk['id'][:12]}) -> {', '.join(chunk['nodes'])}")

    def discard(self, chunks):
        """Queue chunks for deletion on every node that may hold them."""
        if chunks:
            self.record({"op": "DISCARD", "nodes": list(DATANODES),
                         "chunks": [c["id"] for c in chunks]})
        self.wake_replication.set()

    # ---------- download ----------
    def handle_download(self, stream, request):
        name = request["file"]
        with self.lock:
            entry = self.files.get(name)
            live = self.live_nodes()
            ready = entry and all(set(c["nodes"]) & set(live) for c in entry["chunks"])
        if not entry:
            return send(stream, status="ERROR", error=f"File not found: {name}")
        if not ready:
            return send(stream, status="ERROR",
                        error="Some chunks have no available replica right now.")
        send(stream, status="READY", size=entry["size"], sha256=entry["sha256"])
        for i, chunk in enumerate(entry["chunks"]):
            data, source = self.read_chunk(chunk)
            if data is None:
                # Closing early makes the client see a short, invalid download.
                return self.log(f"Download failed: {name}: chunk {i} unavailable", "error")
            stream.write(data)
            self.log(f"Chunk {i} of {name} read from {source}")
        stream.flush()
        self.log(f"Download complete: {name}", "ok")

    # ---------- other client requests ----------
    def handle_delete(self, stream, request):
        with self.lock:
            entry = self.files.get(request["file"])
            if entry:
                self.record({"op": "DELETE_FILE", "file": request["file"]})
        if not entry:
            return send(stream, status="ERROR", error=f"File not found: {request['file']}")
        self.log(f"Deleted {request['file']}")
        self.wake_replication.set()
        send(stream, status="OK")

    def handle_verify(self, stream, request):
        """Re-read every replica of a file and compare checksums."""
        with self.lock:
            entry = self.files.get(request["file"])
            replicas = [(i, n, c) for i, c in enumerate(entry["chunks"])
                        for n in list(c["nodes"])] if entry else []
        if not entry:
            return send(stream, status="ERROR", error=f"File not found: {request['file']}")
        good, problems = 0, []
        for i, name, chunk in replicas:
            status = "OFFLINE"
            if name in self.live_nodes():
                status, _ = self.fetch_from(name, chunk)
            if status == "OK":
                good += 1
            else:
                problems.append({"chunk": i, "node": name, "status": status})
        self.log(f"Verified {request['file']}: {good} good replicas, "
                 f"{len(problems)} problems", "warn" if problems else "ok")
        send(stream, status="OK", good=good, problems=problems)

    def handle_status(self, stream, request):
        now = time.monotonic()
        with self.lock:
            live = self.live_nodes()
            nodes = [{"name": name, "alive": n.alive, "chunks": n.chunks,
                      "port": DATANODES[name][1],
                      "last_seen": None if n.last_seen is None else now - n.last_seen}
                     for name, n in self.nodes.items()]
            files = []
            for name, f in sorted(self.files.items()):
                copies = [len(set(c["nodes"]) & set(live)) for c in f["chunks"]]
                health = ("unavailable" if 0 in copies else
                          "under-replicated" if any(n < REPLICATION for n in copies)
                          else "healthy")
                files.append({"name": name, "health": health, **f})
            message = json.loads(json.dumps(
                {"nodes": nodes, "files": files, "replication": REPLICATION,
                 "chunk_size": CHUNK_SIZE, "metadata": self.metadata_status(),
                 "events": list(self.events)}))
        send(stream, status="OK", **message)

    # ---------- checkpoints (used by the Secondary Namenode) ----------
    def metadata_status(self):
        with self.lock:
            age = None if self.secondary_seen is None else time.monotonic() - self.secondary_seen
            return {**self.store.info(), "requested": self.checkpoint_requested,
                    "secondary_alive": age is not None and age <= HEARTBEAT_TIMEOUT,
                    "secondary_seen": age, "secondary_error": self.secondary_error}

    def handle_checkpoint_request(self, stream, request):
        with self.lock:
            status = self.metadata_status()
            if status["secondary_alive"]:
                self.checkpoint_requested = status["pending"] > 0
        if not status["secondary_alive"]:
            return send(stream, status="ERROR", error="The Secondary Namenode is not running.")
        send(stream, status="OK", pending=status["pending"])

    def handle_checkpoint_poll(self, stream, request):
        with self.lock:
            self.secondary_seen = time.monotonic()
            if request["error"] and request["error"] != self.secondary_error:
                self.log(f"Secondary Namenode: {request['error']}", "error")
            self.secondary_error = request["error"]
            status = self.metadata_status()
        send(stream, status="OK", **status)

    def handle_checkpoint_fetch(self, stream, request):
        with self.lock:
            image, edits, txid = self.store.roll()
        send(stream, status="OK", txid=txid, image_size=len(image),
             edits_size=len(edits), sha256=sha256(image + edits))
        stream.write(image + edits)

    def handle_checkpoint_install(self, stream, request):
        data = read_exact(stream, request["size"])
        if sha256(data) != request["sha256"]:
            return send(stream, status="ERROR", error="Checkpoint was damaged in transit.")
        with self.lock:
            before = self.store.image_txid
            try:
                self.store.install(data)
            except ValueError as e:
                return send(stream, status="ERROR", error=str(e))
            self.checkpoint_requested = False
            after = self.store.image_txid
        self.log(f"Checkpoint installed: {after - before} edits merged into the "
                 f"FSImage (now at edit {after})", "ok")
        send(stream, status="OK")

    def handle_client(self, stream):
        request = receive(stream)
        handler = {"UPLOAD": self.handle_upload, "DOWNLOAD": self.handle_download,
                   "DELETE": self.handle_delete, "VERIFY": self.handle_verify,
                   "STATUS": self.handle_status,
                   "CHECKPOINT_REQUEST": self.handle_checkpoint_request,
                   "CHECKPOINT_POLL": self.handle_checkpoint_poll,
                   "CHECKPOINT_FETCH": self.handle_checkpoint_fetch,
                   "CHECKPOINT_INSTALL": self.handle_checkpoint_install}.get(request["op"])
        if handler:
            handler(stream, request)
        else:
            send(stream, status="ERROR", error="Unknown operation.")

    # ---------- replication and recovery ----------
    def replication_loop(self):
        while True:
            self.wake_replication.wait(timeout=2)
            self.wake_replication.clear()
            try:
                for name in self.live_nodes():
                    if self.nodes[name].needs_report:
                        self.reconcile(name)
                    self.collect_garbage(name)
                self.repair()
            except (OSError, ValueError, KeyError) as e:
                self.log(f"Replication error, will retry: {e}", "error")

    def reconcile(self, name):
        """Compare a (re)joined node's block report with our metadata."""
        with self.lock:
            # Decide what we expect before asking, so that chunks uploaded
            # while the report is being made are not mistaken for missing.
            expected = [c for f in self.files.values() for c in f["chunks"]]
            listed = {c["id"] for c in expected if name in c["nodes"]}
            self.nodes[name].needs_report = False
        try:
            with connect(DATANODES[name], timeout=120) as stream:
                send(stream, op="REPORT")
                reported = set(receive(stream)["chunks"])
        except OSError as e:
            with self.lock:
                self.nodes[name].needs_report = True
            return self.mark_offline(name, f"block report failed: {e}")
        with self.lock:
            edits = []
            for chunk in expected:
                if chunk["id"] not in self.namespace.chunks:
                    continue  # the file was deleted in the meantime
                has, holds = name in chunk["nodes"], chunk["id"] in reported
                if has and not holds and chunk["id"] in listed:
                    edits.append({"op": "DROP_REPLICA", "chunk": chunk["id"], "node": name})
                elif holds and not has:
                    edits.append({"op": "ADD_REPLICA", "chunk": chunk["id"], "node": name})
            if edits:
                self.record(*edits)
        lost = sum(e["op"] == "DROP_REPLICA" for e in edits)
        self.log(f"Block report from {name}: {len(reported)} good chunks, "
                 f"{lost} missing or damaged", "warn" if lost else "info")

    def collect_garbage(self, name):
        with self.lock:
            ids = list(self.namespace.garbage[name])
        done = set()
        for chunk_id in ids:
            try:
                with connect(DATANODES[name]) as stream:
                    send(stream, op="DELETE", chunk=chunk_id)
                    if receive(stream)["status"] == "OK":
                        done.add(chunk_id)
            except OSError as e:
                self.mark_offline(name, f"connection failed: {e}")
                break
        if done:
            self.record({"op": "DISCARDED", "node": name, "chunks": sorted(done)})

    def repair(self):
        """Copy every under-replicated chunk to a live node that lacks it."""
        with self.lock:
            chunks = [c for f in self.files.values() for c in f["chunks"]]
        for chunk in chunks:
            live = self.live_nodes()
            holders = [n for n in chunk["nodes"] if n in live]
            spare = [n for n in live if n not in chunk["nodes"]]
            missing = REPLICATION - len(holders)
            if missing <= 0 or not holders or not spare:
                continue
            data, source = self.read_chunk(chunk)
            if data is None:
                continue
            for target in spare[:missing]:
                if not self.store_on(target, chunk["id"], data, chunk["sha256"]):
                    continue
                with self.lock:
                    if chunk["id"] in self.namespace.chunks:
                        self.record({"op": "ADD_REPLICA", "chunk": chunk["id"], "node": target})
                    else:  # the file was deleted while we were copying
                        self.record({"op": "DISCARD", "nodes": [target], "chunks": [chunk["id"]]})
                self.log(f"Re-replicated {chunk['id'][:12]}: {source} -> {target}", "ok")

    def run(self):
        self.log(f"Listening on port {NAMENODE_ADDR[1]}, {len(self.files)} files known")
        for target, args in ((serve, (HEARTBEAT_ADDR, self.handle_heartbeat, self.log)),
                             (self.health_loop, ()), (self.replication_loop, ())):
            threading.Thread(target=target, args=args, daemon=True).start()
        serve(NAMENODE_ADDR, self.handle_client, self.log)


if __name__ == "__main__":
    try:
        Namenode().run()
    except KeyboardInterrupt:
        pass
