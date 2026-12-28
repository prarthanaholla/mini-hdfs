"""Datanode: stores chunks on disk, serves them back, and sends heartbeats.

This is the code shared by both nodes. Start them with datanode0.py and
datanode1.py.

Each chunk is saved next to a .sha256 file. The checksum is checked when the
chunk arrives and again on every read, so damaged data is never served.
"""

import re
import threading
import time
import uuid

from config import DATA_DIR, DATANODES, HEARTBEAT_ADDR, HEARTBEAT_INTERVAL
from protocol import connect, read_exact, receive, send, serve, sha256, write_atomic

CHUNK_ID = re.compile(r"blk_[0-9a-f]{32}")


class Datanode:
    def __init__(self, name):
        self.name = name
        self.dir = DATA_DIR / name
        self.dir.mkdir(parents=True, exist_ok=True)
        for leftover in self.dir.glob("*.tmp"):
            leftover.unlink()
        # Changes on every start, which tells the Namenode that we restarted.
        self.boot_id = uuid.uuid4().hex

    def log(self, text):
        print(f"{time.strftime('%H:%M:%S')} [{self.name}] {text}", flush=True)

    # ---------- storage ----------
    def path(self, chunk):
        if not CHUNK_ID.fullmatch(chunk):
            raise ValueError(f"bad chunk id {chunk!r}")
        return self.dir / chunk

    def read_chunk(self, chunk):
        """Return (status, data); data is only given when the checksum matches."""
        path = self.path(chunk)
        try:
            data = path.read_bytes()
            expected = path.with_suffix(".sha256").read_text()
        except FileNotFoundError:
            return "NOT_FOUND", b""
        if sha256(data) != expected:
            self.log(f"CORRUPT {chunk}: checksum mismatch")
            return "CORRUPT", b""
        return "OK", data

    # ---------- listener thread ----------
    def handle(self, stream):
        request = receive(stream)
        op = request["op"]
        try:
            if op == "STORE":
                self.store(stream, request)
            elif op == "RETRIEVE":
                status, data = self.read_chunk(request["chunk"])
                send(stream, status=status, size=len(data), sha256=sha256(data))
                stream.write(data)
                if status == "OK":
                    self.log(f"Served {request['chunk']} ({len(data)} bytes)")
            elif op == "DELETE":
                path = self.path(request["chunk"])
                path.unlink(missing_ok=True)
                path.with_suffix(".sha256").unlink(missing_ok=True)
                self.log(f"Deleted {request['chunk']}")
                send(stream, status="OK")
            elif op == "REPORT":
                # Block report: every chunk that is present and undamaged.
                good = [c for c in self.chunks() if self.read_chunk(c)[0] == "OK"]
                self.log(f"Block report: {len(good)} good chunks")
                send(stream, status="OK", chunks=good)
            else:
                send(stream, status="ERROR", error=f"unknown operation {op}")
        except PermissionError as e:
            self.log(f"Disk error: {e}")
            send(stream, status="ERROR", error=str(e))

    def store(self, stream, request):
        chunk, path = request["chunk"], self.path(request["chunk"])
        data = read_exact(stream, request["size"])
        checksum = sha256(data)
        if checksum != request["sha256"]:
            self.log(f"Rejected {chunk}: damaged in transit")
            return send(stream, status="CORRUPT")
        try:
            write_atomic(path, data)
            write_atomic(path.with_suffix(".sha256"), checksum.encode())
        except OSError as e:
            self.log(f"Could not store {chunk}: {e}")
            return send(stream, status="ERROR", error=str(e))
        self.log(f"Stored {chunk} ({len(data)} bytes, sha256 {checksum[:8]})")
        send(stream, status="OK")

    def chunks(self):
        self.dir.mkdir(parents=True, exist_ok=True)  # survives a wiped folder
        return [p.name for p in self.dir.iterdir() if CHUNK_ID.fullmatch(p.name)]

    # ---------- heartbeat thread ----------
    def heartbeat_loop(self):
        connected = None
        while True:
            try:
                with connect(HEARTBEAT_ADDR, timeout=5) as stream:
                    send(stream, node=self.name, boot_id=self.boot_id,
                         chunks=len(self.chunks()))
                ok = True
            except OSError as e:
                ok = False
                if connected is not False:
                    self.log(f"Heartbeat failed, will keep trying: {e}")
            if ok and not connected:
                self.log("Heartbeats are reaching the Namenode")
            connected = ok
            time.sleep(HEARTBEAT_INTERVAL)

    def run(self):
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        self.log(f"Listening on port {DATANODES[self.name][1]}")
        serve(DATANODES[self.name], self.handle, self.log)


def main(name):
    try:
        Datanode(name).run()
    except KeyboardInterrupt:
        pass
