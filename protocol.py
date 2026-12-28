"""The wire protocol used between all nodes, plus small shared helpers.

Every message is one line of JSON. When a message announces file data, exactly
that many raw bytes follow the line. Sizes are always sent up front, so control
messages can never be mistaken for file content.
"""

import hashlib
import json
import os
import socket
import threading
import time
from contextlib import contextmanager

from config import SOCKET_TIMEOUT


def send(stream, **message):
    stream.write(json.dumps(message).encode() + b"\n")
    stream.flush()


def receive(stream):
    line = stream.readline()
    if not line.endswith(b"\n"):
        raise ConnectionError("connection closed early")
    return json.loads(line)


def read_exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise ConnectionError(f"expected {size} bytes, got {len(data)}")
    return data


def sha256(data):
    return hashlib.sha256(data).hexdigest()


@contextmanager
def connect(address, timeout=SOCKET_TIMEOUT):
    """Open a TCP connection and yield it as a buffered binary stream."""
    with socket.create_connection(address, timeout) as sock:
        with sock.makefile("rwb") as stream:
            yield stream


def serve(address, handler, log):
    """Accept TCP connections forever, running handler(stream) in a new thread."""
    server = socket.create_server(address, backlog=64)

    def run(sock):
        try:
            with sock:
                sock.settimeout(SOCKET_TIMEOUT)
                with sock.makefile("rwb") as stream:
                    handler(stream)
        except (OSError, ValueError, KeyError) as e:
            log(f"Connection error: {type(e).__name__}: {e}")

    while True:
        sock, _ = server.accept()
        threading.Thread(target=run, args=(sock,), daemon=True).start()


def write_atomic(path, data):
    """Write a file so that a crash leaves the old or the new version, never half."""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    for attempt in range(10):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:  # Windows: OneDrive or antivirus has it open
            if attempt == 9:
                raise
            time.sleep(0.05)
