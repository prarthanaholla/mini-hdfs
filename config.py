"""Settings shared by every node. All nodes run on this machine by default."""

import os
from pathlib import Path

HOST = "127.0.0.1"

# The tests override these two so they never touch a running system.
PORT_BASE = int(os.environ.get("MINIHDFS_PORT_BASE", 9000))
DATA_DIR = Path(os.environ.get("MINIHDFS_DATA", Path(__file__).parent / "data"))

NAMENODE_ADDR = (HOST, PORT_BASE)
HEARTBEAT_ADDR = (HOST, PORT_BASE + 1)
DATANODES = {
    "datanode0": (HOST, PORT_BASE + 10),
    "datanode1": (HOST, PORT_BASE + 11),
}
WEB_PORT = int(os.environ.get("MINIHDFS_WEB_PORT", 5001))

CHUNK_SIZE = 2 * 1024 * 1024  # 2 MB
REPLICATION = 2               # copies kept of each chunk

HEARTBEAT_INTERVAL = 2        # seconds between heartbeats
HEARTBEAT_TIMEOUT = 6         # silence after which a Datanode counts as dead
# The Secondary Namenode merges the edit log into the FSImage when either is reached.
CHECKPOINT_INTERVAL = 60      # seconds since the last checkpoint
CHECKPOINT_EDITS = 100        # edits waiting in the log

SOCKET_TIMEOUT = 30           # seconds before a stalled connection is dropped
