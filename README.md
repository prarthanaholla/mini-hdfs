# Mini HDFS

A small distributed file system that runs on one laptop. It splits files into
2 MB chunks, keeps a copy of each chunk on two Datanodes, notices when a node
dies, and repairs itself when the node comes back. It is written in Python with
TCP sockets and threads, and has a Flask dashboard.

## Run it

Needs Python 3.10 or newer.

```
pip install -r requirements.txt
python run.py
```

The dashboard opens at http://127.0.0.1:5001. Type `quit` in the terminal to stop.

To run each node in its own terminal instead, start these in order:

```
python namenode.py
python datanode0.py
python datanode1.py
python secondary_namenode.py
python app.py
```

There is also a command-line client: `python client.py --help`.

## How it works

```
Browser -- HTTP --> app.py + client.py -- TCP 9000 --> namenode.py
                                                        |      ^
                                      chunks, TCP 9010  |      | heartbeats
                                      and TCP 9011      v      | TCP 9001
                                              datanode0.py, datanode1.py

secondary_namenode.py -- TCP 9000 --> namenode.py   (checkpoints)
```

| File | Role |
|---|---|
| `namenode.py` | Splits files, stores metadata, places replicas, tracks node health, repairs |
| `metadata.py` | FSImage and edit log: recording, replaying, and compacting changes |
| `secondary_namenode.py` | Merges the edit log into the FSImage |
| `datanode0.py`, `datanode1.py` | Start the two Datanodes |
| `datanode.py` | Code shared by both Datanodes: stores and serves chunks with checksums, sends heartbeats |
| `client.py` | Upload, download with integrity check, verify, delete |
| `app.py`, `templates/index.html` | Dashboard |
| `protocol.py` | Message format and socket helpers shared by all nodes |
| `config.py` | Ports, chunk size, replication factor, timeouts |
| `run.py` | Starts everything and can stop or restart single nodes |

**Upload.** The Namenode reads the file 2 MB at a time and sends each chunk to
both Datanodes, alternating which one is the primary. The file is recorded only
after its SHA-256 matches the one computed by the client.

**Download.** The Namenode reads each chunk from its primary. If that node is
down or the chunk is damaged, it uses the other replica. The client checks the
SHA-256 of the rebuilt file before handing it over.

**Failure.** Each Datanode sends a heartbeat every 2 seconds. After 6 seconds of
silence, or as soon as a connection fails, it is marked offline. Files stay
readable from the other node.

**Recovery.** A returning Datanode sends a block report listing its undamaged
chunks. The Namenode then copies over whatever is missing. With only two
Datanodes, a lost copy cannot be rebuilt until the second node is back, because
two copies on the same node would not protect anything.

**Metadata.** The Namenode does not rewrite its metadata on every change. It
appends a numbered edit to an edit log, then updates its memory. On startup it
loads the FSImage (a snapshot) and replays the edits made after it.

**Checkpoint.** The Secondary Namenode merges the log 60 seconds after the last
checkpoint, or sooner if 100 edits are waiting:

1. It asks the Namenode to start a new edit log segment.
2. It fetches the FSImage and the finished edits.
3. It merges them in its own process.
4. It sends the new FSImage back. The Namenode checks it, swaps it in, and
   deletes the merged edits. Edits made meanwhile are safe in the new segment.

The Secondary Namenode is not a standby and cannot take over from the Namenode.

Everything is stored under `data/`: chunks in `data/datanode0` and
`data/datanode1`, metadata in `data/namenode`, a copy of the latest checkpoint
in `data/secondary`, and logs in `data/logs`.

### Restoring lost metadata

If `data/namenode` is lost, stop the system, empty that folder, copy
`data/secondary/fsimage.json` into it, and start again. Changes made after the
last checkpoint are lost.

## Try breaking it

1. Upload a file of about 10 MB and look at its chunk map.
2. Type `stop 0`. datanode0 goes offline and the download still works.
3. Upload another file. It is marked under-replicated.
4. Type `start 0`. The missing copies are rebuilt within a few seconds.
5. Open a `blk_...` file in `data/datanode1` in a text editor, change something,
   and save. Click **Verify**: the damage is reported, then repaired.
6. Upload or delete something, then look at **Metadata checkpoint**. Click
   **Checkpoint now** and the waiting edits move into the FSImage.
7. Type `stop secondary`. Uploads still work, but the edit log keeps growing
   until you type `start secondary`.

## Tests

```
pip install pytest
python -m pytest
```

The tests start real nodes on separate ports, kill them, damage chunks, and wipe
a node's disk, then check that every file still comes back byte for byte.

## Limits

- The Namenode is a single point of failure, as in basic HDFS. If it stops,
  files are unavailable until it restarts, but nothing is lost.
- There is no login, so the servers only accept connections from this laptop.
