"""Secondary Namenode: keeps the Namenode's edit log short.

A checkpoint has four steps:
  1. ask the Namenode to start a new edit log segment
  2. fetch its FSImage and the finished edits
  3. merge them here, so the Namenode stays free to serve clients
  4. send the merged FSImage back; the Namenode then deletes the merged edits

It is not a standby: it cannot take over if the Namenode stops. It does keep a
copy of the latest checkpoint, which can be used to restore lost metadata.
"""

import json
import time

from config import (CHECKPOINT_EDITS, CHECKPOINT_INTERVAL, DATA_DIR,
                    HEARTBEAT_INTERVAL, NAMENODE_ADDR)
from metadata import Namespace, parse_edits
from protocol import connect, read_exact, receive, send, sha256, write_atomic

IMAGE_COPY = DATA_DIR / "secondary" / "fsimage.json"


def log(text):
    print(f"{time.strftime('%H:%M:%S')} [secondary] {text}", flush=True)


def check(reply):
    if reply["status"] != "OK":
        raise ValueError(reply["error"])
    return reply


def poll(error):
    """Tell the Namenode we are alive and learn how long its edit log is."""
    with connect(NAMENODE_ADDR) as stream:
        send(stream, op="CHECKPOINT_POLL", error=error)
        return check(receive(stream))


def due(info):
    return info["pending"] > 0 and (
        info["requested"] or info["pending"] >= CHECKPOINT_EDITS
        or time.time() - info["image_time"] >= CHECKPOINT_INTERVAL)


def fetch():
    with connect(NAMENODE_ADDR) as stream:
        send(stream, op="CHECKPOINT_FETCH")
        reply = check(receive(stream))
        image = read_exact(stream, reply["image_size"])
        edits = read_exact(stream, reply["edits_size"])
    if sha256(image + edits) != reply["sha256"]:
        raise ValueError("metadata was damaged in transit")
    return image, edits, reply["txid"]


def merge(image, edits, txid):
    """Apply the edits to the image and return (new image, number applied)."""
    namespace = Namespace(json.loads(image))
    before = namespace.txid
    for edit in parse_edits(edits):
        if edit["txid"] > namespace.txid:
            namespace.apply(edit)
    if namespace.txid != txid:
        raise ValueError(f"edits end at {namespace.txid}, expected {txid}")
    return namespace.to_image(), txid - before


def checkpoint():
    image, edits, txid = fetch()
    if IMAGE_COPY.exists():
        ours = json.loads(IMAGE_COPY.read_bytes())["namespace"]
        if ours != json.loads(image)["namespace"]:
            # The Namenode lost its metadata and started empty. Our copy may be
            # the only one left, so never overwrite it.
            raise ValueError(f"the Namenode has a different filesystem; keeping {IMAGE_COPY}")
    merged, count = merge(image, edits, txid)
    with connect(NAMENODE_ADDR) as stream:
        send(stream, op="CHECKPOINT_INSTALL", size=len(merged), sha256=sha256(merged))
        stream.write(merged)
        stream.flush()
        check(receive(stream))
    write_atomic(IMAGE_COPY, merged)
    log(f"Checkpoint done: merged {count} edits, FSImage is now at edit {txid}")


def main():
    IMAGE_COPY.parent.mkdir(parents=True, exist_ok=True)
    log("Started")
    error = None
    while True:
        previous = error
        try:
            if due(poll(error)):
                checkpoint()
                error = None
        except (OSError, ValueError, KeyError) as e:
            error = str(e)
            if error != previous:
                log(f"Checkpoint problem, will keep trying: {error}")
        time.sleep(HEARTBEAT_INTERVAL)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
