"""Client: talks to the Namenode. Used by the dashboard and from the command line.

  python client.py upload <path>
  python client.py download <name> [save-as]
  python client.py list
  python client.py verify <name>
  python client.py delete <name>
  python client.py checkpoint
"""

import argparse
import hashlib
import os
import sys
from contextlib import contextmanager

from config import NAMENODE_ADDR
from protocol import connect, receive, send

BUFFER = 256 * 1024


class HdfsError(Exception):
    """An operation failed; the message is suitable for showing to the user."""


@contextmanager
def namenode():
    try:
        with connect(NAMENODE_ADDR, timeout=120) as stream:
            yield stream
    except ConnectionRefusedError:
        raise HdfsError("The Namenode is not running.") from None
    except OSError as e:
        raise HdfsError(f"Lost connection to the Namenode: {e}") from e


def reply_from(stream):
    reply = receive(stream)
    if reply["status"] == "ERROR":
        raise HdfsError(reply["error"])
    return reply


def request(op, **fields):
    with namenode() as stream:
        send(stream, op=op, **fields)
        return reply_from(stream)


def status():
    return request("STATUS")


def delete(name):
    return request("DELETE", file=name)


def verify(name):
    return request("VERIFY", file=name)


def request_checkpoint():
    """Ask for the edit log to be merged now instead of at the next interval."""
    return request("CHECKPOINT_REQUEST")


def upload(name, source, size):
    """Send `size` bytes from the open file `source`, followed by their checksum."""
    with namenode() as stream:
        send(stream, op="UPLOAD", file=name, size=size)
        reply_from(stream)
        digest, remaining = hashlib.sha256(), size
        while remaining:
            data = source.read(min(BUFFER, remaining))
            if not data:
                raise HdfsError("The file became shorter while it was being read.")
            digest.update(data)
            stream.write(data)
            remaining -= len(data)
        send(stream, sha256=digest.hexdigest())
        return reply_from(stream)


def download(name, target):
    """Rebuild a file into the open file `target`; raise unless it is byte-perfect."""
    with namenode() as stream:
        send(stream, op="DOWNLOAD", file=name)
        info = reply_from(stream)
        digest, remaining = hashlib.sha256(), info["size"]
        while remaining:
            data = stream.read(min(BUFFER, remaining))
            if not data:
                raise HdfsError("Download stopped early: a chunk became unavailable.")
            digest.update(data)
            target.write(data)
            remaining -= len(data)
    if digest.hexdigest() != info["sha256"]:
        raise HdfsError("Downloaded file failed its integrity check.")
    return info


def main():
    parser = argparse.ArgumentParser(description="Mini HDFS client")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("upload").add_argument("path")
    p = commands.add_parser("download")
    p.add_argument("name")
    p.add_argument("save_as", nargs="?")
    commands.add_parser("list")
    commands.add_parser("checkpoint")
    commands.add_parser("verify").add_argument("name")
    commands.add_parser("delete").add_argument("name")
    args = parser.parse_args()

    if args.command == "upload":
        with open(args.path, "rb") as f:
            r = upload(os.path.basename(args.path), f, os.path.getsize(args.path))
        print(f"Uploaded in {r['chunks']} chunks, sha256 {r['sha256']}")
    elif args.command == "download":
        path = args.save_as or os.path.basename(args.name)
        partial = path + ".part"
        try:
            with open(partial, "wb") as f:
                info = download(args.name, f)
            os.replace(partial, path)
        finally:
            if os.path.exists(partial):
                os.remove(partial)
        print(f"Saved {path}, integrity verified, sha256 {info['sha256']}")
    elif args.command == "list":
        for f in status()["files"]:
            print(f"{f['size']:>12}  {len(f['chunks']):>4} chunks  {f['health']:<17} {f['name']}")
    elif args.command == "verify":
        r = verify(args.name)
        print(f"{r['good']} good replicas, {len(r['problems'])} problems")
        for p in r["problems"]:
            print(f"  chunk {p['chunk']} on {p['node']}: {p['status']}")
    elif args.command == "checkpoint":
        request_checkpoint()
        print("Checkpoint requested")
    elif args.command == "delete":
        delete(args.name)
        print(f"Deleted {args.name}")


if __name__ == "__main__":
    try:
        main()
    except (HdfsError, OSError) as e:
        sys.exit(f"Error: {e}")
