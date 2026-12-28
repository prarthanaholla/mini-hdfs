"""Crash safety of the FSImage and edit log, without starting any nodes."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from metadata import MetadataStore  # noqa: E402
from secondary_namenode import merge  # noqa: E402


def add(name):
    chunk = {"id": f"blk_{name}", "size": 1, "sha256": "", "nodes": ["datanode0"]}
    return {"op": "ADD_FILE", "file": name, "entry": {"size": 1, "chunks": [chunk]}}


def reopen(store):
    store.log.close()
    return MetadataStore(store.dir)


def test_every_kind_of_edit_replays_to_the_same_state(tmp_path):
    store = MetadataStore(tmp_path)
    store.record(add("a"), add("b"), {"op": "ADD_REPLICA", "chunk": "blk_a", "node": "datanode1"})
    store.record({"op": "DROP_REPLICA", "chunk": "blk_a", "node": "datanode0"})
    store.record({"op": "DELETE_FILE", "file": "b"})
    store.record({"op": "DISCARD", "nodes": ["datanode0"], "chunks": ["blk_x"]})
    store.record({"op": "DISCARDED", "node": "datanode0", "chunks": ["blk_b"]})
    live = store.namespace
    merged = json.loads(merge(*store.roll())[0])
    again = reopen(store).namespace
    assert again.files == live.files == merged["files"]
    assert again.garbage == live.garbage == merged["garbage"] == {
        "datanode0": ["blk_x"], "datanode1": ["blk_b"]}
    assert live.files["a"]["chunks"][0]["nodes"] == ["datanode1"]


def test_edit_cut_short_by_a_crash_is_dropped(tmp_path):
    store = MetadataStore(tmp_path)
    store.record(add("a"))
    store.log.write(b'{"txid": 2, "op": "ADD_F')
    store = reopen(store)
    assert list(store.namespace.files) == ["a"]
    store.record(add("b"))
    assert list(reopen(store).namespace.files) == ["a", "b"]


def test_edits_made_during_a_checkpoint_are_kept(tmp_path):
    store = MetadataStore(tmp_path)
    store.record(add("a"))
    merged, _ = merge(*store.roll())
    store.record(add("b"))
    store.install(merged)
    assert store.info()["pending"] == 1
    assert list(reopen(store).namespace.files) == ["a", "b"]


def test_crash_before_old_edits_are_deleted(tmp_path):
    store = MetadataStore(tmp_path)
    store.record(add("a"))
    old = next(tmp_path.glob("edits_*"))
    content = old.read_bytes()
    store.install(merge(*store.roll())[0])
    old.write_bytes(content)            # as if the deletion never happened
    store = reopen(store)
    assert list(store.namespace.files) == ["a"]
    store.record(add("b"))
    store.install(merge(*store.roll())[0])
    assert list(reopen(store).namespace.files) == ["a", "b"]


def test_stale_and_foreign_checkpoints_are_refused(tmp_path):
    store, other = MetadataStore(tmp_path / "1"), MetadataStore(tmp_path / "2")
    for s in (store, other):
        s.record(add("a"))
    merged, _ = merge(*store.roll())
    store.install(merged)
    with pytest.raises(ValueError, match="out of date"):
        store.install(merged)
    with pytest.raises(ValueError, match="different filesystem"):
        store.install(merge(*other.roll())[0])


def test_missing_edits_or_image_stop_startup(tmp_path):
    store = MetadataStore(tmp_path)
    store.record(add("a"))
    store.roll()
    store.record(add("b"))
    store.log.close()
    (tmp_path / "edits_0000000001.log").unlink()
    with pytest.raises(ValueError, match="gap"):
        MetadataStore(tmp_path)
    (tmp_path / "fsimage.json").unlink()
    with pytest.raises(ValueError, match="missing"):
        MetadataStore(tmp_path)


def test_old_metadata_file_is_imported(tmp_path):
    entry = add("a")["entry"]
    (tmp_path / "metadata.json").write_text(json.dumps({"files": {"a": entry}, "garbage": {}}))
    store = MetadataStore(tmp_path)
    assert store.namespace.files == {"a": entry}
    assert reopen(store).namespace.files == {"a": entry}
