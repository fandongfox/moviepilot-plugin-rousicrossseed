"""Offline smoke test. Requires fast-bencode and the patched plugin tree."""
import hashlib
import importlib.util
import json
import logging
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

from bencode import bencode


def module(name, **values):
    obj = ModuleType(name)
    vars(obj).update(values)
    return obj


source = Path(__file__).parent / "plugins.v2/rousicrossseed/__init__.py"
spec = importlib.util.spec_from_file_location("rousicrossseed", source)
plugin = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {
    "app.log": module("app.log", logger=logging.getLogger("test")),
    "app.plugins": module("app.plugins", _PluginBase=object),
    "app.schemas": module("app.schemas", NotificationType=object),
    "apscheduler.triggers.cron": module("apscheduler.triggers.cron", CronTrigger=object),
    "requests": module("requests"),
}):
    spec.loader.exec_module(plugin)


def torrent(source_tag):
    info = {b"name": "示例.bin".encode(), b"private": 1, b"piece length": 16384,
            b"pieces": hashlib.sha1(b"demo").digest(), b"length": 4}
    if source_tag:
        info[b"source"] = source_tag.encode()
    return hashlib.sha1(bencode(info)).hexdigest(), bencode({b"info": info})


other, original = torrent("Example tracker")
site, target = torrent(plugin.ROUSI_SOURCE_TAG)
plain, untagged = torrent("")
assert other != site != plain
assert set(plugin._torrent_info_hash_variants(original, other)) == {site, plain}
assert not plugin._torrent_info_hash_variants(original, site)
assert not plugin._torrent_info_hash_variants(b"bad input", other)


class QB:
    def __init__(self):
        self.qbc = self
        self.tasks = [dict(hash=other, save_path="/data", state="uploading", category="demo")]
        self.added = []
        self.exports = 0

    def get_completed_torrents(self):
        return self.tasks

    def get_torrents(self, *, ids):
        return [row for row in self.tasks if row["hash"] in ids], False

    def torrents_export(self, *, torrent_hash):
        assert torrent_hash == other
        self.exports += 1
        return original

    def add_torrent(self, *, content, download_dir, tag, category, is_skip_checking):
        assert download_dir == "/data" and category == "demo" and not is_skip_checking
        assert plugin.MANDATORY_TAG in tag
        self.added.append(content)
        return True, [site]


class TR:
    trc = object()

    def __init__(self):
        self.added = []

    def get_completed_torrents(self):
        return [SimpleNamespace(hash_string=other, download_dir="/media", total_size=4, labels=["done"])]

    def add_torrent(self, *, content, download_dir, labels):
        assert download_dir == "/media" and labels == [plugin.MANDATORY_TAG, "done"]
        self.added.append(content)
        return object()


def run(client, expected_hash, content, *, detail_url=True, state=None):
    if state is None:
        state = {}
    calls = []
    link = plugin.ROUSI_BASE + "/api/compat/moviepilot/v1/torrents/42/download?capability=test"

    def request(method, url, headers=None, params=None, **kwargs):
        assert method == "GET"
        calls.append(url)
        if url == link:
            assert not headers
            return plugin._HttpResult(200, content, "")
        assert headers["Authorization"] == "Bearer pgk_fixture"
        if url == plugin.ROUSI_BASE + plugin.ROUSI_MATCH_API:
            values = params["hashes"].split(",")
            assert 1 <= len(values) <= 100
            assert all(plugin._HEX40.fullmatch(value) for value in values)
            hits = [dict(id=42, via="info_hash", client_hash=h, info_hash=h)
                    for h in values if h == expected_hash]
            body = dict(code=0, message="success", matched=hits)
        else:
            assert url == plugin.ROUSI_BASE + "/api/v1/torrents/42"
            body = dict(code=0, message="success", data=dict(info_hash=expected_hash,
                                                              download_url=link if detail_url else ""))
        return plugin._HttpResult(200, b"", json.dumps(body))

    p = plugin.RousiCrossSeed()
    p._api_key, p._notify = "pgk_fixture", False
    p.get_data, p.save_data = state.get, state.__setitem__
    helper = SimpleNamespace(get_services=lambda: {"test": SimpleNamespace(instance=client)})
    with patch.dict(sys.modules, {"app.application.downloader": module(
            "app.application.downloader", DownloaderHelper=lambda: helper)}), patch.object(plugin, "_curl", request):
        p._auto_seed(force=True)
    return state["last_run"], calls


with patch.dict(os.environ, {"ROUSI_TORRENT_DIR": ""}):
    q = QB()
    stats, calls = run(q, site, target)
    assert stats["matched"] == stats["added"] == 1 and q.added == [target] and len(calls) == 4
    print("PASS qB export, source replacement, lookup, detail, signed download and add")
    q = QB()
    assert run(q, plain, untagged)[0]["added"] == 1 and q.added == [untagged]
    q = QB()
    stats, calls = run(q, other, original)
    assert stats["added"] == 0 and not q.added and len(calls) == 1 and not q.exports
    q = QB()
    q.tasks.append(dict(hash=site, save_path="/data"))
    assert run(q, site, target)[0]["added"] == 0 and not q.added
    q = QB()
    q.get_torrents = lambda **kw: ([{"hash": site, "state": "checkingDL"}], False)
    stats, calls = run(q, site, target)
    assert stats["already"] == 1 and not q.added and len(calls) == 2
    print("PASS untagged target and duplicate prevention")
    q = QB()
    assert run(q, site, original)[0]["failed"] == 1 and not q.added
    assert run(q, site, target, detail_url=False)[0]["failed"] == 1 and not q.added
    q.tasks[0]["save_path"] = ""
    assert run(q, site, target)[0]["skipped"] == 1 and not q.added
    q.tasks[0].update(size=2, total_size=4)
    assert not run(q, site, target)[1]
    print("PASS mismatched download, missing capability and missing save path")
    q = QB()
    state = {"pending": [{"data": "legacy", "client": "MP-test"}]}
    assert run(q, site, target, state=state, detail_url=False)[0]["failed"] == 1
    assert state["pending"] == [{"key": "MP-test:rousi:42", "source_hash": other, "client": "MP-test"}]
    stats, calls = run(q, site, target, state=state)
    assert stats["added"] == 1 and len(calls) == 4 and not state["pending"]
    print("PASS retry rechecks the source and requests a new download capability")
    with TemporaryDirectory() as folder:
        os.environ["ROUSI_TORRENT_DIR"] = folder
        t = TR()
        mounted = Path(folder) / ("demo." + other[:16] + ".torrent")
        mounted.write_bytes(original)
        assert run(t, site, target)[0]["added"] == 1 and t.added == [target]
        mounted.write_bytes(untagged)
        assert run(t, site, target)[0]["added"] == 0 and len(t.added) == 1
    print("PASS Transmission read-only source, labels and mismatched source rejection")
