"""Failed-upload hold: a file whose identical content OWUI has already failed to
process must not be re-uploaded every cycle.

Incident 2026-12-07 → 12-15 (dhst-chat): OWUI accepts POST /files/ with 200 and
processes asynchronously, so a document that always fails extraction (a PDF
over the extractor timeout, a scan with OCR off) looked like a successful upload
to oikb. Once the 900 s in-flight window of the idempotency guard expired,
/sync/diff reported it "added" again and oikb re-uploaded it — 688 times per
file in a week, each attempt burning ~10 CPU-minutes in docling.
"""

from __future__ import annotations

import time

import httpx
import respx

from oikb.client import OikbClient
from oikb.connectors import ManifestEntry
from oikb.sync import _hold_failed, run_sync

_KB = "kb-123"
_URL = "http://owui"


_ME = "user-oikb"


def _failed(name: str, file_hash: str, status: str = "failed",
            user_id: str = _ME, age_s: float = 60) -> dict:
    return {
        "id": f"id-{name}-{file_hash}-{status}",
        "user_id": user_id,
        "updated_at": int(time.time() - age_s),
        "filename": name,
        "meta": {"name": name, "file_hash": file_hash},
        "data": {"status": status, "error": "Error loading document: 502"},
    }


# ── client.failed_upload_counts ─────────────────────────────────


def _mock_me():
    respx.get(f"{_URL}/api/v1/auths/").mock(
        return_value=httpx.Response(200, json={"id": _ME, "role": "user"})
    )


@respx.mock
def test_failed_upload_counts_by_name_and_hash():
    _mock_me()
    route = respx.get(f"{_URL}/api/v1/files/search").mock(
        return_value=httpx.Response(200, json=[
            _failed("big.pdf", "h1"),
            _failed("big.pdf", "h1"),
            _failed("big.pdf", "h0"),                       # older content
            _failed("big.pdf", "h1", status="completed"),   # not a failure
        ])
    )
    counts = OikbClient(_URL, "tok").failed_upload_counts(["big.pdf"])

    assert counts == {("big.pdf", "h1"): 2, ("big.pdf", "h0"): 1}
    params = route.calls.last.request.url.params
    assert params["filename"] == "big.pdf"
    assert params["content"] == "false"


@respx.mock
def test_failed_upload_counts_ignores_other_names_matched_by_glob():
    _mock_me()
    # OWUI's search is a glob/LIKE — '?' or '*' in a name can match neighbours.
    respx.get(f"{_URL}/api/v1/files/search").mock(
        return_value=httpx.Response(200, json=[_failed("a1.pdf", "h")])
    )
    assert OikbClient(_URL, "tok").failed_upload_counts(["a?.pdf"]) == {}


@respx.mock
def test_failed_upload_counts_treats_404_as_no_history():
    _mock_me()
    respx.get(f"{_URL}/api/v1/files/search").mock(
        return_value=httpx.Response(404, json={"detail": "No files found"})
    )
    assert OikbClient(_URL, "tok").failed_upload_counts(["new.pdf"]) == {}


@respx.mock
def test_failed_upload_counts_ignores_other_users_records():
    # With an admin key + BYPASS_ADMIN_ACCESS_CONTROL the search spans all
    # users; someone else's failed upload must not hold oikb's file.
    _mock_me()
    respx.get(f"{_URL}/api/v1/files/search").mock(
        return_value=httpx.Response(200, json=[_failed("a.pdf", "h", user_id="mallory")] * 5)
    )
    assert OikbClient(_URL, "tok").failed_upload_counts(["a.pdf"]) == {}


@respx.mock
def test_failed_upload_counts_ignores_failures_outside_window():
    # Old failures expire so a transient outage cannot hold a file forever.
    _mock_me()
    respx.get(f"{_URL}/api/v1/files/search").mock(
        return_value=httpx.Response(200, json=[
            _failed("a.pdf", "h", age_s=10),
            _failed("a.pdf", "h", age_s=90_000),
        ])
    )
    counts = OikbClient(_URL, "tok").failed_upload_counts(["a.pdf"], window_s=86_400)
    assert counts == {("a.pdf", "h"): 1}


# ── _hold_failed ────────────────────────────────────────────────


def test_hold_failed_holds_only_at_threshold_and_same_hash():
    checksums = {("", "big.pdf"): "h1", ("", "flaky.pdf"): "h2", ("", "new.pdf"): "h3"}
    entries = [
        {"filename": "big.pdf", "path": ""},
        {"filename": "flaky.pdf", "path": ""},
        {"filename": "new.pdf", "path": ""},
    ]
    counts = {("big.pdf", "h1"): 3, ("flaky.pdf", "h2"): 2, ("new.pdf", "OLD"): 9}

    kept, held = _hold_failed(entries, checksums, counts, threshold=3)

    assert [e["filename"] for e in kept] == ["flaky.pdf", "new.pdf"]
    assert held == ["big.pdf"]


# ── run_sync end to end ─────────────────────────────────────────


class _FakeConnector:
    def __init__(self, entries: list[ManifestEntry]):
        self._entries = entries
        self.reads: list[str] = []

    def build_manifest(self) -> list[ManifestEntry]:
        return self._entries

    def read_file(self, path: str, filename: str) -> bytes:
        self.reads.append(filename)
        return b"%PDF"

    def close(self) -> None:
        pass


def _mock_owui(diff: dict, search_hits: list[dict]):
    respx.post(f"{_URL}/api/v1/knowledge/{_KB}/sync/diff").mock(
        return_value=httpx.Response(200, json=diff)
    )
    respx.get(f"{_URL}/api/v1/files/").mock(
        return_value=httpx.Response(200, json={"items": [], "total": 0})
    )
    _mock_me()
    respx.get(f"{_URL}/api/v1/files/search").mock(
        return_value=httpx.Response(200, json=search_hits)
    )
    cleanup = respx.post(f"{_URL}/api/v1/knowledge/{_KB}/sync/cleanup").mock(
        return_value=httpx.Response(200, json={})
    )
    upload = respx.post(f"{_URL}/api/v1/files/").mock(
        return_value=httpx.Response(200, json={"id": "new"})
    )
    return cleanup, upload


@respx.mock
def test_run_sync_does_not_reupload_a_repeatedly_failed_file():
    cleanup, upload = _mock_owui(
        diff={"added": [{"filename": "big.pdf", "path": ""}]},
        search_hits=[_failed("big.pdf", "h1")] * 3,
    )
    conn = _FakeConnector([ManifestEntry("big.pdf", "", "h1", 6_000_000)])

    result = run_sync(OikbClient(_URL, "tok"), conn, _KB, quiet=True)

    assert not upload.called
    assert conn.reads == []
    assert result.held == ["big.pdf"]
    assert "1 held" in result.summary()


@respx.mock
def test_run_sync_retries_once_content_changed():
    _, upload = _mock_owui(
        diff={"added": [{"filename": "big.pdf", "path": ""}]},
        search_hits=[_failed("big.pdf", "OLD")] * 5,
    )
    conn = _FakeConnector([ManifestEntry("big.pdf", "", "NEW", 6_000_000)])

    result = run_sync(OikbClient(_URL, "tok"), conn, _KB, quiet=True)

    assert upload.called
    assert result.added == 1
    assert result.held == []


@respx.mock
def test_run_sync_held_modified_file_keeps_its_working_predecessor():
    # A new version that keeps failing must not cost the KB the old version:
    # the stale file is only cleaned up when its replacement is uploaded.
    cleanup, upload = _mock_owui(
        diff={"modified": [{"filename": "big.pdf", "path": "", "stale_file_id": "old-id"}]},
        search_hits=[_failed("big.pdf", "h2")] * 3,
    )
    conn = _FakeConnector([ManifestEntry("big.pdf", "", "h2", 6_000_000)])

    result = run_sync(OikbClient(_URL, "tok"), conn, _KB, quiet=True)

    assert not cleanup.called
    assert not upload.called
    assert result.held == ["big.pdf"]


@respx.mock
def test_run_sync_lookup_failure_never_blocks_sync():
    respx.post(f"{_URL}/api/v1/knowledge/{_KB}/sync/diff").mock(
        return_value=httpx.Response(200, json={"added": [{"filename": "a.pdf", "path": ""}]})
    )
    respx.get(f"{_URL}/api/v1/files/").mock(
        return_value=httpx.Response(200, json={"items": []})
    )
    respx.get(f"{_URL}/api/v1/files/search").mock(return_value=httpx.Response(500))
    upload = respx.post(f"{_URL}/api/v1/files/").mock(
        return_value=httpx.Response(200, json={"id": "x"})
    )
    conn = _FakeConnector([ManifestEntry("a.pdf", "", "h", 10)])

    result = run_sync(OikbClient(_URL, "tok"), conn, _KB, quiet=True)

    assert upload.called
    assert result.added == 1


def _held_message(caplog, **kwargs) -> str:
    _mock_owui(
        diff={"added": [{"filename": "big.pdf", "path": ""}]},
        search_hits=[_failed("big.pdf", "h1")] * 3,
    )
    conn = _FakeConnector([ManifestEntry("big.pdf", "", "h1", 6_000_000)])
    with caplog.at_level("WARNING", logger="oikb.sync"):
        run_sync(OikbClient(_URL, "tok"), conn, _KB, quiet=True, **kwargs)
    msgs = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Holding")]
    assert len(msgs) == 1
    return msgs[0]


@respx.mock
def test_holding_warning_names_the_source(caplog):
    msg = _held_message(caplog, source_name="SO26M1-RB")
    assert msg.startswith("Holding [SO26M1-RB] big.pdf: OWUI failed to process")


@respx.mock
def test_holding_warning_without_source_name_uses_placeholder(caplog):
    msg = _held_message(caplog)
    assert msg.startswith("Holding [?] big.pdf: OWUI failed to process")
