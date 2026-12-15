"""HTTP client wrapping the Open WebUI Knowledge Base sync API."""

from __future__ import annotations

import json
import time
from typing import Any, Iterable

import httpx


class OikbClient:
    """Stateless HTTP client for the Open WebUI KB API.

    All methods are synchronous — httpx handles connection pooling internally.
    """

    def __init__(self, base_url: str, token: str, timeout: float = 120.0):
        self._base_url = base_url.rstrip("/")
        self._http = httpx.Client(
            base_url=f"{self._base_url}/api/v1",
            headers={"Authorization": f"Bearer {token}"},
            timeout=timeout,
        )

    def __enter__(self) -> OikbClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    # ── Sync API ────────────────────────────────────────────────

    def sync_diff(
        self,
        kb_id: str,
        manifest: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """POST /knowledge/{id}/sync/diff — compute diff from manifest."""
        resp = self._http.post(
            f"/knowledge/{kb_id}/sync/diff",
            json={"manifest": manifest},
        )
        resp.raise_for_status()
        return resp.json()

    def sync_cleanup(
        self,
        kb_id: str,
        file_ids: list[str],
        dir_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        """POST /knowledge/{id}/sync/cleanup — remove stale files and dirs."""
        payload: dict[str, Any] = {"file_ids": file_ids}
        if dir_ids:
            payload["dir_ids"] = dir_ids
        resp = self._http.post(
            f"/knowledge/{kb_id}/sync/cleanup",
            json=payload,
        )
        resp.raise_for_status()
        return resp.json()

    # ── File upload ─────────────────────────────────────────────

    def upload_file(
        self,
        file_content: bytes,
        filename: str,
        kb_id: str,
        file_hash: str,
        directory_id: str | None = None,
    ) -> dict[str, Any]:
        """POST /files/ — upload a single file to the KB."""

        metadata: dict[str, Any] = {
            "knowledge_id": kb_id,
            "file_hash": file_hash,
        }
        if directory_id:
            metadata["directory_id"] = directory_id

        resp = self._http.post(
            "/files/",
            files={"file": (filename, file_content)},
            data={"metadata": json.dumps(metadata)},
        )
        resp.raise_for_status()
        return resp.json()

    # ── Directory management ────────────────────────────────────

    def create_directory(
        self,
        kb_id: str,
        name: str,
        parent_id: str | None = None,
    ) -> dict[str, Any]:
        """POST /knowledge/{id}/dirs/create — create a directory."""
        payload: dict[str, Any] = {"name": name}
        if parent_id:
            payload["parent_id"] = parent_id
        resp = self._http.post(
            f"/knowledge/{kb_id}/dirs/create",
            json=payload,
        )
        resp.raise_for_status()
        return resp.json()

    # ── KB management ───────────────────────────────────────────

    def reset_kb(
        self,
        kb_id: str,
        include_directories: bool = True,
    ) -> dict[str, Any]:
        """POST /knowledge/{id}/reset — reset the KB."""
        resp = self._http.post(
            f"/knowledge/{kb_id}/reset",
            params={"include_directories": include_directories},
        )
        resp.raise_for_status()
        return resp.json()

    def get_kb(self, kb_id: str) -> dict[str, Any]:
        """GET /knowledge/{id} — get KB info."""
        resp = self._http.get(f"/knowledge/{kb_id}")
        resp.raise_for_status()
        return resp.json()

    def list_kb_files(self, kb_id: str) -> list[dict[str, Any]]:
        """GET /knowledge/{id}/files — list files in a KB."""
        resp = self._http.get(f"/knowledge/{kb_id}")
        resp.raise_for_status()
        data = resp.json()
        return data.get("files", [])

    def _own_user_id(self) -> str:
        """The OWUI user id behind this token (cached)."""
        if not getattr(self, "_user_id", None):
            resp = self._http.get("/auths/")
            resp.raise_for_status()
            self._user_id = str(resp.json()["id"])
        return self._user_id

    def failed_upload_counts(
        self, filenames: Iterable[str], window_s: float = 86_400.0
    ) -> dict[tuple[str, str], int]:
        """Count OWUI files whose processing FAILED, keyed by (name, file_hash).

        OWUI accepts ``POST /files/`` with 200 and extracts asynchronously, so a
        failure (extractor timeout, empty content) never reaches the uploader;
        it is only visible afterwards as ``data.status == "failed"`` on the file
        record. One ``/files/search`` call per name; the search is a glob, so
        results are filtered to the exact name. 404 means "no such file".

        Only this token's OWUI user's records count (an admin key with
        BYPASS_ADMIN_ACCESS_CONTROL searches every user's files, and another
        user's failures must not suppress our sync), and only failures newer
        than ``window_s``, so a transient outage cannot hold a file forever.
        """
        me = self._own_user_id()
        cutoff = time.time() - window_s
        counts: dict[tuple[str, str], int] = {}
        for name in set(filenames):
            resp = self._http.get(
                "/files/search",
                params={"filename": name, "content": "false", "limit": 1000},
            )
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            for f in resp.json() or []:
                meta = f.get("meta") or {}
                data = f.get("data") or {}
                if meta.get("name") != name or data.get("status") != "failed":
                    continue
                if str(f.get("user_id")) != me:
                    continue
                if (f.get("updated_at") or f.get("created_at") or 0) < cutoff:
                    continue
                key = (name, str(meta.get("file_hash") or ""))
                counts[key] = counts.get(key, 0) + 1
        return counts

    def present_filenames(self, kb_id: str, window_s: float = 900.0) -> set[str]:
        """Filenames already in this KB, or uploaded-but-not-yet-linked (in-flight).

        Guards against duplicate uploads: OWUI's /sync/diff does NOT count a
        still-processing upload as present, so an overlapping sync (a manual run
        during a daemon cycle, or a file that takes longer to embed than the
        sync interval) would re-add it. A filename is considered present if a
        file with that name is linked to this KB, or was created within
        ``window_s`` and is not yet assigned to a collection (pending link).
        """
        resp = self._http.get("/files/")
        resp.raise_for_status()
        data = resp.json()
        items = data.get("items", data) if isinstance(data, dict) else data
        now = time.time()
        names: set[str] = set()
        for f in items or []:
            meta = f.get("meta") or {}
            name = meta.get("name")
            if not name:
                continue
            coll = meta.get("collection_name")
            created = f.get("created_at") or 0
            if coll == kb_id:
                names.add(name)
            elif (coll is None or str(coll).startswith("file-")) and (now - created) <= window_s:
                names.add(name)
        return names
