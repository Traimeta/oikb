> **⚠ SUPERSEDED — do not follow as current procedure.**
> This documents the rag-ingest-owui race condition as it stood *before* OIKB
> took over syncing. OIKB now runs on `dhst-socionauts`. Kept here as the origin
> story for this repo: the problem OIKB was built to solve.
> Filed 2026-09-18 during the consolidation.

---
title: Fix rag-ingest-owui race condition + orphan cleanup
status: open
created: 2026-06-05
host: dhst-socionauts
service: rag-ingest-owui.timer (system-level systemd)
severity: medium  # service degraded but not user-facing breaking
---

# Fix rag-ingest-owui race condition + orphan cleanup

## What's broken

The 5-min sync timer (`/etc/systemd/system/rag-ingest-owui.timer`) was running for 3+ days but the service was **failing to link files** to OWUI Knowledge collections after upload. Every cycle uploaded the same files anew → 200+ orphan file rows on dhst-chat by 2026-06-05 15:55 CEST.

Root cause: **race between OWUI's async extraction and sync.py's link attempt**.

1. sync.py POSTs `/api/v1/files/?knowledge_id=...` — upload returns 200 with a file id, but extraction+embedding runs in a background task.
2. sync.py immediately POSTs `/api/v1/knowledge/<id>/file/add` — OWUI checks `file.data.status` and `file.data.content`. While extraction is still running, both are empty/failed.
3. `/file/add` returns `400: "The content provided is empty. Please ensure that there is text or data present before proceeding."`
4. sync.py retries with backoff `[0, 2, 5]s` (~7s total). Big PDFs (1MB+) take 30-120s to extract. So retries always fail.
5. Next 5-min cycle: state.json shows `{kron: {}, stoeffer: {}}` (empty), so sync.py thinks files are new and re-uploads. Repeat for 12+ hours.

Amplifier: **state.json never gets persisted with successful syncs**, so the system can never recognize "this file was already uploaded".

## Current state (2026-06-05 15:55)

- Timer: **STOPPED** (`sudo systemctl stop rag-ingest-owui.timer`). Still **enabled** for next boot — operator decides when to re-enable.
- Files in OWUI sqlite:
  - 4 properly linked (yesterday 12:34 — pre-existing good sync):
    - kron-teaching: Krüger, Marlok
    - stoeffer-teaching: Behrendt, Behringer
  - **212 orphans status='completed'** with real extracted content (linkable, just never linked)
  - **18 orphans status='failed'** (likely file_max_size exceeded for very large PDFs, e.g. Myers 63MB)
  - **2 pending** (in flight when timer was stopped)
- kron's NC `Teaching-Materials/` has 7 PDFs; KB has 2 linked. Missing: 2026 VL, Boeger 2022, Boeger_Luedmann, Lohaus_Vierhaus, Myers.
- stoeffer's NC `Teaching-Materials/` has 2 PDFs; KB has 2 linked. **Stoeffer is fine.**

## Fix plan (3 stages)

### Stage 1 — Retroactive link of kron's missing files (no re-upload needed)

The 5 missing files exist as completed orphans. Pick the newest completed orphan per filename, INSERT into `knowledge_file`, update state.json. ~5 SQL inserts.

```sql
-- For each of kron's 5 missing files, find newest completed orphan:
SELECT id, filename, created_at FROM file
WHERE filename = ? -- e.g. 'Krüger - 2017 - ....pdf'
  AND json_extract(data, '$.status') = 'completed'
  AND length(json_extract(data, '$.content')) > 1000
ORDER BY created_at DESC LIMIT 1;

-- Then link to kron-teaching (knowledge_id = 782c9a63-e20b-4263-ace1-783a1c80610a):
INSERT INTO knowledge_file (id, user_id, knowledge_id, file_id, created_at, updated_at)
VALUES (
  '<uuid4>',                                          -- new row id
  'a6804482-1d98-4a9d-bda9-4f021561ce73',             -- kron's user_id
  '782c9a63-e20b-4263-ace1-783a1c80610a',             -- kron-teaching kb id
  '<file_id_from_query_above>',                       -- the orphan file
  strftime('%s','now'),
  strftime('%s','now')
);
```

After the 5 inserts, update `/opt/dhst-pl/lib/rag-ingest-owui/state.json`:
```json
{
  "kron": {
    "2026 VL Entwicklungspsychologie_Sem2a_SoSe2026_2.pdf": "<file_hash>",
    "Boeger_2022_Entwicklungspsychologie_Lebensspanne_9783170403512.pdf": "<file_hash>",
    "Boeger_Luedmann_2023_Entwicklungspsychologie_f_Erziehungswissenschaften_978-3-662-62017-5.pdf": "<file_hash>",
    "Krüger - 2017 - Die psychodramatische Selbstsupervision 7112.pdf": "<file_hash>",
    "Lohaus_Vierhaus_Lemola_Entwicklungspsychologie_Kind_Jugend_2024_978-3-662-69370-4.pdf": "<file_hash>",
    "Marlok und Török und Martos und László - 2016 - Wirksamkeitsuntersuchung zur Selbstsupervision mit R.pdf": "<file_hash>",
    "Myers_DeWall_Psychologie_2023_978-3-662-66765-1.pdf": "<file_hash>"
  },
  "stoeffer": {
    "Behrendt - 2006 - Wirkung und Wirkfaktoren von psychodramatischem Coaching—Eine experimentelle Evalu.pdf": "<file_hash>",
    "Behringer - 2017 - Das Innere Arbeitsmodell von Bindung bei Erwachsenen.pdf": "<file_hash>"
  }
}
```

(File hashes from `file.meta.file_hash` for the chosen file_id per filename — sync.py uses this to detect "already uploaded".)

### Stage 2 — sync.py polling fix

Add status polling before link attempt. Replace the current backoff with:

```python
def wait_for_extraction(file_id: str, max_seconds: int = 300) -> bool:
    """Poll GET /api/v1/files/{file_id} until status=='completed' or timeout."""
    deadline = time.monotonic() + max_seconds
    while time.monotonic() < deadline:
        r = session.get(f"{owui_url}/api/v1/files/{file_id}")
        if r.ok:
            d = r.json()
            status = (d.get('data') or {}).get('status')
            if status == 'completed':
                return True
            if status == 'failed':
                logger.warning(f"file_id={file_id} status=failed; giving up")
                return False
        time.sleep(min(10, max(2, (deadline - time.monotonic()) / 30)))  # 2-10s adaptive
    return False
```

Wire into the upload→link flow: upload → wait_for_extraction → link. If extraction fails, do NOT link (and log so operator can investigate). State.json should persist file_hash only on successful link.

### Stage 3 — Orphan cleanup

Delete ~200 duplicate orphan file rows + their files on disk + their Chroma collections.

```sql
-- Find orphans: file rows not present in knowledge_file table:
SELECT f.id, f.filename, json_extract(f.meta, '$.collection_name') AS coll
FROM file f
WHERE f.id NOT IN (SELECT file_id FROM knowledge_file)
  AND f.created_at > strftime('%s','now','-3 days');

-- For each: DELETE FROM file; delete /app/backend/data/uploads/<id>_<filename>; delete Chroma collection 'file-<file_id>'
```

Suggested approach: write `cleanup-orphans.py` that:
- Lists candidate orphans (with safety: only files NOT in any knowledge_file row)
- Asks for `--dry-run` vs `--commit`
- Deletes SQLite rows, files on disk, Chroma collections in one pass

### Stage 4 — Handle file_max_size failures

The 18 status='failed' files are mostly the very large PDFs (Myers 63MB).

Check current `RAG_FILE_MAX_SIZE` env var on OWUI. Default is often 10MB. Bump to 100MB OR have sync.py skip files >50MB and warn the operator.

## Re-enable plan

After Stages 1+2 are done:

```bash
sudo systemctl start rag-ingest-owui.timer
sudo systemctl status rag-ingest-owui.timer  # should show "Active: active (waiting)"
journalctl -u rag-ingest-owui.service -f      # tail next firing
```

Verify the first cycle: should log "User=kron files=7 — all up to date" (no uploads) and "User=stoeffer files=2 — all up to date".

## Files / commands referenced

- Timer/service: `/etc/systemd/system/rag-ingest-owui.{timer,service}` (system-level)
- Sidecar code + state: `/opt/dhst-pl/lib/rag-ingest-owui/{sync.py,state.json,config.yml,secrets.env}`
- OWUI sqlite: `dhbw-open-webui:/app/backend/data/webui.db`
- OWUI uploads dir: `dhbw-open-webui:/app/backend/data/uploads/`
- OWUI Chroma data: `dhbw-open-webui:/app/backend/data/vector_db/` (Chroma collections per file_id)

## Cross-references

- `[[owui_two_layer_visibility]]` — Knowledge access model (KB → access_grant)
- `[[dhst_chat_lightrag_personas_lifecycle]]` — base model strategy that depends on this RAG layer
- `[[rootless_podman_compose_three_failure_surfaces]]` — orthogonal but adjacent (different failure pattern)

## Decision log

- 2026-06-05 15:55 CEST — operator chose option (B): stop timer + write runbook, no DB writes tonight. Stages 1-4 deferred to next session.
