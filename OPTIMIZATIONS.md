# Optimizations in this fork

Fork of https://github.com/Afeng-ovo/muse-vx-ilink (MIT). Upstream
README, SKILL.md and SECURITY.md are kept as-is except for the fork
note at the top of README.md. Only the changes below differ from
upstream, plus the regression test and CI in this repo.

All changes were found by running the bridge and inspecting the
crash / slow paths — no protocol behaviour was changed.

## 1. Fix: missing `load_contacts` / `save_contacts` (crash)

Upstream `bridge/ilink.py` calls `load_contacts()` and
`save_contacts()` from bind, poll, send, typing, health and
smoke-test paths, but never defines either function, so every such
call raised `NameError` and binding crashed before the welcome
messages were sent. Polling and replying would crash the same way.

Fix, following the existing `load_seen` / `save_seen` pattern in
the same file:

- `load_contacts()`: missing file returns `{}`; a corrupt file
  warns on stderr (like `load_session`) and returns `{}` instead
  of crashing.
- `save_contacts()`: refuses to overwrite a present-but-corrupt
  contacts file at *any* call site. Upstream poll guarded only its
  own save; typing / proactive / health paths could still clobber
  a corrupt file and lose every cached context token. The corrupt
  file is left in place for inspection; tokens refresh on the
  next inbound message.

Covered by `bridge/tests/test_contacts.py` (fresh load, round-trip,
corrupt load, corrupt file preserved on save).

## 2. Speed: stalled media no longer blocks the queue

`download_media_item()` retried a download for up to ~4 minutes
(60s per attempt, 2s-step backoff), past the hook driver's 120s
cap, so one bad image/video delayed every queued text reply.

- Per-attempt timeout 60s -> 30s, backoff 2s-step -> 1s-step.
- Size cap and retry behaviour unchanged; a failed download still
  records `media_error` and the message is still queued.

## 3. Speed: warm worker claims follow-ups sooner, stays warm longer

`bridge/examples/muse-hook/ilink-warm-wait.sh` defaults:

- Poll interval 5s -> 2s (`ILINK_WARM_POLL`, still overridable).
- Warm idle window 180s -> 300s (`ILINK_WARM_IDLE`, still
  overridable). Total warm cap (1800s) unchanged.

The hook's long-poll, immediate typing indicator, burst merging,
two-phase commit and idempotent send ledger are upstream behaviour
and were left unchanged — they were already the fast path.

## Verification

```bash
python3 -m py_compile bridge/ilink.py
ILINK_DATA_DIR=$(mktemp -d) python3 bridge/tests/test_contacts.py
python3 bridge/ilink.py health   # after a real login
```

CI (`.github/workflows/ci.yml`) runs the compile + contacts test
on Python 3.10 and 3.12 for every push / pull request.

## What is never in this repo

`data/` (session credential, owner allowlist, contacts cache,
downloaded media), virtualenvs and `*.bak-*` backups are ignored
by `.gitignore`. If you deploy from this fork, your login
credential stays in a local `data/session.json` only — never
commit it.
