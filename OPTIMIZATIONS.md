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

## 4. Video sends: venv bootstrap fix + video-to-file fallback

A 7 MB / 10 s H.264 video failed to send while text and images
worked:

- The launcher (`ilink-client.py`) decided whether to hop into the
  venv by comparing `realpath(sys.executable)` with
  `realpath(venv/bin/python)`. The venv python is a symlink to the
  base interpreter, so both resolve to the same binary even though
  only the venv invocation gets the venv site-packages. Direct
  launches therefore ran under system python and failed with
  `ModuleNotFoundError: cryptography`. Both the launcher and
  `ilink.py`'s own bootstrap now decide by trying the import
  instead, and re-exec into the venv when it is missing.
- The server then returned HTTP 500 on the video path, and a later
  7 MB upload timed out on read. `cmd_send_media` now retries a
  failed video send once as FILE, under the same `client_id`, so
  the server's client_id dedupe still covers the
  sent-but-unconfirmed window, and the upload/send step of each
  failure is recorded in the audit log and stderr instead of only
  an error type name. A 480p ~1 MB re-encode of the same clip
  then sent on the first attempt.
- Large clips should be re-encoded small before sending: the
  upload is a single POST of the whole ciphertext, so upload time
  grows with file size and the 120s CDN timeout is the practical
  limit on a flaky link.

Covered by `bridge/tests/test_video_fallback.py` (mocked upload:
video fails with HTTP 500, file fallback succeeds; a direct file
send makes exactly one attempt).

## 5. Inbound media: deferred download retry (poll no longer blocks on one slow image)

A timetable screenshot sent in WeChat repeatedly failed to
download: poll downloaded every image synchronously before
queueing, up to ~130s for one stalled image, past the hook's
120s cap, so poll was killed, the batch was re-fetched and the
download restarted from scratch, and the worker only ever saw
`media_error="download failed"` with no way to retry — the
download info was dropped with the batch.

- Poll now downloads with a short budget (2 attempts x 15s).
  On failure it queues the message immediately and saves the
  download descriptor (AES key + CDN URL) in a 0600 sidecar
  under the data dir; the queue entry carries only the retry
  id, never the key or URL in chat-facing text.
- New command `ilink.py download-media <media_retry_id>` retries
  with the full budget (4 x 30s) outside poll and prints the
  saved path; the worker prompt now runs it once for entries
  with `media_retry_id` and no `media_path` before replying or
  asking for a text version. The sidecar is deleted on success.
- Decrypt failures (truncated/corrupt ciphertext) are now a
  failed download instead of an exception escaping the
  download, so the retry path can re-fetch fresh bytes.
- Saved image extensions are sniffed from the decrypted bytes
  (JPEG/PNG/GIF/WebP/BMP) instead of always `.jpg` — a PNG
  screenshot was previously saved with a `.jpg` extension.

Covered by `bridge/tests/test_media_download.py` (mocked CDN:
PNG extension, fast-path failure -> sidecar -> retry success,
decrypt failure, missing download info, bogus retry id).

## 6. Outbound media: retry transient upload/send failures under the same client_id

A sticker image failed twice with `RemoteDisconnected` at the
upload step, while the text replies around it succeeded: the
CDN/server connection closes intermittently, and one attempt
was not enough.

- `cmd_send_media` now retries a transient upload/send failure
  (connection closed/reset/timed out, or HTTP 500/502/503/504)
  up to 3 attempts in total under the same `client_id`, with
  2s/4s backoff, so the server's client_id dedupe still covers
  the sent-but-unconfirmed window. A permanent error
  (missing module, bad file, 4xx) still fails at once, and a
  video whose transient retries are exhausted still falls back
  to file once, as in section 4. The retry is in the reply
  path (`send-image`/`send-video`/`send-file`); the proactive
  media path is unchanged.

Covered by `bridge/tests/test_media_retry.py` (mocked upload/
send: transient upload failure, permanent failure, transient
HTTP 500 on send, video fallback after exhausted retries).
Verified live 2026-12-09: the sticker's first upload attempt
failed with `RemoteDisconnected` again and the retry sent it
successfully (`SEND_OK`).

## 7. Connection: continuous poll hold + voice delivered as a file

The WeChat ClawBot client repeatedly showed "暂无法连接
OpenClaw" even though the bridge was logged in and healthy.
Cause: the gateway looks connected to WeChat only while a
`getupdates` long-poll is in flight. Each old poll held at most
~35s and then ended; the next hook round started only after a
hook-scheduling + process-startup gap, so the gateway appeared
offline for a few seconds of every cycle, and a single
`RemoteDisconnected` (seen ~16 times on 2026-12-11 alone) ended
a round outright until the next trigger.

- `ilink.py poll [--hold SECS]` (default 75s) now re-runs empty
  `getupdates` rounds inside one invocation with no gap between
  them; a round with messages, a poll error, or a token status
  ends the hold at once and prints exactly what a single round
  used to print. Intermediate empty rounds are not printed and
  their cursor is not committed, so the next round re-fetches
  from the previous cursor and nothing is lost. The hook script
  calls `poll --hold 75` under a 150s timeout (was 120s).
- A transient `getupdates` failure (connection closed/reset/
  timed out, or HTTP 500/502/503/504) is retried up to 3 times
  inside the round with 1s/2s backoff; a permanent failure
  still fails the round at once, and code -14 still reports
  the token status immediately.
- Voice: the channel silently drops native voice items (the API
  returns success but the client never shows them, verified live
  2026-10-22). `send-voice` / `proactive-voice` therefore
  deliver the audio as a playable FILE under the same
  idempotency key, with a stderr warning, instead of sending a
  voice item that vanishes. The native voice item builder is
  kept only for direct callers that bypass the rewrite.

Covered by `bridge/tests/test_poll_hold_voice.py` (mocked
getupdates/upload/send: transient fetch retry, permanent fetch
failure, hold until a message arrives, token-stale ends the
hold, voice reply and proactive voice both sent as files).
Verified live 2026-12-11: `health` OK after the patch; the
gateway hold is observable in the running poll process. No
guarantee is made about Tencent's server never closing a
connection — the fix removes the scheduling gaps and retries
the drops automatically, so recovery is within seconds and
no message is lost.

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
