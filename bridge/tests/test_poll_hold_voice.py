"""Tests for the 2026-12-11 connection + voice fixes.

- poll: transient getupdates failures are retried inside the round;
  a permanent failure fails at once; empty rounds are re-run inside
  one `poll --hold` invocation until a message arrives; code -14
  ends the hold with the token status.
- voice: send-voice / proactive-voice deliver audio as FILE
  (native voice items are dropped by the channel).

Usage:
    ILINK_DATA_DIR=$(mktemp -d) <venv-python> /tmp/ilink-test/test_poll_hold_voice.py
"""

import importlib.util
import io
import os
import sys
import tempfile
import urllib.error
from contextlib import redirect_stdout
from http.client import RemoteDisconnected

def load_module():
    tmp = tempfile.mkdtemp(prefix="ilink-hold-")
    os.environ["ILINK_DATA_DIR"] = tmp
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "ilink.py")
    spec = importlib.util.spec_from_file_location("ilink_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    m = load_module()
    m.load_session = lambda: {"bot_token": "dummy", "cursor": ""}

    # --- 1. transient fetch retry inside one round -------------------
    calls = {"n": 0}

    def flaky_api(method, path, body=None, token=None, timeout=40):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise RemoteDisconnected(
                "Remote end closed connection without response")
        return {"code": 0, "msgs": [], "get_updates_buf": "b1"}

    m.api = flaky_api
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_poll(hold_secs=0)
    assert rc == 0 and calls["n"] == 3 and '"msgs": []' in out.getvalue(), (
        rc, calls, out.getvalue())
    print("POLL_TRANSIENT_RETRY_OK")

    # --- 2. permanent fetch failure: no retry ------------------------
    calls["n"] = 0

    def perm_api(method, path, body=None, token=None, timeout=40):
        calls["n"] += 1
        raise ModuleNotFoundError("No module named 'cryptography'")

    m.api = perm_api
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_poll(hold_secs=0)
    assert rc == 1 and calls["n"] == 1 and "POLL_ERROR" in out.getvalue(), (
        rc, calls, out.getvalue())
    print("POLL_PERMANENT_NO_RETRY_OK")

    # --- 3. hold: empty rounds re-run until a message arrives -------
    calls["n"] = 0
    msg = {"message_type": 1, "from_user_id": "owner-test",
           "context_token": "ctx-test", "message_id": "m1",
           "item_list": [{"type": 1, "text_item": {"text": "hi"}}]}

    def hold_api(method, path, body=None, token=None, timeout=40):
        calls["n"] += 1
        if calls["n"] <= 2:
            return {"code": 0, "msgs": [], "get_updates_buf": "b1"}
        return {"code": 0, "msgs": [msg], "get_updates_buf": "b2"}

    m.api = hold_api
    m.load_owner_ids = lambda: ["owner-test"]
    m.load_contacts = lambda: {}
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_poll(hold_secs=60)
    assert rc == 0 and calls["n"] == 3 and "hi" in out.getvalue(), (
        rc, calls, out.getvalue())
    print("POLL_HOLD_OK")

    # --- 4. token stale ends the hold -------------------------------
    calls["n"] = 0

    def stale_api(method, path, body=None, token=None, timeout=40):
        calls["n"] += 1
        return {"code": -14}

    m.api = stale_api
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_poll(hold_secs=60)
    assert rc == 3 and calls["n"] == 1 and "TOKEN_STALE" in out.getvalue(), (
        rc, calls, out.getvalue())
    print("POLL_TOKEN_STALE_OK")

    # --- 5. voice reply is sent as a file ---------------------------
    audio = os.path.join(tempfile.gettempdir(), "ilink-test-voice.mp3")
    with open(audio, "wb") as f:
        f.write(b"ID3" + b"x" * 100)

    seen = {}

    def ok_upload(to, data, media_type, token):
        seen["upload_type"] = media_type
        return {"media": {"encrypt_query_param": "x", "aes_key": "eQ==",
                          "encrypt_type": 1},
                "md5": "0", "rawsize": len(data), "cipher_size": len(data)}

    def ok_send(to, ctx, item, token, client_id=None):
        seen["item"] = item
        return {"code": 0, "message_id": "999"}

    m._upload_media = ok_upload
    m._send_item_raw = ok_send
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_send_media("owner-test", "ctx-test", audio, 3,
                              playtime_ms=5000, key="voice-test-1")
    assert rc == 0 and seen["upload_type"] == 4, (rc, seen)
    assert "file_item" in seen["item"], seen["item"]
    assert "SEND_OK" in out.getvalue(), out.getvalue()
    print("VOICE_AS_FILE_OK")

    # --- 6. proactive voice is sent as a file -----------------------
    seen.clear()
    m.load_contacts = lambda: {"owner-test": {"context_token": "ctx-test"}}
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_proactive_media("owner-test", audio, 3,
                                   playtime_ms=5000, key="voice-test-2")
    assert rc == 0 and seen["upload_type"] == 4, (rc, seen)
    assert "file_item" in seen["item"], seen["item"]
    assert "PROACTIVE_OK" in out.getvalue(), out.getvalue()
    print("PROACTIVE_VOICE_AS_FILE_OK")

    print("POLL_HOLD_VOICE_TESTS_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
