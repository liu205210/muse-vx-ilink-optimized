"""Regression tests for transient media-send retry in cmd_send_media.

Mocks the CDN upload / send: a transient RemoteDisconnected or
HTTP 500 is retried up to 3 times under the same client_id, a
permanent error fails at once, and a video whose transient
retries are exhausted still falls back to file once.

Usage:
    ILINK_DATA_DIR=$(mktemp -d) python3 bridge/tests/test_media_retry.py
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
    tmp = tempfile.mkdtemp(prefix="ilink-retry-")
    os.environ["ILINK_DATA_DIR"] = tmp
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "ilink.py")
    spec = importlib.util.spec_from_file_location("ilink_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    m = load_module()
    m.load_session = lambda: {"bot_token": "dummy"}
    path = os.path.join(tempfile.gettempdir(), "ilink-test-sticker.jpg")
    with open(path, "wb") as f:
        f.write(b"\xff\xd8\xff" + b"x" * 100)

    def ok_upload(to, data, media_type, token):
        return {"media": {"encrypt_query_param": "x", "aes_key": "eQ==",
                          "encrypt_type": 1},
                "md5": "0", "rawsize": len(data), "cipher_size": len(data)}

    def ok_send(to, ctx, item, token, client_id=None):
        return {"code": 0, "message_id": "999"}

    calls = {"up": 0}

    def flaky_upload(to, data, media_type, token):
        calls["up"] += 1
        if calls["up"] <= 2:
            raise RemoteDisconnected(
                "Remote end closed connection without response")
        return ok_upload(to, data, media_type, token)

    m._upload_media = flaky_upload
    m._send_item_raw = ok_send
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_send_media("owner-test", "ctx-test", path, 2,
                              key="retry-test-1")
    assert rc == 0 and calls["up"] == 3 and "SEND_OK" in out.getvalue(), (
        rc, calls, out.getvalue())

    calls["up"] = 0

    def perm_upload(to, data, media_type, token):
        calls["up"] += 1
        raise ModuleNotFoundError("No module named 'cryptography'")

    m._upload_media = perm_upload
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_send_media("owner-test", "ctx-test", path, 2,
                              key="retry-test-2")
    assert rc == 1 and calls["up"] == 1, (rc, calls)

    send_calls = {"n": 0}

    def flaky_send(to, ctx, item, token, client_id=None):
        send_calls["n"] += 1
        if send_calls["n"] <= 2:
            raise urllib.error.HTTPError(
                "https://example.invalid/", 500, "Internal Server Error",
                {}, None)
        return {"code": 0, "message_id": "999"}

    m._upload_media = ok_upload
    m._send_item_raw = flaky_send
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_send_media("owner-test", "ctx-test", path, 2,
                              key="retry-test-3")
    assert rc == 0 and send_calls["n"] == 3, (rc, send_calls)

    vid_calls = {"up": 0}

    def vid_upload(to, data, media_type, token):
        vid_calls["up"] += 1
        if media_type == 5:
            raise RemoteDisconnected("closed")
        return ok_upload(to, data, media_type, token)

    m._upload_media = vid_upload
    m._send_item_raw = ok_send
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_send_media("owner-test", "ctx-test", path, 5,
                              key="retry-test-4")
    assert rc == 0 and vid_calls["up"] == 4, (rc, vid_calls)
    print("MEDIA_RETRY_TESTS_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
