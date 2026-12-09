"""Regression test for the video-to-file fallback in cmd_send_media.

Upload is mocked: the video attempt fails with HTTP 500, the file
attempt succeeds. No network or login is needed.

Usage:
    ILINK_DATA_DIR=$(mktemp -d) python3 bridge/tests/test_video_fallback.py
"""

import importlib.util
import os
import sys
import tempfile
import urllib.error


def load_module():
    tmp = tempfile.mkdtemp(prefix="ilink-video-")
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
    calls = []

    def fake_upload(to, data, media_type, token):
        calls.append(media_type)
        if media_type == 5:
            raise urllib.error.HTTPError(
                "https://example.invalid/", 500,
                "Internal Server Error", {}, None)
        return {"media": {"encrypt_query_param": "x", "aes_key": "eQ==",
                          "encrypt_type": 1},
                "md5": "0", "rawsize": len(data), "cipher_size": len(data)}

    def fake_send(to, ctx, item, token, client_id=None):
        assert item["type"] == 4, "fallback item must be file"
        return {"code": 0, "message_id": "999"}

    m._upload_media = fake_upload
    m._send_item_raw = fake_send
    path = os.path.join(tempfile.gettempdir(), "ilink-test-clip.mp4")
    with open(path, "wb") as f:
        f.write(b"\x00\x00\x00\x18ftypmp42" + b"x" * 100)
    rc = m.cmd_send_media("owner-test", "ctx-test", path, 5,
                          key="video-fallback-test-1")
    # HTTP 500 is transient, so the video path is retried up to 3
    # times under the same client_id before falling back to file.
    assert rc == 0 and calls == [5, 5, 5, 4], (
        "video must retry, then fall back to file once")
    calls.clear()
    rc = m.cmd_send_media("owner-test", "ctx-test", path, 4,
                          key="video-fallback-test-2")
    assert rc == 0 and calls == [4], "direct file send: one attempt"
    print("VIDEO_FALLBACK_TESTS_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
