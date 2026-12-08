"""Regression tests for deferred media-download retry.

Mocks the CDN fetch: a PNG download is saved as .png, a fast-path
poll failure saves a retry sidecar, and the full-budget
download-media retry then succeeds and deletes the sidecar.
Corrupt ciphertext and missing download info fail without raising.

Usage:
    ILINK_DATA_DIR=$(mktemp -d) python3 bridge/tests/test_media_download.py
"""

import base64
import importlib.util
import io
import os
import sys
import tempfile
from contextlib import redirect_stdout


def load_module():
    tmp = tempfile.mkdtemp(prefix="ilink-media-")
    os.environ["ILINK_DATA_DIR"] = tmp
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "ilink.py")
    spec = importlib.util.spec_from_file_location("ilink_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    m = load_module()
    from cryptography.hazmat.primitives.ciphers import (
        Cipher, algorithms, modes)
    from cryptography.hazmat.primitives.padding import PKCS7

    key = bytes(range(16))
    key_b64 = base64.b64encode(key).decode()

    def encrypt(plain):
        padder = PKCS7(128).padder()
        padded = padder.update(plain) + padder.finalize()
        cipher = Cipher(algorithms.AES(key), modes.ECB())
        enc = cipher.encryptor()
        return enc.update(padded) + enc.finalize()

    def make_item():
        return {"image_item": {"media": {"aes_key": key_b64,
                                         "encrypt_query_param": "x"}}}

    png = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100
    data = encrypt(png)
    m._http_get_range = lambda url, start=0, timeout=30: (
        200, data, len(data), True)
    path = m.download_media_item(make_item(), 2)
    assert path and path.endswith(".png"), path
    assert open(path, "rb").read() == png

    calls = {"n": 0}

    def flaky(url, start=0, timeout=30):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise TimeoutError("read timed out")
        return 200, data, len(data), True

    m._http_get_range = flaky
    p, retry_id, err = m._poll_download(make_item(), 2, "12345_0")
    assert p is None and retry_id == "12345_0" and err, (p, retry_id, err)
    assert m._load_media_retry("12345_0") is not None
    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_download_media("12345_0")
    assert rc == 0, out.getvalue()
    saved = out.getvalue().strip()
    assert saved.endswith(".png") and os.path.exists(saved), saved
    assert m._load_media_retry("12345_0") is None

    m._http_get_range = lambda url, start=0, timeout=30: (
        200, b"\x11" * 32, 32, True)
    p, err, desc = m._download_media_attempt(make_item(), 2)
    assert p is None and "decrypt" in err and desc is not None, (p, err)

    p, err, desc = m._download_media_attempt(
        {"image_item": {"media": {}}}, 2)
    assert p is None and desc is None, (p, err, desc)
    assert m._save_media_retry(
        "../../etc/passwd", {"item_type": 2, "aes_key": key_b64}) is None
    assert m._load_media_retry("../../etc/passwd") is None

    out = io.StringIO()
    with redirect_stdout(out):
        rc = m.cmd_download_media("no-such-retry")
    assert rc == 1 and "DOWNLOAD_ERROR" in out.getvalue()
    print("MEDIA_DOWNLOAD_TESTS_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
