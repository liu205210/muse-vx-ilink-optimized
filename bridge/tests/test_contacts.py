"""Regression tests for load_contacts/save_contacts.

Run with a throwaway ILINK_DATA_DIR; never point this at a live
bridge data dir — the corrupt-file case writes a corrupt file.

Usage:
    ILINK_DATA_DIR=$(mktemp -d) python3 bridge/tests/test_contacts.py
"""

import importlib.util
import json
import os
import sys
import tempfile


def load_module():
    tmp = tempfile.mkdtemp(prefix="ilink-contacts-")
    os.environ["ILINK_DATA_DIR"] = tmp
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "ilink.py")
    spec = importlib.util.spec_from_file_location("ilink_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    m = load_module()
    # 1. Fresh deploy: no contacts file yet.
    assert m.load_contacts() == {}, "fresh load must be {}"
    # 2. Round-trip.
    m.save_contacts({"u1": {"context_token": "tok", "updated_at": 1}})
    assert m.load_contacts()["u1"]["context_token"] == "tok", "round-trip"
    # 3. Corrupt file: load degrades to {}, save must NOT overwrite it.
    with open(m.CONTACTS_FILE, "w") as f:
        f.write("{not json")
    assert m.load_contacts() == {}, "corrupt load must be {}"
    assert m.save_contacts({"u2": {}}) is False, "corrupt save must refuse"
    with open(m.CONTACTS_FILE) as f:
        assert f.read() == "{not json", "corrupt file must be preserved"
    # 4. A valid file saves normally again after repair.
    with open(m.CONTACTS_FILE, "w") as f:
        json.dump({}, f)
    assert m.save_contacts({"u3": {}}) is True, "repaired save must work"
    assert "u3" in m.load_contacts(), "repaired round-trip"
    print("CONTACTS_TESTS_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
