#!/usr/bin/env python3
"""Launcher: run ilink.py under the repo venv python (has cryptography).

The hook script calls `python3 "$ILINK_CLIENT" ...` with system python,
which lacks the cryptography dependency. This shim hops into the venv,
then runs ilink.py as __main__ via runpy (no exec of downloaded code;
ilink.py is the sibling file in this same package).
"""
import os
import runpy
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
VENV_PY = os.path.join(HERE, "venv", "bin", "python")
REAL = os.path.join(HERE, "ilink.py")

# Do NOT compare realpath(sys.executable) with realpath(VENV_PY):
# venv/bin/python is a symlink to the base interpreter, so both
# resolve to the same binary even though only the venv invocation
# gets the venv site-packages (2026-12-08: this mis-check made
# every direct launch run under system python and fail with
# ModuleNotFoundError: cryptography). Decide by import instead.
try:
    import cryptography  # noqa: F401
except ImportError:
    if os.path.exists(VENV_PY):
        os.execv(VENV_PY, [VENV_PY, REAL] + sys.argv[1:])

sys.argv = [REAL] + sys.argv[1:]
runpy.run_path(REAL, run_name="__main__")
