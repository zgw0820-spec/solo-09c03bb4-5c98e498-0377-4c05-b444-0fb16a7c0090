"""Pytest bootstrap: keep the module-level ASGI app out of the repo tree."""

import os
import tempfile

# Imported before any test module, so this applies to `from app.main import ...`.
os.environ.setdefault(
    "OOM_DB_PATH", os.path.join(tempfile.mkdtemp(prefix="oom-test-"), "module.sqlite3")
)
