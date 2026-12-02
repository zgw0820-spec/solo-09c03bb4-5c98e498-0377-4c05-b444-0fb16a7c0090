"""Cgroup path normalization and OOM trigger classification."""

from __future__ import annotations

# Values that mean "the whole node ran out of memory" rather than a single
# memcg hitting its limit.  The kernel's global OOM report may omit
# ``oom_memcg`` entirely, which is handled separately as ``None``.
GLOBAL_OOM_MARKERS = frozenset(
    {"", "/", "global", "global_oom", "node", "system-wide", "system_wide"}
)


def normalize_cgroup_path(value: str) -> str:
    """Return a canonical absolute cgroup path.

    Kernel and runtime tools sometimes emit trailing slashes or duplicate
    separators (``/a//b/``).  Two records refer to the same cgroup path when
    their canonical forms are equal, so conflict detection and attribution
    both use this form.
    """

    if not isinstance(value, str):
        raise ValueError("cgroup path must be a string")
    text = value.strip()
    if not text.startswith("/"):
        raise ValueError("cgroup path must be absolute (start with '/')")
    segments = [segment for segment in text.split("/") if segment]
    return "/" + "/".join(segments)


def classify_oom_memcg(value: str | None) -> tuple[bool, str]:
    """Map ``oom_memcg`` to ``(is_global, triggering_level)``.

    A cgroup that hit its limit is reported by its canonical path.  A global
    OOM (missing/empty marker, root cgroup, ``global`` ...) is recorded at the
    node level, represented by the literal ``"node"``.
    """

    if value is None:
        return True, "node"
    text = value.strip()
    if text.lower() in GLOBAL_OOM_MARKERS:
        return True, "node"
    return False, normalize_cgroup_path(text)
