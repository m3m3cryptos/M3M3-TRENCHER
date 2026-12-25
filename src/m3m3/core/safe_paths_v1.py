"""Refuse filesystem links between a trusted base directory and a path below it.

Used by local read/write paths that must stay inside the repository (wallet view, mobile API reports):
a symlink, a Windows junction or any other reparse point anywhere between ``base`` and ``target``
(``target`` included when it exists) makes the path unsafe. A missing component is not a link.
"""
from __future__ import annotations

import os
from pathlib import Path
import stat

_REPARSE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


def _is_link(path: Path) -> bool:
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(info.st_mode):
        return True
    return bool(getattr(info, "st_file_attributes", 0) & _REPARSE)


def unsafe_path_reason(base: Path, target: Path) -> str | None:
    """None when ``target`` lies lexically inside ``base`` with no link from ``base`` down; else a reason."""
    if ".." in Path(target).parts:
        # Refused before normalising: "repo/link/../out" must not be checked as "repo/out" when the OS
        # would resolve it through the link.
        return "OUTSIDE_BASE"
    base = Path(os.path.abspath(base))
    target = Path(os.path.abspath(target))
    try:
        relative = target.relative_to(base)
    except ValueError:
        return "OUTSIDE_BASE"
    if ".." in relative.parts:
        return "OUTSIDE_BASE"
    current = base
    for part in relative.parts:
        current = current / part
        try:
            if _is_link(current):
                return "LINKED_PATH"
        except OSError:
            return "UNREADABLE_PATH"
    return None
