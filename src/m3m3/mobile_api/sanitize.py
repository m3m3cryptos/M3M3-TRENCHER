"""Recursive output filter that redacts local filesystem paths.

Fail-closed: anything that looks like a local path (Windows drive, UNC,
``file://`` and other non-http(s) schemes, absolute POSIX paths with two or
more segments or under well-known system roots, the repository root, cwd and
home) is replaced.  http(s) URLs are left intact.
"""
from __future__ import annotations

import math
from pathlib import Path
import re
from typing import Any, Iterable

REDACTED = "[redacted-path]"
MAX_DEPTH = 40

_Q = r"\"'<>|"
_URL = r"https?://[^\s\\,;()\[\]{}" + _Q + r"]*"
_FILE_URI = r"file:[^\s" + _Q + r"]*"
_SCHEME = r"(?<![\w+.-])(?!https?:)[a-z][a-z0-9+.-]*:/[^\s" + _Q + r"]*"
_WIN_DRIVE = r"(?<![A-Za-z0-9])[A-Za-z]:[\\/][^" + _Q + r"\n]*"  # spaces allowed: to quote/end
_UNC = r"\\\\[^" + _Q + r"\n]*"
_SLASH_UNC = r"(?<![\w.:/\\~-])//[^\s/" + _Q + r"]+/[^\s" + _Q + r"]*"
_SYSTEM = (
    r"(?<![\w.:/\\~-])/(?:home|Users|root|var|tmp|opt|etc|mnt|srv|usr|media|private|proc|run|sessions|workspace)"
    r"(?:/[^\s" + _Q + r"]*)?(?![\w-])"
)
_POSIX = r"(?<![\w.:/\\~-])/[^\s/" + _Q + r"]+(?:/[^\s/" + _Q + r"]+)+/?"
_TILDE = r"(?<![\w.:/\\~-])~(?:/[^\s" + _Q + r"]*)?(?=$|[\s" + _Q + r",;)])"

_PATTERN = re.compile(
    f"(?P<url>{_URL})|(?P<red>{_FILE_URI}|{_WIN_DRIVE}|{_UNC}|{_SLASH_UNC}|{_SCHEME}|{_SYSTEM}|{_POSIX}|{_TILDE})",
    re.IGNORECASE,
)
_USERINFO = re.compile(r"^(https?://)[^/?#]*@", re.IGNORECASE)
_STARTS_AS_PATH = re.compile(
    r"(\s*)([\"']?)(?=(?:[A-Za-z]:[\\/]|\\\\|//[^/\s]|/[^\s/]+/|~/|file:))", re.IGNORECASE,
)


class PathSanitizer:
    """Removes strings that look like local paths from JSON-like values."""

    def __init__(self, extra_roots: Iterable[str | Path] = ()) -> None:
        roots: set[str] = set()
        candidates = [Path.cwd(), Path.home(), *map(Path, extra_roots)]
        for item in candidates:
            for text in (str(item), _safe_resolve(item)):
                text = text.rstrip("/\\")
                if len(text) > 3 and text not in ("/", "\\"):
                    roots.add(text)
                    roots.add(text.replace("\\", "/"))
        ordered = sorted(roots, key=len, reverse=True)
        self._roots = (
            # Like a drive path: a known root redacts up to the next quote or line end, spaces included,
            # so "<root>\\Private Build\\x.apk" never leaves "Build\\x.apk" behind.
            re.compile("|".join(re.escape(r) + r"(?:[\\/][^\"'<>|\n]*)?" for r in ordered))
            if ordered else None
        )

    def clean_text(self, text: str) -> str:
        if self._roots is not None:
            text = self._roots.sub(REDACTED, text)
        out: list[str] = []
        pos = 0
        while True:  # iterative: a string may contain thousands of quoted paths
            start = _STARTS_AS_PATH.match(text, pos)
            if not start:
                out.append(_PATTERN.sub(self._replace, text[pos:]))
                return "".join(out)
            # The string (or remainder) begins as a path, possibly with spaces:
            # redact up to the closing quote, or to the end of the string.
            quote = start.group(2)
            body_start = start.end()
            end = text.find(quote, body_start) if quote else -1
            out.append(start.group(1) + quote + REDACTED)
            if end < 0:
                return "".join(out)
            pos = end

    @staticmethod
    def _replace(match: "re.Match[str]") -> str:
        url = match.group("url")
        if url:
            return _USERINFO.sub(r"\1", url)
        return REDACTED

    def clean(self, value: Any, _depth: int = 0) -> Any:
        if _depth > MAX_DEPTH:
            return None
        if isinstance(value, str):
            return self.clean_text(value)
        if isinstance(value, dict):
            return self._clean_dict(value, _depth)
        if isinstance(value, (list, tuple, set, frozenset)):
            return [self.clean(item, _depth + 1) for item in value]
        if isinstance(value, float) and not math.isfinite(value):
            return None
        if isinstance(value, Path):
            return REDACTED
        return value

    def _clean_dict(self, value: dict, depth: int) -> dict:
        keyed = [(self.clean_text(k) if isinstance(k, str) else k, k, v) for k, v in value.items()]
        counts: dict[Any, int] = {}
        for new, _, _ in keyed:
            counts[new] = counts.get(new, 0) + 1
        result: dict[Any, Any] = {}
        dropped = 0
        for new, _old, item in keyed:
            if counts[new] > 1:  # collision after cleaning: fail closed
                dropped += 1
                continue
            result[new] = self.clean(item, depth + 1)
        if dropped:
            result["_redacted_keys"] = dropped
        return result


def _safe_resolve(path: Path) -> str:
    try:
        return str(path.resolve())
    except (OSError, RuntimeError):
        return str(path)


__all__ = ["PathSanitizer", "REDACTED"]
