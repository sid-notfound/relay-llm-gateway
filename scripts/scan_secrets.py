"""Scan the working tree for likely secrets before a push."""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", ".venv", "data", "__pycache__", ".pytest_cache"}
SKIP_FILES = {".env"}
PATTERNS = [
    re.compile(r"sk-or-v1-[a-zA-Z0-9]{20,}"),
    re.compile(r"gsk_[A-Za-z0-9]{20,}"),
    re.compile(r"sk-[A-Za-z0-9]{20,}"),
    re.compile(r"OPENROUTER_API_KEY\s*=\s*['\"]?sk-"),
    re.compile(r"GROQ_API_KEY\s*=\s*['\"]?gsk_"),
]


def main() -> int:
    hits = []
    for path in ROOT.rglob("*"):
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if not path.is_file() or path.name in SKIP_FILES:
            continue
        if path.suffix.lower() in {".png", ".jpg", ".jpeg", ".gif", ".webp", ".pdf"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        for pattern in PATTERNS:
            if pattern.search(text):
                hits.append(str(path.relative_to(ROOT)))
                break
    if hits:
        print("possible secrets found:")
        for hit in hits:
            print(" -", hit)
        return 1
    print("no likely API keys found in the working tree")
    return 0


if __name__ == "__main__":
    sys.exit(main())
