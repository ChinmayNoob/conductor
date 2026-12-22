"""Makes the synchronous client from the asynchronous one::

    uv run scripts/make_sync.py

They differ only in async, await and a few names, so one is written and the
other derived. A test checks that the derived file is current.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

PACKAGE = next((Path(__file__).parent.parent / "src").glob("*/_async_client.py")).parent
SOURCE = PACKAGE / "_async_client.py"
TARGET = PACKAGE / "_client.py"

HEADER = '''"""The synchronous client. Made from _async_client.py by scripts/make_sync.py:
change that file, not this one."""
'''

REPLACEMENTS = [
    (r'\A""".*?"""\n', HEADER),
    (r"import asyncio\n", ""),
    (r"\basyncio\.sleep\b", "time.sleep"),
    (r"\basynccontextmanager\b", "contextmanager"),
    (r"\basync (def|with|for)\b", r"\1"),
    (r"\bawait ", ""),
    (r"\bAsync(?=[A-Z])", ""),  # AsyncClient, AsyncTasks, AsyncIterator
    (r"\b__a(enter|exit)__\b", r"__\1__"),
    (r"\ba(close|read|iter_bytes|iter_text)\b", r"\1"),
]


def make_sync(source: str) -> str:
    text = _unwrap_awaits(source)
    for pattern, replacement in REPLACEMENTS:
        text = re.sub(pattern, replacement, text, flags=re.DOTALL)
    # Without its awaits, some of the code fits on fewer lines.
    command = [sys.executable, "-m", "ruff", "format", "--stdin-filename", str(TARGET), "-"]
    done = subprocess.run(command, input=text.encode(), capture_output=True, check=True)
    return done.stdout.decode().replace("\r\n", "\n")


def _unwrap_awaits(text: str) -> str:
    """Turn ``(await x()).y`` into ``x().y``."""
    while (start := text.find("(await ")) >= 0:
        depth, end = 0, start
        while True:
            depth += {"(": 1, ")": -1}.get(text[end], 0)
            if depth == 0:
                break
            end += 1
        text = text[:start] + text[start + len("(await ") : end] + text[end + 1 :]
    return text


if __name__ == "__main__":
    TARGET.write_text(make_sync(SOURCE.read_text(encoding="utf-8")), encoding="utf-8", newline="\n")
