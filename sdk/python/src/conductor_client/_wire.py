"""What the two clients share: everything about the protocol that doesn't
send or wait. That part is in _async_client.py."""

from __future__ import annotations

import contextlib
import json
import os
import random
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from .errors import APIError, api_error
from .models import Run, TaskOutput, decode
from .workflow import Workflow, dumps, plain

DEFAULT_URL = "http://localhost:8081"

# While a run is followed, the server sends something at least every 15
# seconds. After this long without a sign the connection is taken for dead.
FOLLOW_SILENCE = 60.0
# How often following may fail in a row before it gives up.
FOLLOW_FAILURES = 10


def base_url(url: str | None) -> str:
    url = (url or os.environ.get("CONDUCTOR_URL") or DEFAULT_URL).rstrip("/")
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"the server's URL must start with http:// or https://, got {url!r}")
    return url


def headers(api_key: str | None, namespace: str | None) -> dict[str, str]:
    out = {}
    key = (os.environ.get("CONDUCTOR_API_KEY", "") if api_key is None else api_key).strip()
    if key:
        out["Authorization"] = f"Bearer {key}"
    if namespace:
        out["X-Conductor-Namespace"] = namespace
    return out


def path(*parts: str) -> str:
    """The path of a route, with IDs and names escaped."""
    return "/v1/" + "/".join(quote(p, safe="") for p in parts)


def given(**values: Any) -> dict[str, Any]:
    """The arguments that were given: what is None is left to the server."""
    return {k: v for k, v in values.items() if v is not None}


def error_of(status_code: int, body: bytes) -> APIError:
    text = body.decode("utf-8", "replace").strip()
    try:
        message = json.loads(text)["error"]
    except (ValueError, KeyError, TypeError):
        message = text[:2000]  # not from Conductor itself, e.g. from a proxy
    return api_error(status_code, str(message))


def retry_delay(retry: int, response: httpx.Response | None = None) -> float | None:
    """How long to wait before a request is repeated, or None if repeating it
    won't help. ``retry`` counts from 0; without a response it got lost."""
    asked = 0.0
    if response is not None:
        with contextlib.suppress(ValueError):  # a date: not worth reading
            asked = float(response.headers.get("retry-after", "0"))
        # The server's own 429 is a quota or a budget, which a moment's wait
        # doesn't refill. One that says when to come back is from a proxy.
        if response.status_code < 500 and not (response.status_code == 429 and asked > 0):
            return None
    return max(min(asked, 30.0), 0.25 * 2**retry * random.uniform(0.8, 1.2))


# --- Bodies ---

_SPECS = ("http", "container", "k8s", "llm", "mcp", "sandbox")


def task_body(settings: Mapping[str, Any]) -> dict[str, Any]:
    """A task's settings with its type, which the server wants to be told."""
    kind = next((k for k in _SPECS if k in settings), "shell")
    return {"type": kind, **plain(settings)}


def unix_time(when: datetime | int | None) -> int | None:
    # A datetime without a zone is local time, as everywhere in Python.
    return int(when.timestamp()) if isinstance(when, datetime) else when


def rfc3339(when: datetime | None) -> str | None:
    return when.astimezone().isoformat() if when else None


def definition_body(definition: Workflow | Mapping[str, Any] | str | bytes | Path) -> bytes:
    if isinstance(definition, Workflow):
        return definition.to_json(indent=None).encode()
    if isinstance(definition, Path):
        return definition.read_bytes()
    if isinstance(definition, str):
        return definition.encode()
    if isinstance(definition, bytes):
        return definition
    return dumps(definition).encode()


# --- Following a run ---


@dataclass
class Follower:
    """Turns the bytes of a run's event streams into runs and output.

    A new connection sends the output of running tasks from its start again.
    What was passed on before is cut off, by counting bytes of UTF-8 as the
    server does.
    """

    _buffer: bytes = b""
    _event: str = ""
    _data: str = ""
    # Per attempt of a task: how far its output was read on this connection,
    # and how far it was passed on, over all of them.
    _read: dict[tuple[str, int], int] = field(default_factory=dict)
    _passed_on: dict[tuple[str, int], int] = field(default_factory=dict)

    def connected(self) -> None:
        """Forget what a broken connection left half sent."""
        self._buffer, self._event, self._data = b"", "", ""
        self._read.clear()

    def feed(self, chunk: bytes) -> Iterator[Run | TaskOutput]:
        # Not httpx's iter_lines: that also splits at characters such as
        # U+0085, which may stand in the data.
        *lines, self._buffer = (self._buffer + chunk).split(b"\n")
        for raw in lines:
            line = raw.rstrip(b"\r").decode("utf-8", "replace")
            if not line:
                event, data = self._event, self._data
                self._event, self._data = "", ""
                if event == "run":
                    yield decode(Run, json.loads(data))
                elif event == "output":
                    output = self._new(decode(TaskOutput, json.loads(data)))
                    if output:
                        yield output
            elif line.startswith("event:"):
                self._event = line[len("event:") :].strip()
            elif line.startswith("data:"):
                self._data += line[len("data:") :].removeprefix(" ")

    def _new(self, output: TaskOutput) -> TaskOutput | None:
        """The part of an output that wasn't passed on yet."""
        key = (output.task_id, output.attempt)
        text = output.text.encode()
        # Usually the offset. But bytes that aren't UTF-8 arrive as U+FFFD,
        # which is longer; then the offsets lag behind the text.
        start = max(self._read.get(key, 0), output.offset)
        end = start + len(text)
        self._read[key] = end
        done = self._passed_on.get(key, 0)
        if end <= done:
            return None
        self._passed_on[key] = end
        if start >= done:
            return output
        cut = done - start
        return replace(output, offset=output.offset + cut, text=text[cut:].decode("utf-8", "replace"))
