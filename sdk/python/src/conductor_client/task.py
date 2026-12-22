"""For Python scripts that run as a task, on a Conductor worker::

    from conductor_client import task

    charge = pay(task.input("order_id"), idempotency_key=task.idempotency_key())
    task.output(charge_id=charge.id)

A task gets everything through environment variables and one file, so none of
this needs the server or an API key. The worker's machine or image needs Python
and this package.
"""

from __future__ import annotations

import json
import os
import re
from typing import Any

from .errors import NotATaskError

_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,127}")
# What the worker reads at most; a k8s task's pod can return only 4 KB.
_MAX_OUTPUT_BYTES = 64 << 10


def input(name: str, default: str | None = None) -> str:
    """An input of the workflow run, always as text: numbers, lists and objects
    arrive as JSON. Raises KeyError if it is missing and has no default."""
    variable = f"INPUT_{name.upper()}"
    value = os.environ.get(variable, default)
    if value is None:
        raise KeyError(f"the run has no input {name!r} (${variable} is not set)")
    return value


def tool_args() -> dict[str, Any]:
    """The arguments a model gave, in a command that is an agent's tool."""
    args: dict[str, Any] = json.loads(_variable("TOOL_ARGS"))
    return args


def task_id() -> str:
    """The task's ID, the same for every attempt."""
    return _variable("CONDUCTOR_TASK_ID")


def attempt() -> int:
    """Which attempt this is, from 1."""
    return int(_variable("CONDUCTOR_ATTEMPT"))


def idempotency_key(suffix: str = "") -> str:
    """A key for calls to other systems that must take effect only once.

    A task can run more than once. This key is the same each time, so a payment
    provider, say, recognises the second call. That is why it is made of the
    task's ID and not of the attempt. Tell several calls of one task apart with
    a ``suffix``.
    """
    return f"{task_id()}-{suffix}" if suffix else task_id()


def output(values: dict[str, Any] | None = None, /, **more: Any) -> None:
    """Publish outputs, for later steps and for whoever reads the task.

    Text is written as it is, anything else as JSON. An output is one line, so
    text with line breaks is refused with a ValueError: publish
    ``json.dumps(text)`` and decode it where it is used. Later values replace
    earlier ones of the same name. If one value is refused, none is written.
    """
    path = _variable("CONDUCTOR_OUTPUT")
    lines = "".join(_line(k, v) for k, v in {**(values or {}), **more}.items()).encode()
    with open(path, "ab") as f:
        size = f.tell() + len(lines)
        if size > _MAX_OUTPUT_BYTES:
            raise ValueError(
                f"the task's outputs would take {size} bytes, more than the {_MAX_OUTPUT_BYTES} allowed; "
                "store the data elsewhere and output where it is"
            )
        f.write(lines)


def _line(key: str, value: Any) -> str:
    if not _KEY.fullmatch(key):
        raise ValueError(
            f"output name {key!r} must be letters, digits, '_' or '-', and not start with a digit"
        )
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    # A final carriage return would be taken for a part of the line's end, and
    # Postgres stores no NUL.
    if "\n" in text or text.endswith("\r") or "\0" in text:
        raise ValueError(
            f"output {key!r} has a line break or a NUL character, which outputs can't carry; "
            "publish json.dumps(value) instead"
        )
    return f"{key}={text}\n"


def _variable(name: str) -> str:
    value = os.environ.get(name)
    if value is None:
        raise NotATaskError(f"${name} is not set: this only works in a task run by Conductor")
    return value
