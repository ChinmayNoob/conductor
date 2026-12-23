"""What the server returns, as dataclasses.

They mirror the schemas in docs/openapi.json; a test compares the two. Fields a
newer server adds are ignored, so an older client keeps working.
"""

from __future__ import annotations

import functools
import re
import types
from collections.abc import Mapping
from dataclasses import dataclass, field, fields, is_dataclass
from datetime import datetime
from typing import Any, TypeVar, Union, cast, get_args, get_origin, get_type_hints

T = TypeVar("T")

_FINISHED = ("COMPLETED", "FAILED", "CANCELLED")


@dataclass(frozen=True, kw_only=True)
class ModelUsage:
    """What a model call spent, over all its attempts."""

    input_tokens: int
    output_tokens: int
    cost_usd: float
    model: str = ""


@dataclass(frozen=True, kw_only=True)
class ModelSpend:
    """Model usage summed over a run or an agent."""

    tokens: int
    cost_usd: float


@dataclass(frozen=True, kw_only=True)
class SandboxFile:
    """A file that a sandboxed program left. ``tasks.file`` returns it."""

    path: str
    size: int


@dataclass(frozen=True, kw_only=True)
class SandboxLeft:
    """Something a program left that was not kept."""

    path: str
    why: str


@dataclass(frozen=True, kw_only=True)
class SandboxLimits:
    """The limits a program ran with."""

    memory_bytes: int
    cpus: float
    processes: int
    disk_bytes: int
    output_bytes: int
    timeout_seconds: int


@dataclass(frozen=True, kw_only=True)
class SandboxResult:
    """What became of a sandboxed program. The text is the program's own, so
    don't trust it: not in a terminal, not in a page, not as a file's name."""

    exit_code: int
    duration_ms: int  # of the program alone
    stopped: str = ""  # why it was killed: timeout, memory or output
    stdout: str = ""  # the beginning and the end, when it is long
    stderr: str = ""
    files: list[SandboxFile] = field(default_factory=list)
    not_kept: list[SandboxLeft] = field(default_factory=list)
    limits: SandboxLimits | None = None
    runtime: str = ""  # runc, or runsc for gVisor


@dataclass(frozen=True, kw_only=True)
class Task:
    id: str
    namespace: str
    queue: str
    type: str
    command: str
    status: str  # QUEUED, STARTED, COMPLETED, FAILED or CANCELLED
    priority: int
    max_retries: int
    retry_count: int
    timeout_seconds: int
    attempt: int
    scheduled_at: datetime
    created_at: datetime
    picked_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    failed_at: datetime | None = None
    cancelled_at: datetime | None = None
    spec: Any = None
    labels: dict[str, str] = field(default_factory=dict)
    output: str = ""
    outputs: dict[str, str] = field(default_factory=dict)
    error_message: str = ""
    idempotency_key: str = ""
    workflow_id: str | None = None
    worker_id: int | None = None
    trace_id: str = ""
    llm_usage: ModelUsage | None = None
    sandbox: SandboxResult | None = None  # once a sandbox task has ended; not in lists
    created: bool = False  # from submit: False if the idempotency key matched an earlier task

    @property
    def done(self) -> bool:
        """Whether the task has ended, one way or another."""
        return self.status in _FINISHED


@dataclass(frozen=True, kw_only=True)
class Attempt:
    """One dispatch of a task to a worker."""

    attempt: int
    status: str
    current: bool
    worker_id: int | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error: str = ""
    output: str = ""


@dataclass(frozen=True, kw_only=True)
class WorkflowInput:
    """An input a workflow declares."""

    required: bool = False
    default: str | None = None
    description: str = ""


@dataclass(frozen=True, kw_only=True)
class CodeSpec:
    """Where the function of a workflow as code is."""

    app: str
    version: int


@dataclass(frozen=True, kw_only=True)
class CodeState:
    """How far a run of a workflow as code is, besides its steps."""

    app: str
    version: int  # of the code
    turn: int  # how often a process took the run, at its start or after a wait
    state: str = ""  # running, queued (for a process) or waiting; empty once it has ended
    result: Any = None  # what the function returned, unless that is larger than 16 KiB
    result_bytes: int = 0


@dataclass(frozen=True, kw_only=True)
class Definition:
    """A stored version of a workflow definition."""

    name: str
    version: int
    steps: int
    created_at: datetime
    description: str = ""
    inputs: dict[str, WorkflowInput] | None = None  # None: declares none, so accepts any
    tool: bool = False
    code: CodeSpec | None = None  # for a workflow as code, which has no steps beforehand
    definition: dict[str, Any] | None = None  # not in lists
    created: bool = False  # from apply: False if it equals the latest version


@dataclass(frozen=True, kw_only=True)
class StepWait:
    """What an approval, signal or sleep step waits for."""

    kind: str  # approval, signal or sleep
    waiting: bool
    message: str = ""  # the question, or the signal's name
    deadline: datetime | None = None
    decided_by: str = ""


@dataclass(frozen=True, kw_only=True)
class AgentState:
    """How far an agent step is."""

    turn: int
    phase: str  # think (a model call) or act (tool calls)
    tool_calls: int


@dataclass(frozen=True, kw_only=True)
class StepAttempt:
    """An attempt of a step's task, as far as it had got."""

    attempt: int
    status: str
    picked_at: datetime
    worker_id: int | None = None
    error: str = ""
    started_at: datetime | None = None
    ended_at: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class StepState:
    """A step of a run."""

    name: str
    status: str
    depends_on: list[str] = field(default_factory=list)
    task_id: str | None = None
    task_status: str = ""
    error: str = ""
    outputs: dict[str, str] = field(default_factory=dict)
    compensation_task_id: str | None = None
    compensation_task_status: str = ""
    wait: StepWait | None = None
    agent_run_id: str | None = None
    agent: AgentState | None = None
    items: dict[str, int] = field(default_factory=dict)  # of a for_each step: how many per status
    inherited_from: str | None = None  # the run that did the step, if a fork took over its result
    # Of a workflow as code:
    kind: str = ""  # run, sleep, approval, signal or task
    call: str = ""  # what it does, like pack("box-1")
    attempt: int = 0  # how often its function was called
    retry_at: datetime | None = None
    result: Any = None  # unless it is larger than 16 KiB
    result_bytes: int = 0
    # Only of a run as it was, from runs.get with at:
    started_at: datetime | None = None
    ended_at: datetime | None = None
    attempts: list[StepAttempt] = field(default_factory=list)


@dataclass(frozen=True, kw_only=True)
class AsOf:
    """The moment of its history that a run is shown at."""

    seq: int
    at: datetime


@dataclass(frozen=True, kw_only=True)
class ForkOrigin:
    """The run that another one branched off from."""

    id: str
    step: str  # from which on everything ran anew
    deleted: bool = False


@dataclass(frozen=True, kw_only=True)
class Fork:
    """A run that branched off."""

    id: str
    step: str
    status: str
    created_at: datetime


@dataclass(frozen=True, kw_only=True)
class Run:
    """A run of a workflow."""

    id: str
    namespace: str
    workflow: str
    status: str  # RUNNING, COMPENSATING, COMPLETED, FAILED or CANCELLED
    input: Any
    cancel_requested: bool
    created_at: datetime
    updated_at: datetime
    version: int | None = None
    error_message: str = ""
    idempotency_key: str = ""
    trace_id: str = ""
    llm_spend: ModelSpend | None = None  # not in lists
    steps: list[StepState] = field(default_factory=list)  # not in lists
    forked_from: ForkOrigin | None = None
    forks: list[Fork] = field(default_factory=list)  # not in lists
    code: CodeState | None = None  # of a workflow as code; not in lists
    as_of: AsOf | None = None  # not the run as it is, but as it was
    created: bool = False  # from start and fork: False if the idempotency key matched an earlier run

    @property
    def done(self) -> bool:
        """Whether the run has ended, one way or another."""
        return self.status in _FINISHED

    def step(self, name: str) -> StepState:
        """The step with this name. Raises KeyError if there is none."""
        for step in self.steps:
            if step.name == name:
                return step
        raise KeyError(name)


@dataclass(frozen=True, kw_only=True)
class HistoryEntry:
    """A change of a run."""

    seq: int  # names this moment, for runs.get
    at: datetime
    event: str  # like step.completed or task.retrying
    text: str  # the same in words
    status: str = ""
    step: str = ""
    item: int | None = None  # of a for_each step
    undo: bool = False  # the task compensates the step
    task_id: str | None = None
    attempt: int = 0
    worker_id: int | None = None
    error: str = ""
    decided_by: str = ""


@dataclass(frozen=True, kw_only=True)
class History:
    """A part of what happened to a run, in order."""

    recording: str  # full, partial (from the middle of the run on) or none
    total: int  # entries in the whole history so far
    entries: list[HistoryEntry]


@dataclass(frozen=True, kw_only=True)
class TaskOutput:
    """A piece of what a task of a followed run wrote: a command's output, or
    a language model's answer."""

    step: str
    task_id: str
    attempt: int
    offset: int  # where in the attempt's output the text starts, in bytes of UTF-8
    text: str
    item: int | None = None  # of a for_each step
    undo: bool = False  # written by the step's compensation
    turn: int = 0  # of an agent's call
    role: str = ""  # of an agent's call: llm, tool or list
    tool_call_id: str = ""


@dataclass(frozen=True, kw_only=True)
class Item:
    """One item of a for_each step."""

    index: int
    value: Any
    status: str
    task_id: str | None = None
    task_status: str = ""
    error: str = ""
    outputs: dict[str, str] = field(default_factory=dict)
    compensation_task_id: str | None = None
    compensation_task_status: str = ""
    agent_run_id: str | None = None


@dataclass(frozen=True, kw_only=True)
class Approval:
    """An approval step that waits for a decision."""

    workflow_id: str  # the run
    workflow: str
    step: str
    message: str
    since: datetime
    deadline: datetime | None = None
    on_timeout: str = ""


@dataclass(frozen=True, kw_only=True)
class AgentCall:
    """A model call (role llm), a tool call (role tool) or the listing of an
    MCP server's tools (role list) of an agent. Each is a task."""

    task_id: str
    turn: int
    role: str
    command: str
    status: str
    attempt: int
    tool_call_id: str = ""


@dataclass(frozen=True, kw_only=True)
class AgentRun:
    """An agent's progress, conversation and calls."""

    id: str
    workflow_id: str
    status: str
    turn: int
    phase: str
    tool_calls: int
    answer: str
    error: str
    messages: Any
    tasks: list[AgentCall]
    llm_spend: ModelSpend
    created_at: datetime
    updated_at: datetime
    deadline: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class Schedule:
    id: str
    name: str
    cron: str
    timezone: str
    misfire_policy: str
    enabled: bool
    target: Any
    created_at: datetime
    next_run_at: datetime | None = None
    upcoming: list[datetime] = field(default_factory=list)
    last_run_at: datetime | None = None
    last_run_id: str | None = None
    last_error: str = ""
    created: bool = False  # from put: False if it replaced one


@dataclass(frozen=True, kw_only=True)
class WebhookEvent:
    """An event a webhook received."""

    id: str
    delivery_id: str  # the sender's
    event: str
    status: str  # PENDING, STARTED, FAILED or IGNORED
    received_at: datetime
    reason: str = ""
    workflow_id: str | None = None
    payload: Any = None  # not in lists


@dataclass(frozen=True, kw_only=True)
class Webhook:
    id: str
    name: str
    provider: str
    path: str  # where the sender posts, below the server's URL
    workflow: str
    input: Any
    events: list[str]
    enabled: bool
    created_at: datetime
    updated_at: datetime
    version: int | None = None
    match: dict[str, str] = field(default_factory=dict)
    secret: str = ""  # only from create, and only if the server made it
    last_event: WebhookEvent | None = None
    last_rejected_at: datetime | None = None
    last_rejection: str = ""


@dataclass(frozen=True, kw_only=True)
class Queue:
    name: str
    concurrency_limit: int | None
    rate_limit: int | None
    rate_period_seconds: int
    tokens_per_minute: int | None
    paused: bool
    queued: int
    running: int
    updated_at: datetime


def decode(cls: type[T], data: Any) -> T:
    """Make a ``cls``, one of the types used above, from decoded JSON."""
    return cast(T, _decode(cls, data))


def _decode(hint: Any, data: Any) -> Any:
    if hint is Any:
        return data
    origin, args = get_origin(hint), get_args(hint)
    if origin in (Union, types.UnionType):  # only ever "something or None"
        return None if data is None else _decode(args[0], data)
    if origin is list:
        return [_decode(args[0], v) for v in data or ()]
    if origin is dict:
        return {k: _decode(args[1], v) for k, v in (data or {}).items()}
    if hint is datetime:
        return _parse_time(data)
    if is_dataclass(hint) and isinstance(hint, type):
        if not isinstance(data, Mapping):
            raise TypeError(f"expected a JSON object for {hint.__name__}")
        hints = _hints(hint)
        return hint(**{f.name: _decode(hints[f.name], data[f.name]) for f in fields(hint) if f.name in data})
    return data


@functools.cache
def _hints(cls: type) -> dict[str, Any]:
    return get_type_hints(cls)


def _parse_time(text: str) -> datetime:
    # Python 3.10 reads neither "Z" nor fractions other than 3 or 6 digits, and
    # Go drops trailing zeros.
    text = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), text)
    return datetime.fromisoformat(text.replace("Z", "+00:00"))
