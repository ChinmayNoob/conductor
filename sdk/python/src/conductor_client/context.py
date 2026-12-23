"""What the function of a workflow as code works with: its ``Context``.

The function runs in turns. A turn starts the function from its beginning, with
the journal: every step the run has done so far, with its result. A step that
the journal has hands its result back; the first one that it hasn't is where
the function goes on. So the function has to do the same steps in the same
order each time, and the Context checks that it does.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import random
import re
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Generic, NoReturn, Protocol, TypeVar, cast, overload

from . import _wire
from .errors import ConductorError, NotATaskError
from .specs import ContainerSpec, HTTPSpec, K8sSpec, LLMSpec, MCPSpec, SandboxSpec

T = TypeVar("T")
Duration = str | float | timedelta

log = logging.getLogger("conductor_client")

# The server's limits (pkg/workflow/code.go), and one of our own: every turn
# reads the whole journal.
MAX_STEPS = 10_000
MAX_RESULT_BYTES = 256 << 10
MAX_JOURNAL_BYTES = 16 << 20
# A step that is to be tried again sooner than this is waited for right here.
# For longer than that the run gives its place to others.
WAIT_HERE = 10.0
MAX_RETRY_DELAY = 3600.0
# How many started steps of one run are under way at once.
PARALLEL = 32
_CALL_LENGTH = 200


class StepFailed(ConductorError):
    """A step failed, and will not be tried again.

    The same exception is raised when the function is replayed. ``error`` is
    what went wrong, as text: the original exception isn't kept.
    """

    def __init__(self, step: str, error: str) -> None:
        super().__init__(step, error)
        self.step = step
        self.error = error

    def __str__(self) -> str:
        return f"step {self.step} failed: {self.error}"


class PermanentError(Exception):
    """Raise this in a step to have it fail at once, without more tries."""


@dataclass(frozen=True, kw_only=True)
class Decision:
    """How an approval went. It is true if it was approved."""

    approved: bool
    by: str = ""  # the API key that decided
    comment: str = ""
    timed_out: bool = False

    def __bool__(self) -> bool:
        return self.approved


@dataclass(frozen=True, kw_only=True)
class TaskResult:
    """What a task on a worker came to."""

    output: str
    outputs: dict[str, str]


@dataclass(frozen=True, kw_only=True)
class CurrentStep:
    """The step that a function runs as."""

    run_id: str
    name: str
    number: int
    attempt: int  # from 1

    @property
    def idempotency_key(self) -> str:
        """The same for every attempt of this step, and for no other step.

        A step can run twice, if its process dies before the result is
        recorded. A payment provider, say, recognises the second call by this.
        """
        return f"{self.run_id}:{self.number}"


_current: ContextVar[CurrentStep | None] = ContextVar("conductor_step", default=None)


def current_step() -> CurrentStep:
    """The step that is running, for the functions that ``ctx.run`` calls."""
    step = _current.get()
    if step is None:
        raise NotATaskError("there is no current step: this function wasn't called by ctx.run or ctx.start")
    return step


# --- Reasons to leave the function ---
#
# None of these is an Exception, so that a workflow's own "except Exception"
# doesn't catch them.


class Leave(BaseException):
    """The function is left, and this is why."""


class Suspended(Leave):
    """It has to wait. The next turn comes when the steps have ended, or when
    it is time to try one of them again."""

    def __init__(self, waiting: list[int], wake_at: float | None) -> None:
        super().__init__()
        self.waiting = waiting
        self.wake_at = wake_at  # on the monotonic clock


class Cancelled(Leave):
    """The run was cancelled."""


class Released(Leave):
    """This process stops. Another one goes on."""


class Lost(Leave):
    """The turn isn't ours any more: the run was cancelled for good, or we were
    taken for dead."""


class Unwound(Leave):
    """The run is to be undone, and the function got as far as it had come."""


class Diverged(Leave):
    """The function doesn't do what the journal says it did."""


class Refused(Leave):
    """The server doesn't take a step, and never will."""


# --- The journal ---


class Journal(Protocol):
    """Writes down what happens to a run. Each call returns when the server has
    it, however long that takes."""

    stopping: threading.Event

    def start(self, step: Mapping[str, Any]) -> Mapping[str, Any]: ...

    def report(self, number: int, report: Mapping[str, Any]) -> None: ...


@dataclass
class Recorded:
    """A step as the journal has it."""

    number: int
    kind: str
    name: str
    status: str
    attempt: int = 0
    failures: int = 0
    call: str = ""
    args_hash: str = ""
    has_undo: bool = False
    result: Any = None
    error: str = ""
    retry_in_seconds: float = 0.0
    inherited: bool = False


# Statuses of a step that was done, even if it was undone since.
_DONE = ("COMPLETED", "COMPENSATING", "COMPENSATED", "COMPENSATION_FAILED")


class Handle(Generic[T]):
    """A step that was started. ``result()`` waits for it."""

    def __init__(self, ctx: Context, number: int, name: str) -> None:
        self._ctx = ctx
        self._number = number
        self.name = name
        self._thread: threading.Thread | None = None
        self._state = "pending"  # pending, done, failed or left
        self._value: Any = None
        self._error = ""
        self._leave: Leave | None = None
        self._wake_at: float | None = None
        self._awaited = False
        self._convert: Callable[[Any], Any] = lambda value: value

    def result(self) -> T:
        """The step's result. Raises StepFailed if it failed."""
        self._ctx._wait_for([self])
        return self._get()

    def _get(self) -> T:
        self._awaited = True
        if self._state == "failed":
            raise StepFailed(self.name, self._error)
        return cast(T, self._convert(self._value))

    def _done(self, value: Any) -> None:
        self._state, self._value = "done", value

    def _failed(self, error: str) -> None:
        self._state, self._error = "failed", error

    def _left(self, why: Leave) -> None:
        self._state, self._leave = "left", why


@dataclass(frozen=True)
class _Undo:
    number: int
    name: str
    function: Callable[[Any], Any]
    result: Any
    retries: int
    retry_delay: float
    timeout: float | None


@dataclass
class _Call:
    """A function that a step calls, and how."""

    function: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: Mapping[str, Any]
    retries: int
    retry_delay: float
    timeout: float | None
    at_most_once: bool
    body: dict[str, Any] = field(default_factory=dict)


class Context:
    """Passed to the function of a workflow, as its first argument.

    What the function does through it happens once, however often the function
    is started again. So everything that touches the world, or that may come
    out differently the next time, belongs in a step: network calls, files, the
    time, random numbers. What is left, the loops and ifs between the steps,
    has to go the same way every time.
    """

    def __init__(
        self,
        journal: Journal,
        steps: Sequence[Recorded],
        *,
        run_id: str,
        workflow: str,
        undoing: bool = False,
    ) -> None:
        self.run_id = run_id
        self.workflow = workflow
        self._journal = journal
        self._recorded = {s.number: s for s in steps}
        self._undoing = undoing
        self._thread = threading.get_ident()
        self._next = 0
        self._uuids = 0
        self._names: set[str] = set()
        self._handles: list[Handle[Any]] = []
        self._undos: list[_Undo] = []
        self._leaving: Leave | None = None
        self._parallel = threading.Semaphore(PARALLEL)
        self._lock = threading.Lock()
        self._bytes = sum(len(_json(s.result)) for s in steps if s.result is not None)
        self.random = random.Random(run_id)
        """Random numbers that are the same in every replay."""

    @property
    def replaying(self) -> bool:
        """Whether the next step is in the journal already. Useful to print or
        log something only once: ``if not ctx.replaying: ...``"""
        return self._next in self._recorded

    # --- Steps ---

    @overload
    def run(
        self,
        function: Callable[..., Awaitable[T]],
        *args: Any,
        name: str | None = ...,
        retries: int = ...,
        retry_delay: Duration = ...,
        timeout: Duration | None = ...,
        at_most_once: bool = ...,
        undo: Callable[[Any], Any] | None = ...,
        **kwargs: Any,
    ) -> T: ...
    @overload
    def run(
        self,
        function: Callable[..., T],
        *args: Any,
        name: str | None = ...,
        retries: int = ...,
        retry_delay: Duration = ...,
        timeout: Duration | None = ...,
        at_most_once: bool = ...,
        undo: Callable[[Any], Any] | None = ...,
        **kwargs: Any,
    ) -> T: ...
    def run(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        """Call ``function(*args, **kwargs)`` as a step, and return its result.

        Once the result is recorded, the function is not called again for this
        run. Until then it can be: if the process dies in the middle, the next
        one calls it again. ``current_step().idempotency_key`` helps where that
        matters; with ``at_most_once`` the step fails instead.

        The result has to be something JSON can say, at most 256 KiB of it, and
        comes back the way JSON makes it: a tuple as a list, for example.

        If the function raises, it is called again up to ``retries`` times (3),
        after ``retry_delay`` (1 second), then twice that, and so on, at most
        an hour. Then the step fails and StepFailed is raised here. A
        PermanentError is not retried. An attempt that takes longer than
        ``timeout`` counts as failed; Python can't stop a thread, so what an
        ordinary function was doing goes on in the background, while an async
        one is cancelled.

        ``undo`` is called with the result if the run fails or is cancelled
        later on. The steps are undone in reverse order.

        ``name`` is what the step is called; by default, as its function is.
        A second step of the same name becomes ``pack-2``, and so on.
        """
        return self._start_run(function, args, kwargs, here=True).result()

    @overload
    def start(
        self,
        function: Callable[..., Awaitable[T]],
        *args: Any,
        name: str | None = ...,
        retries: int = ...,
        retry_delay: Duration = ...,
        timeout: Duration | None = ...,
        at_most_once: bool = ...,
        undo: Callable[[Any], Any] | None = ...,
        **kwargs: Any,
    ) -> Handle[T]: ...
    @overload
    def start(
        self,
        function: Callable[..., T],
        *args: Any,
        name: str | None = ...,
        retries: int = ...,
        retry_delay: Duration = ...,
        timeout: Duration | None = ...,
        at_most_once: bool = ...,
        undo: Callable[[Any], Any] | None = ...,
        **kwargs: Any,
    ) -> Handle[T]: ...
    def start(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Handle[Any]:
        """Like ``run``, but don't wait: the function runs in a thread of its
        own. Get the result with ``.result()``, or several with ``gather``."""
        return self._start_run(function, args, kwargs, here=False)

    def gather(self, *handles: Handle[Any]) -> list[Any]:
        """Wait for all of these steps and return their results, in this order.
        If some failed, StepFailed is raised for the first of them, once all
        have ended."""
        self._wait_for(handles)
        for h in handles:
            h._awaited = True
        return [h._get() for h in handles]

    def sleep(self, duration: Duration) -> None:
        """Wait for a while: seconds, a timedelta, or text such as "90s",
        "1h 30m" or "3 days".

        Nothing is kept waiting for it, no process and no connection: the run
        goes on wherever there is a process when the time has come."""
        self._remote("sleep", "sleep", f"sleep({duration})", "", seconds=seconds_of(duration)).result()

    def wait_for_approval(
        self, message: str, *, timeout: Duration | None = None, name: str = "approval"
    ) -> Decision:
        """Wait until a person approves or rejects, for example with
        ``conductorctl workflow approve <run> approval``. Without an answer
        after ``timeout`` it counts as not approved."""
        handle = self._remote(
            "approval",
            name,
            f"wait_for_approval({_short(message)})",
            _digest(message),
            message=message,
            seconds=_optional_seconds(timeout),
        )
        handle._convert = lambda value: Decision(**value)
        return cast(Decision, handle.result())

    def wait_for_signal(
        self, signal: str, *, timeout: Duration | None = None, name: str | None = None
    ) -> dict[str, Any] | None:
        """Wait for data from outside: ``client.runs.signal(run, signal, {...})``.
        One that came before is kept until it is asked for. Returns the data,
        or None after ``timeout``."""
        handle = self._remote(
            "signal",
            name or _name_from(signal),
            f"wait_for_signal({_short(signal)})",
            _digest(signal),
            signal=signal,
            seconds=_optional_seconds(timeout),
        )
        return cast("dict[str, Any] | None", handle.result())

    def task(self, command: str | None = None, **settings: Any) -> TaskResult:
        """Run a task on one of Conductor's workers and wait for it: a shell
        command, a container, a Kubernetes job, an HTTP request, a model call
        or code in a sandbox. No process of yours waits meanwhile. See ``start_task``."""
        return self.start_task(command, **settings).result()

    def start_task(
        self,
        command: str | None = None,
        *,
        http: HTTPSpec | None = None,
        container: ContainerSpec | None = None,
        k8s: K8sSpec | None = None,
        llm: LLMSpec | None = None,
        mcp: MCPSpec | None = None,
        sandbox: SandboxSpec | None = None,
        env: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        queue: str | None = None,
        priority: int | None = None,
        max_retries: int | None = None,
        retry_delay_seconds: int | None = None,
        timeout_seconds: int | None = None,
        name: str = "task",
        undo: Callable[[Any], Any] | None = None,
    ) -> Handle[TaskResult]:
        """Submit a task and don't wait for it. The settings are those of
        ``client.tasks.submit``. ``undo`` is called with the TaskResult."""
        body = _wire.task_body(
            _wire.given(
                command=command,
                http=http,
                container=container,
                k8s=k8s,
                llm=llm,
                mcp=mcp,
                sandbox=sandbox,
                env=env,
                labels=labels,
                queue=queue,
                priority=priority,
                max_retries=max_retries,
                retry_delay_seconds=retry_delay_seconds,
                timeout_seconds=timeout_seconds,
            )
        )
        what = command if command is not None else body["type"]
        handle = self._remote("task", name, f"task({_short(what)})", _digest(body), undo=undo, task=body)
        handle._convert = lambda value: TaskResult(**value)
        return cast("Handle[TaskResult]", handle)

    def now(self) -> datetime:
        """The time, in UTC. It is a step, so it stays the same in replays."""
        return datetime.fromisoformat(self.run(_utc_now, name="now"))

    def uuid(self) -> uuid.UUID:
        """A new UUID that stays the same in replays."""
        self._check()
        self._uuids += 1
        return uuid.uuid5(uuid.UUID(self.run_id), str(self._uuids))

    # --- How it works ---

    def _check(self) -> None:
        """Every operation begins with this."""
        if _current.get() is not None:
            raise RuntimeError("a step can't have steps of its own: use ctx only in the workflow's function")
        if threading.get_ident() != self._thread:
            raise RuntimeError("ctx can only be used in the thread that runs the workflow's function")
        if self._leaving is not None:
            raise self._leaving

    def _leave(self, why: Leave) -> NoReturn:
        """Leave the function. Whatever it still tries on its way out, in a
        finally block for example, gets the same answer."""
        self._leaving = self._leaving or why
        raise self._leaving

    def _take(self, kind: str, name: str, call: str, args_hash: str) -> tuple[int, str, Recorded | None]:
        """The place in the journal of the next step, and what is there."""
        self._check()
        number = self._next
        if number >= MAX_STEPS:
            self._leave(Refused(f"a run has at most {MAX_STEPS} steps"))
        self._next += 1
        base, n = name[:90], 1
        while name in self._names:
            n += 1
            name = f"{base}-{n}"
        self._names.add(name)
        found = self._recorded.get(number)
        if found is not None:
            same_args = not found.args_hash or not args_hash or found.args_hash == args_hash
            if found.kind != kind or found.name != name or not same_args:
                self._diverge(number, call, found.call or found.name)
        return number, name, found

    def _diverge(self, number: int, call: str, recorded: str) -> NoReturn:
        self._leave(
            Diverged(
                f"the code no longer matches what this run has done: step {number + 1} is now {call}, "
                f"but the run did {recorded} there. Give the changed function a new version, "
                "or keep everything that isn't the same in every replay inside of steps"
            )
        )

    def _start_run(
        self, function: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any], *, here: bool
    ) -> Handle[Any]:
        options: dict[str, Any] = {"retries": 3, "retry_delay": 1.0, "timeout": None, "at_most_once": False}
        options.update({k: kwargs.pop(k) for k in tuple(options) if k in kwargs})
        given, undo = kwargs.pop("name", None), kwargs.pop("undo", None)
        name = _name_from(given or _function_name(function))
        call = _Call(
            function,
            args,
            kwargs,
            retries=0 if options["at_most_once"] else int(options["retries"]),
            retry_delay=seconds_of(options["retry_delay"]),
            timeout=_optional_seconds(options["timeout"]) or None,
            at_most_once=bool(options["at_most_once"]),
        )
        text = _call_text(given or _function_name(function), args, kwargs)
        args_hash = _digest([args, kwargs])
        number, name, found = self._take("run", name, text, args_hash)
        call.body = {
            "number": number,
            "kind": "run",
            "name": name,
            "call": text,
            "args_hash": args_hash,
            "has_undo": undo is not None,
        }
        handle: Handle[Any] = Handle(self, number, name)
        self._handles.append(handle)
        self._settle(handle, found)
        if undo is not None:
            self._remember(handle, found, undo, call.retries, call.retry_delay, call.timeout)
        if handle._state != "pending" or self._undoing:
            return handle
        if self._journal.stopping.is_set():
            self._leave(Released())
        if here:
            self._perform(handle, call, found)
            return handle
        self._parallel.acquire()

        def perform() -> None:
            try:
                self._perform(handle, call, found)
            finally:
                self._parallel.release()

        handle._thread = threading.Thread(target=perform, name=f"step {name}", daemon=True)
        handle._thread.start()
        return handle

    def _remote(
        self,
        kind: str,
        name: str,
        call: str,
        args_hash: str,
        *,
        undo: Callable[[Any], Any] | None = None,
        **settings: Any,
    ) -> Handle[Any]:
        """A step that goes on without this process."""
        number, name, found = self._take(kind, _name_from(name), call, args_hash)
        handle: Handle[Any] = Handle(self, number, name)
        self._handles.append(handle)
        self._settle(handle, found)
        if undo is not None:
            wrapped = undo
            self._remember(handle, found, lambda value: wrapped(TaskResult(**value)), 3, 1.0, None)
        if found is not None or self._undoing:
            return handle
        if self._journal.stopping.is_set():
            self._leave(Released())
        body = {"number": number, "kind": kind, "name": name, "call": call, "args_hash": args_hash}
        try:
            self._begin({**body, "has_undo": undo is not None, **settings})
        except Leave as why:
            self._leave(why)
        return handle

    def _settle(self, handle: Handle[Any], found: Recorded | None) -> None:
        """Give a step the end that the journal has for it, if it has one."""
        if found is None:
            return
        if found.status in _DONE:
            handle._done(found.result)
        elif found.status == "FAILED" and found.kind in ("approval", "signal"):
            handle._done(found.result)  # not a failure: the answer was no, or none came
        elif found.status == "FAILED":
            handle._failed(found.error)

    def _remember(
        self,
        handle: Handle[Any],
        found: Recorded | None,
        undo: Callable[[Any], Any],
        retries: int,
        retry_delay: float,
        timeout: float | None,
    ) -> None:
        """Note how to undo a step, if that is still to be done."""
        if not self._undoing or found is None or found.inherited:
            return
        if found.status in ("COMPLETED", "COMPENSATING"):
            self._undos.append(
                _Undo(found.number, handle.name, undo, found.result, retries, retry_delay, timeout)
            )

    def _begin(self, body: Mapping[str, Any]) -> None:
        """Write down that a step begins, and make sure that it may."""
        answer = self._journal.start(body)
        if answer.get("cancelled"):
            raise Cancelled
        if answer.get("conflict"):
            self._diverge(body["number"], body["call"], answer["conflict"])

    def _perform(self, handle: Handle[Any], call: _Call, found: Recorded | None) -> None:
        """Call a step's function until it is done, or has failed for good.
        For a started step this runs in a thread, so all that comes of it is
        left in the handle."""
        try:
            self._try(handle, call, found)
        except Leave as why:
            handle._left(why)

    def _try(self, handle: Handle[Any], call: _Call, found: Recorded | None) -> None:
        number, attempt, failures = handle._number, 0, 0
        due = 0.0
        if found is not None:
            attempt, failures = found.attempt, found.failures
            due = time.monotonic() + found.retry_in_seconds
            if call.at_most_once and attempt > failures:
                error = "it was interrupted: nobody knows whether it was done, and it may not be done twice"
                self._journal.report(number, {"status": "FAILED", "error": error, "failures": failures})
                handle._failed(error)
                return
        while True:
            wait = due - time.monotonic()
            if wait > WAIT_HERE:
                handle._wake_at = due
                return
            if wait > 0 and self._journal.stopping.wait(wait):
                raise Released
            attempt += 1
            self._begin({**call.body, "attempt": attempt})
            step = CurrentStep(run_id=self.run_id, name=handle.name, number=number, attempt=attempt)
            try:
                result = _call(call.function, call.args, call.kwargs, step, call.timeout)
                body = self._encode(result)
            except BaseException as e:  # sys.exit() too: the step isn't the process
                failures += 1
                error = _describe(e)
                if failures > call.retries or isinstance(e, PermanentError):
                    log.warning("%s: step %s failed: %s", self.run_id, handle.name, error, exc_info=e)
                    self._journal.report(number, {"status": "FAILED", "error": error, "failures": failures})
                    handle._failed(error)
                    return
                delay = min(call.retry_delay * 2 ** min(failures - 1, 30), MAX_RETRY_DELAY)
                log.info(
                    "%s: step %s failed and will be tried again in %gs: %s",
                    self.run_id,
                    handle.name,
                    delay,
                    error,
                )
                due = time.monotonic() + delay
                self._journal.report(
                    number,
                    {"status": "RUNNING", "error": error, "failures": failures, "retry_in_seconds": delay},
                )
                continue
            self._journal.report(number, {"status": "COMPLETED", "result": body, "failures": failures})
            handle._done(body)
            return

    def _encode(self, result: Any) -> Any:
        """The result as it will be read back, so that the first run of the
        function sees the same as every replay."""
        body, text = _plain(result)
        with self._lock:
            self._bytes += len(text)
            total = self._bytes
        if total > MAX_JOURNAL_BYTES:
            raise PermanentError(
                f"all results of this run together have more than {MAX_JOURNAL_BYTES >> 20} MiB: "
                "keep large data elsewhere, and return where it is"
            )
        return body

    def _wait_for(self, handles: Sequence[Handle[Any]]) -> None:
        """Return when all of these have ended. If one needs longer than this
        turn, leave the function: the next turn gets back to here."""
        self._check()
        for h in handles:
            if h._ctx is not self:
                raise ValueError("this step belongs to another run")
            self._join(h)
        pending = [h for h in handles if h._state == "pending"]
        if not pending:
            return
        if self._undoing:
            self._leave(Unwound())
        # What was started here goes on to its end, or it would be done again.
        for h in self._handles:
            self._join(h)
        wakes = [h._wake_at for h in pending if h._wake_at is not None]
        self._leave(Suspended([h._number for h in pending], min(wakes) if wakes else None))

    def _join(self, handle: Handle[Any]) -> None:
        if handle._thread is not None:
            handle._thread.join()
            handle._thread = None
        if handle._leave is not None:
            for h in self._handles:
                if h._thread is not None:
                    h._thread.join()
            self._leave(handle._leave)

    def _finish(self) -> None:
        """The function has ended. Wait for the steps that it started and never
        asked about, and check that it did all that the journal has."""
        rest = [h for h in self._handles if not h._awaited]
        self._wait_for(rest)
        self._check_used_up()
        for h in rest:
            h._get()

    def _settle_started(self) -> None:
        """The function failed. What it has started goes on to its end, so that
        the journal says what became of it."""
        for h in self._handles:
            self._join(h)

    def _check_used_up(self) -> None:
        if self._undoing:
            return
        left = min((n for n in self._recorded if n >= self._next), default=None)
        if left is not None:
            step = self._recorded[left]
            self._diverge(left, "the end of the function", step.call or step.name)

    def _undo_all(self) -> None:
        """Undo the steps, the last one first."""
        known = {u.number for u in self._undos}
        for s in self._recorded.values():
            done = s.has_undo and not s.inherited and s.status in ("COMPLETED", "COMPENSATING")
            if done and s.number not in known:
                error = "the function didn't get to this step again, and only it knows how to undo it"
                self._journal.report(s.number, {"status": "COMPENSATION_FAILED", "error": error})
        for undo in sorted(self._undos, key=lambda u: u.number, reverse=True):
            self._undo(undo)

    def _undo(self, undo: _Undo) -> None:
        failures = 0
        while True:
            if self._journal.stopping.is_set():
                raise Released
            self._journal.report(undo.number, {"status": "COMPENSATING"})
            step = CurrentStep(
                run_id=self.run_id, name=f"undo {undo.name}", number=undo.number, attempt=failures + 1
            )
            try:
                _call(undo.function, (undo.result,), {}, step, undo.timeout)
            except BaseException as e:
                failures += 1
                error = _describe(e)
                if failures > undo.retries or isinstance(e, PermanentError):
                    log.error("%s: step %s can't be undone: %s", self.run_id, undo.name, error, exc_info=e)
                    self._journal.report(undo.number, {"status": "COMPENSATION_FAILED", "error": error})
                    return
                log.info("%s: undoing step %s failed: %s", self.run_id, undo.name, error)
                self._journal.stopping.wait(min(undo.retry_delay * 2 ** min(failures - 1, 30), WAIT_HERE))
                continue
            self._journal.report(undo.number, {"status": "COMPENSATED"})
            return


# --- Helpers ---


def _call(
    function: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    step: CurrentStep,
    timeout: float | None,
) -> Any:
    """Call a step's function, sync or async, and give up after ``timeout``."""

    def call() -> Any:
        token = _current.set(step)
        try:
            result = function(*args, **kwargs)
            if inspect.isawaitable(result):
                return asyncio.run(_within(result, timeout))
            return result
        finally:
            _current.reset(token)

    if timeout is None or inspect.iscoroutinefunction(function):
        return call()
    outcome: list[tuple[Any, BaseException | None]] = []

    def run() -> None:
        try:
            outcome.append((call(), None))
        except BaseException as e:
            outcome.append((None, e))

    thread = threading.Thread(target=run, name=f"step {step.name}", daemon=True)
    thread.start()
    thread.join(timeout)
    if not outcome:
        raise TimeoutError(f"no result after {timeout:g} seconds")
    result, error = outcome[0]
    if error is not None:
        raise error
    return result


async def _within(awaitable: Awaitable[Any], timeout: float | None) -> Any:
    try:
        return await asyncio.wait_for(awaitable, timeout)
    except asyncio.TimeoutError as e:
        if timeout is None or str(e):
            raise
        raise TimeoutError(f"no result after {timeout:g} seconds") from None


def _json(value: Any) -> str:
    return json.dumps(value, allow_nan=False, ensure_ascii=False, separators=(",", ":"))


def _plain(value: Any) -> tuple[Any, str]:
    """A value as JSON makes it, and the JSON."""
    try:
        text = _json(value)
    except (TypeError, ValueError) as e:
        raise PermanentError(f"the result can't be written as JSON: {e}") from None
    size = len(text.encode("utf-8", "replace"))
    if size > MAX_RESULT_BYTES:
        raise PermanentError(
            f"the result has {size} bytes as JSON, and at most {MAX_RESULT_BYTES} are kept: "
            "store it elsewhere, and return where it is"
        )
    return json.loads(text), text


def _digest(value: Any) -> str:
    """Tells values apart, or is empty for what JSON can't say."""
    try:
        text = json.dumps(value, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        return ""
    return hashlib.sha256(text.encode()).hexdigest()[:32]


def _describe(e: BaseException) -> str:
    if isinstance(e, PermanentError):
        return str(e) or "PermanentError"
    return f"{type(e).__name__}: {e}" if str(e) else type(e).__name__


def _short(value: Any, length: int = 80) -> str:
    text = repr(value)
    return text if len(text) <= length else text[: length - 1] + "…"


def _call_text(name: str, args: Sequence[Any], kwargs: Mapping[str, Any]) -> str:
    parts = [_short(a) for a in args] + [f"{k}={_short(v)}" for k, v in kwargs.items()]
    text = f"{name}({', '.join(parts)})"
    return text if len(text) <= _CALL_LENGTH else text[: _CALL_LENGTH - 2] + "…)"


def _function_name(function: Any) -> str:
    while hasattr(function, "func"):  # functools.partial
        function = function.func
    name = getattr(function, "__name__", None) or type(function).__name__
    return "step" if name == "<lambda>" else str(name)


def _name_from(text: str) -> str:
    """A name for a step, of the characters that one may have."""
    name = re.sub(r"[^A-Za-z0-9_.-]+", "_", text).lstrip(".-")[:100]
    if not name:
        raise ValueError(f"{text!r} can't be the name of a step")
    return name


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


_UNITS = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0, "w": 604800.0}
_WORDS = {
    "sec": "s",
    "second": "s",
    "min": "m",
    "minute": "m",
    "hour": "h",
    "hr": "h",
    "day": "d",
    "week": "w",
}
_PART = re.compile(r"\s*(\d+(?:\.\d+)?)\s*([a-z]+)\s*,?")


def seconds_of(duration: Duration) -> float:
    """Seconds, from a number, a timedelta, or text such as "1h 30m" or "3 days"."""
    if isinstance(duration, timedelta):
        total = duration.total_seconds()
    elif isinstance(duration, str):
        total, at, text = 0.0, 0, duration.strip().lower()
        while at < len(text):
            part = _PART.match(text, at)
            unit = part and (part[2] if part[2] in _UNITS else _WORDS.get(part[2].removesuffix("s"), ""))
            if not part or not unit:
                raise ValueError(f'{duration!r} is not a duration like "90s", "1h 30m" or "3 days"')
            total += float(part[1]) * _UNITS[unit]
            at = part.end()
        if not text:
            raise ValueError("a duration is empty")
    else:
        total = float(duration)
    return max(total, 0.0)


def _optional_seconds(duration: Duration | None) -> float:
    if duration is None:
        return 0.0  # no limit
    # 0 would be no limit.
    return max(seconds_of(duration), 0.001)
