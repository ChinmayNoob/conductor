"""Workflows as code: ordinary functions that survive the process they run in::

    from conductor_client import App, Context

    app = App("shop")

    @app.workflow("order")
    def order(ctx: Context, order_id: str):
        stock = ctx.run(reserve, order_id)
        ...

    app.serve()

``serve`` asks the server for runs to go on with, and runs them, each in a
thread. Everything about how a function is replayed is in context.py.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import logging
import os
import random
import re
import signal
import socket
import threading
import time
import typing
import uuid
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, fields
from types import FrameType
from typing import Any, TypeVar

import httpx

from . import _wire
from .context import (
    Cancelled,
    Context,
    Diverged,
    Leave,
    Lost,
    Recorded,
    Refused,
    Released,
    Suspended,
    Unwound,
    _describe,
    _plain,
)
from .errors import APIError, ConductorError, ConflictError

F = TypeVar("F", bound=Callable[..., Any])

log = logging.getLogger("conductor_client")

# How long the server may keep a request for work waiting, and how much longer
# its answer may take before the connection counts as broken.
_POLL_WAIT = 10.0
_POLL_SLACK = 10.0
_WRITE_TIMEOUT = 15.0
# A process that lost its connection asks again within three seconds, or the
# server takes it for dead. So no pause is longer than this.
_MAX_PAUSE = 2.0

_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")


@dataclass(frozen=True)
class _Workflow:
    """A function, and what it is registered as."""

    name: str
    version: int
    function: Callable[..., Any]
    description: str
    tool: bool

    def definition(self, app: str) -> dict[str, Any]:
        inputs: dict[str, Any] = {}
        for p in _inputs_of(self.function):
            if p.kind is not p.VAR_KEYWORD:
                inputs[p.name] = {"required": True} if p.default is p.empty else {}
        body = {"name": self.name, "code": {"app": app, "version": self.version}}
        return {
            **body,
            **({"description": self.description} if self.description else {}),
            **({"inputs": inputs} if inputs else {}),
            **({"tool": True} if self.tool else {}),
        }

    def call(self, ctx: Context, given: Mapping[str, Any]) -> Any:
        """Call the function with a run's input."""
        try:
            hints = typing.get_type_hints(self.function)
        except Exception:  # a name that only a type checker knows
            hints = {}
        return self.function(ctx, **{k: _convert(k, v, hints.get(k)) for k, v in given.items()})


def _inputs_of(function: Callable[..., Any]) -> list[inspect.Parameter]:
    return list(inspect.signature(function).parameters.values())[1:]


def _convert(name: str, value: Any, hint: Any) -> Any:
    """Inputs from a command line or a form are text. Where the function says
    that it wants a number, a list and so on, it gets one."""
    if not isinstance(value, str):
        return value
    wanted = [a for a in typing.get_args(hint) if a is not type(None)]
    if len(wanted) == 1 and typing.get_origin(hint) not in (list, dict):
        hint = wanted[0]  # it is optional
    hint = typing.get_origin(hint) or hint
    if hint not in (int, float, bool, list, dict):
        return value
    try:
        parsed = json.loads(value)
    except ValueError:
        parsed = None
    if hint is float and type(parsed) is int:
        return float(parsed)
    if type(parsed) is not hint:
        raise ValueError(f"input {name} must be of type {hint.__name__}, not {value!r}")
    return parsed


class App:
    """A program with workflows. Several processes can serve the same app; each
    run is with one of them at a time.

    ``url``, ``api_key`` and ``namespace`` are as for ``Client``.
    """

    def __init__(
        self,
        name: str,
        *,
        url: str | None = None,
        api_key: str | None = None,
        namespace: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        if not _NAME.fullmatch(name):
            raise ValueError(f"app {name!r} must be lowercase letters, digits, '-' or '_' (max 63)")
        self.name = name
        self._url = _wire.base_url(url)
        self._headers = _wire.headers(api_key, namespace)
        self._http = http_client
        self._workflows: dict[tuple[str, int], _Workflow] = {}
        self._stopping = threading.Event()

    def workflow(
        self, name: str | None = None, *, version: int = 1, description: str = "", tool: bool = False
    ) -> Callable[[F], F]:
        """Makes a function a workflow. Its first parameter is the Context; the
        others are the inputs of a run.

        Give it a new ``version`` when you change it in a way that running runs
        can't follow: other steps, or another order. New runs start with the
        highest version. Those that are under way need the version they began
        with, so keep the old function, under its old version, until they are
        done::

            @app.workflow("order", version=2)
            def order(ctx, order_id): ...

            @app.workflow("order", version=1)
            def order_v1(ctx, order_id): ...

        With ``tool=True`` AI tools see the workflow as a tool, over MCP.
        """

        def register(function: F) -> F:
            wf = _Workflow(
                name or function.__name__, version, function, description or _first_line(function), tool
            )
            _check(wf)
            if (wf.name, version) in self._workflows:
                raise ValueError(f"the app already has version {version} of workflow {wf.name!r}")
            self._workflows[wf.name, version] = wf
            return function

        return register

    def definitions(self) -> list[dict[str, Any]]:
        """What the server is told: the newest version of each workflow."""
        newest: dict[str, _Workflow] = {}
        for wf in self._workflows.values():
            if wf.name not in newest or wf.version > newest[wf.name].version:
                newest[wf.name] = wf
        return [wf.definition(self.name) for wf in newest.values()]

    def serve(self, *, slots: int = 10, grace: float = 25.0) -> None:
        """Run the app's workflows until the process is told to stop.

        ``slots`` is how many runs it works on at once; a run that sleeps or
        waits takes none. On SIGINT or SIGTERM, or ``stop()`` from another
        thread, it takes no more runs and hands back those it has, once their
        current steps are done, but at most ``grace`` seconds later.
        """
        if not self._workflows:
            raise ConductorError(f"app {self.name} has no workflows")
        self._stopping.clear()
        limits = httpx.Limits(max_connections=None, max_keepalive_connections=slots + 5)
        http = self._http or httpx.Client(limits=limits)
        try:
            with _signals(self._stopping):
                _Server(self, http, slots).run(grace)
        finally:
            # Not closed: a step that outlived its grace may still report.
            self._stopping.set()

    def stop(self) -> None:
        """Make ``serve`` return, as a signal does. Call it from another thread."""
        self._stopping.set()


def _check(wf: _Workflow) -> None:
    if not _NAME.fullmatch(wf.name):
        raise ValueError(f"workflow {wf.name!r} must be lowercase letters, digits, '-' or '_' (max 63)")
    if wf.version < 1:
        raise ValueError("a version is 1 or more")
    if inspect.iscoroutinefunction(wf.function) or inspect.isgeneratorfunction(wf.function):
        raise TypeError(
            f"{wf.name}: a workflow's function must be an ordinary one, not async. Its steps can be async"
        )
    parameters = list(inspect.signature(wf.function).parameters.values())
    if not parameters or parameters[0].kind not in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    ):
        raise TypeError(f"{wf.name}: the function's first parameter must be the context")
    for p in parameters[1:]:
        if p.kind in (p.POSITIONAL_ONLY, p.VAR_POSITIONAL):
            raise TypeError(f"{wf.name}: input {p.name} must be one that can be given by name")


def _first_line(function: Callable[..., Any]) -> str:
    return (inspect.getdoc(function) or "").strip().split("\n")[0]


@contextlib.contextmanager
def _signals(stopping: threading.Event) -> Iterator[None]:
    """Stop on SIGINT and SIGTERM. The second one ends the process at once."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    before: dict[signal.Signals, Any] = {}

    def restore() -> None:
        for s, handler in before.items():
            signal.signal(s, handler)

    def stop(_number: int, _frame: FrameType | None) -> None:
        log.info("stopping: finishing the current steps")
        stopping.set()
        restore()

    for s in (signal.SIGINT, signal.SIGTERM):
        before[s] = signal.signal(s, stop)
    try:
        yield
    finally:
        restore()


class _Server:
    """One ``serve``: a thread that asks for turns, and one for each turn."""

    def __init__(self, app: App, http: httpx.Client, slots: int) -> None:
        self.app = app
        self.http = http
        self.slots = slots
        self.stopping = app._stopping
        self.instance = f"{_host()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self._lock = threading.Lock()
        self._held: dict[str, _Turn] = {}  # by ID
        self._over = threading.Event()  # nobody needs the polling thread any more
        self._error: Exception | None = None

    def run(self, grace: float) -> None:
        self._register()
        poller = threading.Thread(target=self._poll_forever, name="conductor poll", daemon=True)
        poller.start()
        # In short steps: on Windows a signal doesn't interrupt a wait.
        while not self.stopping.wait(0.2) and self._error is None:
            pass
        self.stopping.set()
        if self._error is None:
            with contextlib.suppress(ConductorError):
                self._poll(wait=0)  # tells the server to send no more
        end = time.monotonic() + grace
        while self._turns() and time.monotonic() < end:
            time.sleep(0.05)
        self._over.set()
        if left := self._turns():
            log.warning("stopping with %d runs in the middle of a step; others will repeat it", len(left))
        if self._error is not None:
            raise self._error

    def _register(self) -> None:
        for definition in self.app.definitions():
            what = f"{definition['name']} version {definition['code']['version']}"
            try:
                self.send("PUT", "/v1/workflow-definitions", definition)
                log.info("serving %s", what)
            except ConflictError:
                log.warning("a newer version than %s is registered; serving its older runs", what)

    # --- Asking for turns ---

    def _turns(self) -> list[_Turn]:
        with self._lock:
            return list(self._held.values())

    def _poll_forever(self) -> None:
        pause = 0.1
        while not self._over.is_set():
            try:
                self._poll(_POLL_WAIT)
                pause = 0.1
            except APIError as e:
                if e.status_code < 500 and e.status_code != 429:
                    self._error = e  # a wrong key, or a name that is taken
                    return
                pause = self._pause(pause, e)
            except ConductorError as e:
                pause = self._pause(pause, e)
            except Exception as e:  # a bug, but no reason to leave the runs alone
                log.exception("asking for work failed")
                pause = self._pause(pause, e)

    def _pause(self, pause: float, e: Exception) -> float:
        if pause >= 1:
            log.warning("no work from the server: %s", e)
        self._over.wait(pause * random.uniform(0.8, 1.2))
        return min(pause * 2, _MAX_PAUSE)

    def _poll(self, wait: float) -> None:
        """Say what this process has, which also says that it is alive, and
        take what it is given."""
        body = {
            "app": self.app.name,
            "instance": self.instance,
            "workflows": [{"name": n, "version": v} for n, v in self.app._workflows],
            "slots": self.slots,
            "held": [{"id": t.id, "lease": t.lease} for t in self._turns()],
            "wait_seconds": wait,
            "draining": self.stopping.is_set(),
        }
        answer = self.once("POST", "/v1/code/poll", body, wait + _POLL_SLACK)
        for given in answer["turns"]:
            turn = _Turn(self, given)
            with self._lock:
                self._held[turn.id] = turn
            threading.Thread(target=turn.run, name=f"run {turn.run_id}", daemon=True).start()

    def let_go(self, turn: _Turn) -> None:
        with self._lock:
            self._held.pop(turn.id, None)

    # --- Talking to the server ---

    def once(self, method: str, path: str, body: Any, timeout: float) -> Any:
        url = self.app._url + path
        try:
            response = self.http.request(method, url, json=body, headers=self.app._headers, timeout=timeout)
        except httpx.TransportError as e:
            raise ConductorError(f"no answer from {self.app._url}: {str(e) or type(e).__name__}") from e
        if response.status_code >= 300:
            raise _wire.error_of(response.status_code, response.content)
        return response.json() if response.content else None

    def send(self, method: str, path: str, body: Any) -> Any:
        """Send something until the server has it. Everything sent this way can
        be repeated: the server knows what it had already."""
        pause = 0.05
        while True:
            try:
                return self.once(method, path, body, _WRITE_TIMEOUT)
            except APIError as e:
                if e.status_code < 500 and e.status_code != 429:
                    raise
                error: ConductorError = e
            except ConductorError as e:
                error = e
            if pause >= 1:
                log.warning("the server doesn't answer; trying again: %s", error)
            time.sleep(pause * random.uniform(0.8, 1.2))
            pause = min(pause * 2, _MAX_PAUSE)


class _Turn:
    """One turn of a run: the function from its start to where it has to wait,
    or to its end. It is the Journal of its Context."""

    def __init__(self, server: _Server, given: Mapping[str, Any]) -> None:
        self.server = server
        self.stopping = server.stopping
        self.id: str = given["id"]
        self.lease: int = given["lease"]
        self.run_id: str = given["workflow_id"]
        self._given = given
        self._path = f"/v1/code/turns/{self.id}"

    # What the Context calls, in the threads of the steps too.

    def start(self, step: Mapping[str, Any]) -> Mapping[str, Any]:
        answer: Mapping[str, Any] = self._send("/steps", step)
        return answer

    def report(self, number: int, report: Mapping[str, Any]) -> None:
        self._send(f"/steps/{number}", report)

    def _send(self, path: str, body: Mapping[str, Any]) -> Any:
        try:
            return self.server.send("POST", self._path + path, {"lease": self.lease, **body})
        except ConflictError as e:
            raise Lost(e.message) from e
        except APIError as e:
            raise Refused(f"the server refuses a step: {e.message}") from e

    def _end(self, outcome: str, **more: Any) -> Any:
        return self._send("/end", {"outcome": outcome, **more})

    def run(self) -> None:
        try:
            self._go()
        except Lost as e:
            log.warning("%s: this run goes on elsewhere, or is over: %s", self.run_id, e)
        except Leave as e:
            log.error("%s: can't end the turn: %s", self.run_id, e)
        except Exception:
            # Not the function's fault. The server gives the turn to another
            # process when it hears that this one doesn't have it.
            log.exception("%s: can't go on with this run", self.run_id)
        finally:
            self.server.let_go(self)

    def _go(self) -> None:
        given = self._given
        wf = self.server.app._workflows[given["workflow"], given["version"]]
        undoing = given["status"] != "RUNNING"
        known = {f.name for f in fields(Recorded)}
        steps = [Recorded(**{k: v for k, v in s.items() if k in known}) for s in given["steps"]]
        ctx = Context(self, steps, run_id=self.run_id, workflow=wf.name, undoing=undoing)
        log.info(
            "%s: %s %s after %d steps", self.run_id, "undoing" if undoing else "running", wf.name, len(steps)
        )
        try:
            if undoing:
                self._undo(ctx, wf)
            else:
                self._advance(ctx, wf)
        except (Diverged, Refused) as e:
            log.error("%s: %s", self.run_id, e)
            self._end("diverged", error=str(e))
        except Released:
            self._end("released")

    def _advance(self, ctx: Context, wf: _Workflow) -> None:
        try:
            result = self._call(ctx, wf)
            body, _ = _plain(result)
        except Suspended as e:
            wake = {} if e.wake_at is None else {"wake_seconds": max(e.wake_at - time.monotonic(), 0.001)}
            self._end("waiting", waiting=e.waiting, **wake)
        except Cancelled:
            self._end("failed", error="cancelled")
        except Leave:
            raise
        except BaseException as e:
            log.warning("%s: %s failed: %s", self.run_id, wf.name, e, exc_info=e)
            self._end("failed", error=_describe(e))
        else:
            if self._end("completed", result=body).get("cancelled"):
                self._end("failed", error="cancelled")
            else:
                log.info("%s: %s completed", self.run_id, wf.name)

    def _call(self, ctx: Context, wf: _Workflow) -> Any:
        """Call the function. If it was told to leave, that counts, whatever it
        makes of it."""
        try:
            result = wf.call(ctx, self._given["input"])
            ctx._finish()
        except BaseException:
            if ctx._leaving is not None:
                raise ctx._leaving from None
            ctx._settle_started()
            ctx._check_used_up()
            raise
        return result

    def _undo(self, ctx: Context, wf: _Workflow) -> None:
        """Replay the function, to learn from it how its steps are undone, and
        undo them."""
        try:
            self._call(ctx, wf)
        except (Diverged, Refused) as e:
            reason = self._given.get("error", "")
            raise Diverged(f"{reason}; and nothing could be undone: {e}") from None
        except Unwound:
            pass
        except Leave:
            raise
        except BaseException as e:
            log.debug("%s: got to where %s failed: %s", self.run_id, wf.name, e)
        ctx._undo_all()
        self._end("undone")
        log.info("%s: %s is undone", self.run_id, wf.name)


def _host() -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "-", socket.gethostname())[:60].strip("-._") or "host"
