"""Workflows as code against a real server, with processes that are killed.
Runs only with CONDUCTOR_URL (and CONDUCTOR_API_KEY) set."""

from __future__ import annotations

import contextlib
import ctypes
import os
import random
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest

from conductor_client import App, Client, Context, NotFoundError, Run, StepFailed

pytestmark = pytest.mark.skipif(not os.environ.get("CONDUCTOR_URL"), reason="CONDUCTOR_URL is not set")


@pytest.fixture
def client() -> Iterator[Client]:
    with Client() as c:
        yield c


@pytest.fixture
def app() -> App:
    return App(f"app-{uuid.uuid4().hex[:12]}")


@pytest.fixture
def name() -> str:
    return f"code-{uuid.uuid4().hex[:12]}"


@contextlib.contextmanager
def serving(app: App, **options: Any) -> Iterator[None]:
    thread = threading.Thread(target=app.serve, kwargs=options, daemon=True)
    thread.start()
    try:
        yield
    finally:
        app.stop()
        thread.join(30)
    assert not thread.is_alive()


def start(client: Client, workflow: str, given: dict[str, Any] | None = None) -> Run:
    """Start a run, once the app has registered the workflow."""
    registered(client, workflow)
    return client.runs.start(workflow, given or {})


def registered(client: Client, workflow: str, version: int = 1) -> None:
    def is_there() -> bool:
        with contextlib.suppress(NotFoundError):
            code = client.workflows.get(workflow).code
            return code is not None and code.version == version
        return False

    until(is_there)


def until(check: Callable[[], Any], seconds: float = 20) -> Any:
    deadline = time.monotonic() + seconds
    while not (result := check()):
        assert time.monotonic() < deadline, "it took too long"
        time.sleep(0.05)
    return result


def names(run: Run) -> list[str]:
    return [f"{s.name} {s.status}" for s in run.steps]


# --- Everything together ---


def test_an_order(client: Client, app: App, name: str) -> None:
    @app.workflow(name)
    def order(ctx: Context, order_id: str) -> Any:
        """Ship an order."""
        parcels = ctx.run(lambda: [f"{order_id}-{n}" for n in range(2)], name="reserve")
        packed = ctx.gather(*(ctx.start(lambda p: p.upper(), p, name="pack") for p in parcels))
        decision = ctx.wait_for_approval("Ship it?", timeout="1h")
        address = ctx.wait_for_signal("address")
        built = ctx.task("echo hi", name="ship")
        ctx.sleep(0.3)
        assert address is not None
        return [packed, decision.approved, decision.comment, address["street"], built.output.strip()]

    with serving(app):
        run = start(client, name, {"order_id": "7"})
        until(lambda: [a for a in client.runs.approvals() if a.workflow_id == run.id])
        waiting = client.runs.get(run.id)
        assert waiting.code is not None
        assert (waiting.code.state, waiting.code.turn) in (("waiting", 1), ("running", 1))
        client.runs.signal(run.id, "address", {"street": "Main St"})
        client.runs.approve(run.id, "approval", "go")
        done = client.runs.wait(run.id, timeout=30)
    assert done.status == "COMPLETED", done
    assert done.code is not None
    assert done.code.result == [["7-0", "7-1"], True, "go", "Main St", "hi"]
    assert [s.kind for s in done.steps] == ["run"] * 3 + ["approval", "signal", "task", "sleep"]
    assert done.steps[1].call == "pack('7-0')"

    history = client.runs.history(run.id, limit=1000).entries
    packing = next(e for e in history if e.step == "pack" and e.event == "step.started")
    then = client.runs.get(run.id, at=packing.seq)
    assert then.step("pack").status == "RUNNING"
    assert "approval" not in [s.name for s in then.steps]  # nobody knew of it yet


@pytest.mark.usefixtures("sandbox_worker")
def test_code_that_nobody_reviewed(client: Client, app: App, name: str) -> None:
    @app.workflow(name)
    def careful(ctx: Context) -> Any:
        made = ctx.task(sandbox={"code": "open('n', 'w').write('41')"}, name="make")
        try:
            ctx.task(sandbox={"code": "1 / 0"}, name="broken")
        except StepFailed as failed:
            why = str(failed)
        used = ctx.task(
            sandbox={"code": "print(int(open('n').read()) + 1)", "files_from": made.outputs["files"]},
            name="use",
        )
        return [used.outputs["stdout"], "status 1" in why]

    with serving(app):
        done = client.runs.wait(start(client, name).id, timeout=120)
    assert done.code is not None
    assert done.code.result == ["42", True], done


def test_undoing_and_forking(client: Client, app: App, name: str) -> None:
    done: list[str] = []
    fixed = False

    @app.workflow(name)
    def trip(ctx: Context) -> str:
        ctx.run(lambda: done.append("hotel"), name="hotel", undo=lambda _: done.append("cancel hotel"))
        ctx.run(lambda: done.append("flight"), name="flight", undo=lambda _: done.append("cancel flight"))

        def pay() -> None:
            if not fixed:
                raise ValueError("card declined")
            done.append("pay")

        ctx.run(pay, retries=1, retry_delay=0.01)
        return "bon voyage"

    with serving(app):
        run = client.runs.wait(start(client, name).id, timeout=30)
        assert run.status == "FAILED"
        assert run.error_message == "StepFailed: step pay failed: ValueError: card declined"
        assert done == ["hotel", "flight", "cancel flight", "cancel hotel"]
        assert names(run) == ["hotel COMPENSATED", "flight COMPENSATED", "pay FAILED"]
        assert run.steps[2].attempt == 2

        # All of it was undone, so a fork does all of it again.
        fixed = True
        done.clear()
        fork = client.runs.wait(client.runs.fork(run.id, "pay").id, timeout=30)
        assert fork.status == "COMPLETED"
        assert done == ["hotel", "flight", "pay"]
        # Of one that worked, the steps before it are taken over.
        done.clear()
        fork = client.runs.wait(client.runs.fork(fork.id, "pay").id, timeout=30)
        assert fork.code is not None
        assert (fork.code.result, done) == ("bon voyage", ["pay"])


def test_cancelling_a_run_that_sleeps(client: Client, app: App, name: str) -> None:
    undone: list[int] = []

    @app.workflow(name)
    def nap(ctx: Context) -> None:
        ctx.run(int, "7", name="lock", undo=undone.append)
        ctx.sleep("3 days")

    with serving(app):
        run = start(client, name)
        until(lambda: (c := client.runs.get(run.id).code) and c.state == "waiting")
        client.runs.cancel(run.id)
        cancelled = client.runs.wait(run.id, timeout=30)
    assert cancelled.status == "CANCELLED"
    assert names(cancelled) == ["lock COMPENSATED", "sleep CANCELLED"]
    assert undone == [7]


def test_versions(client: Client, name: str) -> None:
    """A deployment: runs under way finish with the code they began with."""
    old, new = App(name), App(name)

    def first(ctx: Context) -> str:
        ctx.run(lambda: 1, name="one")
        ctx.wait_for_signal("go")
        return "old"

    def second(ctx: Context) -> str:
        ctx.run(lambda: 2, name="two")
        return "new"

    old.workflow(name, version=1)(first)
    new.workflow(name, version=2)(second)
    with serving(old):
        run = start(client, name)
        until(lambda: (c := client.runs.get(run.id).code) and c.state == "waiting")
    with serving(new):
        registered(client, name, version=2)
        later = client.runs.wait(client.runs.start(name).id, timeout=30)
        assert later.code is not None
        assert later.code.result == "new"
        client.runs.signal(run.id, "go", {})
        time.sleep(1)
        waits = client.runs.get(run.id).code
        assert waits is not None
        assert (waits.state, waits.version) == ("queued", 1)  # for a process with version 1
        with serving(old):
            done = client.runs.wait(run.id, timeout=30)
            assert client.workflows.get(name).version == 2  # still the latest
    assert done.code is not None
    assert done.code.result == "old"


def test_changed_code_without_a_new_version(client: Client, name: str) -> None:
    called: list[str] = []

    def before(ctx: Context) -> None:
        ctx.run(lambda: 1, name="one")
        ctx.wait_for_signal("go")

    def after(ctx: Context) -> None:
        ctx.run(lambda: called.append("zero"), name="zero")
        ctx.run(lambda: 1, name="one")

    old, new = App(name), App(name)
    old.workflow(name)(before)
    new.workflow(name)(after)
    with serving(old):
        run = start(client, name)
        until(lambda: (c := client.runs.get(run.id).code) and c.state == "waiting")
    client.runs.signal(run.id, "go", {})
    with serving(new):
        failed = client.runs.wait(run.id, timeout=30)
    assert failed.status == "FAILED"
    assert "step 1 is now zero(), but the run did one() there" in failed.error_message
    assert called == []


def test_catching_failures(client: Client, app: App, name: str) -> None:
    @app.workflow(name)
    def careful(ctx: Context) -> list[str]:
        seen = []
        for command in ("exit 3", "exit 4"):
            try:
                ctx.task(command, max_retries=0)
            except StepFailed as e:
                seen.append(e.step)
        return seen

    with serving(app):
        run = client.runs.wait(start(client, name).id, timeout=30)
    assert run.code is not None
    assert run.code.result == ["task", "task-2"]


# --- Killed processes ---


class Processes:
    """Processes that serve storm_app.py."""

    def __init__(self, app: str, notes: Path) -> None:
        self.app = app
        self.notes = notes
        self.alive: list[subprocess.Popen[bytes]] = []
        self.killed: set[int] = set()

    def add(self) -> subprocess.Popen[bytes]:
        # On Windows a virtual environment's python.exe only starts the real one,
        # which is the one to freeze (multiprocessing goes around it like this too).
        python = (
            getattr(sys, "_base_executable", sys.executable) if sys.platform == "win32" else sys.executable
        )
        env = {**os.environ, "__PYVENV_LAUNCHER__": sys.executable}
        command = [python, str(Path(__file__).with_name("storm_app.py")), self.app, str(self.notes)]
        with (self.notes / "stderr.txt").open("ab") as err:
            p = subprocess.Popen(command, stderr=err, env=env)
        self.alive.append(p)
        return p

    def workflow(self, name: str) -> str:
        return f"{self.app}-{name}"

    def kill(self, p: subprocess.Popen[bytes]) -> None:
        p.kill()  # SIGKILL; TerminateProcess on Windows
        p.wait()
        self.alive.remove(p)
        self.killed.add(p.pid)

    def calls(self) -> dict[tuple[str, int], dict[int, tuple[int, int]]]:
        """Every call of a step's function: by run and number, then by
        attempt, the process and the value it was going to return."""
        out: dict[tuple[str, int], dict[int, tuple[int, int]]] = defaultdict(dict)
        for log in self.notes.glob("*.log"):
            for line in log.read_text(encoding="utf-8").splitlines():
                run, number, attempt, value = line.split()
                attempts = out[run, int(number)]
                assert int(attempt) not in attempts, f"two calls were attempt {attempt} of step {number}"
                attempts[int(attempt)] = (int(log.stem), int(value))
        return out


@pytest.fixture
def processes(tmp_path: Path) -> Iterator[Processes]:
    group = Processes(f"storm-{uuid.uuid4().hex[:8]}", tmp_path)
    yield group
    for p in list(group.alive):
        group.kill(p)


def test_processes_killed_at_any_moment(client: Client, processes: Processes) -> None:
    """The promise: once a step's result is recorded its function is never
    called again, and what the workflow gets is what was recorded."""
    dice = random.Random()
    for _ in range(3):
        processes.add()
    runs = [start(client, processes.workflow("storm"), {"rounds": 12}) for _ in range(6)]
    end = time.monotonic() + 25
    while time.monotonic() < end:
        time.sleep(dice.uniform(0.2, 2.5))
        processes.kill(dice.choice(processes.alive))
        processes.add()
    done = [client.runs.wait(r.id, timeout=60) for r in runs]

    calls = processes.calls()
    repeated = 0
    for run in done:
        assert run.status == "COMPLETED", run.error_message
        assert run.code is not None
        values = []
        for number, step in enumerate(run.steps):
            if step.kind != "run":
                continue
            attempts = calls[run.id, number]
            last = attempts.pop(step.attempt)
            assert last[1] == step.result, "the result isn't that of the attempt that counts"
            assert all(n < step.attempt for n in attempts), "called again after its result was recorded"
            values.append(step.result)
            repeated += sum(pid in processes.killed for pid, _ in attempts.values())
        assert run.code.result == values
    print(f"{len(processes.killed)} processes killed, up to {repeated} calls cut off by it")


def test_a_frozen_process_comes_back(client: Client, processes: Processes) -> None:
    """It is taken for dead after 30 seconds. When it wakes up in the middle of
    its step, another has done that step, and its own result is refused."""
    first = processes.add()
    run = start(client, processes.workflow("slow"))
    until(lambda: (run.id, 0) in processes.calls())
    freeze(first)
    try:
        processes.add()
        done = client.runs.wait(run.id, timeout=90)
    finally:
        thaw(first)
    assert done.code is not None
    assert done.code.result == "attempt 2"
    time.sleep(4)  # for the first to finish its step, and hear that it doesn't count
    assert first.poll() is None
    after = client.runs.get(run.id)
    assert after.code == done.code
    assert after.step("work").attempt == 2
    assert sorted(processes.calls()[run.id, 0]) == [1, 2]


def freeze(p: subprocess.Popen[bytes]) -> None:
    if sys.platform == "win32":
        ctypes.windll.ntdll.NtSuspendProcess(int(p._handle))  # type: ignore[attr-defined]
    else:
        p.send_signal(signal.SIGSTOP)


def thaw(p: subprocess.Popen[bytes]) -> None:
    if sys.platform == "win32":
        ctypes.windll.ntdll.NtResumeProcess(int(p._handle))  # type: ignore[attr-defined]
    else:
        p.send_signal(signal.SIGCONT)


def test_a_process_that_is_told_to_stop(client: Client, processes: Processes) -> None:
    """It hands its runs back, and they go on elsewhere without a crash."""
    if sys.platform == "win32":
        pytest.skip("Windows has no SIGTERM to send")
    first = processes.add()
    run = start(client, processes.workflow("slow"))
    until(lambda: (run.id, 0) in processes.calls())
    processes.add()
    first.terminate()
    assert first.wait(10) == 0
    done = client.runs.wait(run.id, timeout=30)
    assert done.code is not None
    assert done.code.result == "attempt 1"


# --- Who may do what ---


def test_another_namespace_sees_and_gets_nothing(client: Client, app: App, name: str) -> None:
    other = f"ns-{uuid.uuid4().hex[:8]}"
    client.request("POST", "/v1/namespaces", json={"name": other})
    app.workflow(name)(lambda ctx: "mine")
    stranger = App(app.name, namespace=other)
    stranger.workflow(name)(lambda ctx: "theirs")
    with serving(stranger):
        client.workflows.apply(app.definitions()[0])
        run = client.runs.start(name)
        time.sleep(2)
        state = client.runs.get(run.id).code
        assert state is not None
        assert state.state == "queued"
        with serving(app):
            done = client.runs.wait(run.id, timeout=30)
    assert done.code is not None
    assert done.code.result == "mine"


def test_the_server_checks_what_a_process_says(client: Client, name: str) -> None:
    url, key = os.environ["CONDUCTOR_URL"].rstrip("/"), os.environ.get("CONDUCTOR_API_KEY", "")
    client.workflows.apply({"name": name, "code": {"app": name, "version": 1}})
    run = client.runs.start(name)
    poll = {
        "app": name,
        "instance": "raw",
        "slots": 1,
        "workflows": [{"name": name, "version": 1}],
        "wait_seconds": 10,
    }
    with httpx.Client(headers={"Authorization": f"Bearer {key}"}, timeout=20) as http:
        (turn,) = http.post(f"{url}/v1/code/poll", json=poll).json()["turns"]
        assert turn["workflow_id"] == run.id

        def step(**changes: Any) -> int:
            body = {"lease": turn["lease"], "number": 0, "kind": "run", "name": "x", "attempt": 1, **changes}
            return http.post(f"{url}/v1/code/turns/{turn['id']}/steps", json=body).status_code

        assert step(name="a b") == 400
        assert step(number=10_000) == 400
        assert step(kind="nothing") == 400
        assert step(lease=turn["lease"] + 1) == 409
        assert step() == 200
        done = {"lease": turn["lease"], "status": "COMPLETED", "result": "x" * (256 << 10)}
        assert http.post(f"{url}/v1/code/turns/{turn['id']}/steps/0", json=done).status_code == 413
        done["result"] = 1
        assert http.post(f"{url}/v1/code/turns/{uuid.uuid4()}/steps/0", json=done).status_code == 409
    client.runs.cancel(run.id)
