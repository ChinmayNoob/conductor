"""Workflows as code against a server in memory. That they survive a killed
process is for test_app_integration.py to show."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

import pytest
from fake_code import FakeServer

from conductor_client import App, Context, Decision, PermanentError, StepFailed, TaskResult, current_step
from conductor_client.context import MAX_RESULT_BYTES, seconds_of


@pytest.fixture
def app() -> App:
    return App("shop", url="http://conductor.test", api_key="key")


@pytest.fixture
def server() -> FakeServer:
    return FakeServer()


def quick(app: App, function: Callable[..., Any]) -> None:
    app.workflow("wf")(function)


class Calls:
    """Steps that remember that they were called."""

    def __init__(self) -> None:
        self.made: list[str] = []

    def step(self, name: str, result: Any = None, *, failures: int = 0) -> Callable[..., Any]:
        def call(*args: Any) -> Any:
            self.made.append(name)
            if self.made.count(name) <= failures:
                raise ValueError("no")
            return result

        call.__name__ = name
        return call


# --- What is run once ---


def test_steps_run_once_over_several_turns(app: App, server: FakeServer) -> None:
    calls = Calls()

    def wf(ctx: Context, order_id: str) -> Any:
        parcels = ctx.run(calls.step("reserve", ("a", "b")), order_id)
        for p in parcels:
            ctx.run(calls.step("pack"), p)
        ctx.sleep("3 days")
        ctx.run(calls.step("ship"))
        ctx.sleep(1)
        return {"parcels": parcels}

    quick(app, wf)
    run = server.execute(app, "wf", {"order_id": "7"})
    assert run["result"] == {"parcels": ["a", "b"]}  # as JSON has it: a list
    assert calls.made == ["reserve", "pack", "pack", "ship"]
    assert server.turns == [0, 4, 6]
    assert [s["name"] for _, s in sorted(server.steps.items())] == [
        "reserve",
        "pack",
        "pack-2",
        "sleep",
        "ship",
        "sleep-2",
    ]
    assert server.steps[0]["call"] == "reserve('7')"
    assert server.steps[3]["seconds"] == 3 * 86400


def test_lost_answers_change_nothing(app: App, server: FakeServer) -> None:
    calls = Calls()

    def wf(ctx: Context) -> Any:
        return ctx.run(calls.step("one", 1)) + ctx.run(calls.step("two", 2))

    quick(app, wf)
    server.break_next = ["/steps$", "/steps/0$", "/steps/1$"]
    assert server.execute(app, "wf")["result"] == 3
    assert calls.made == ["one", "two"]


def test_a_crashed_step_is_called_again(app: App, server: FakeServer) -> None:
    seen = []

    def pay() -> str:
        step = current_step()
        seen.append((step.attempt, step.name))
        return step.idempotency_key

    quick(app, lambda ctx: ctx.run(pay))
    crashed = {"number": 0, "kind": "run", "name": "pay", "status": "RUNNING", "attempt": 1}
    run = server.execute(app, "wf", steps=[crashed])
    assert seen == [(2, "pay")]
    assert run["result"] == f"{run['workflow_id']}:0"


def test_at_most_once(app: App, server: FakeServer) -> None:
    calls = Calls()
    quick(app, lambda ctx: ctx.run(calls.step("pay"), at_most_once=True))
    crashed = {"number": 0, "kind": "run", "name": "pay", "status": "RUNNING", "attempt": 1}
    run = server.execute(app, "wf", steps=[crashed])
    assert run["status"] == "FAILED"
    assert "interrupted" in run["error"]
    assert calls.made == []


# --- Failing ---


def test_retries(app: App, server: FakeServer) -> None:
    calls = Calls()
    quick(app, lambda ctx: ctx.run(calls.step("flaky", "ok", failures=2), retry_delay=0.01))
    assert server.execute(app, "wf")["result"] == "ok"
    assert server.steps[0]["failures"] == 2
    assert server.steps[0]["attempt"] == 3


@pytest.mark.parametrize("how", [SystemExit, KeyboardInterrupt, asyncio.CancelledError])
@pytest.mark.parametrize("started", [False, True])
def test_a_step_that_wants_to_leave_has_failed(
    app: App, server: FakeServer, how: type[BaseException], started: bool
) -> None:
    """Such exceptions pass by every "except Exception". A step that ends with
    one must not look as if it was still under way."""

    def leave() -> None:
        raise how("bye")

    def wf(ctx: Context) -> None:
        if started:
            ctx.start(leave, retries=1, retry_delay=0.01).result()
        ctx.run(leave, retries=1, retry_delay=0.01)

    quick(app, wf)
    run = server.execute(app, "wf")
    assert run["error"] == f"StepFailed: step leave failed: {how.__name__}: bye"
    assert server.steps[0]["failures"] == 2


def test_undoing_goes_on_when_an_undo_wants_to_leave(app: App, server: FakeServer) -> None:
    def leave(_: Any) -> None:
        raise SystemExit("bye")

    def wf(ctx: Context) -> None:
        ctx.run(lambda: None, name="hotel", undo=leave, retries=0)
        raise ValueError("no")

    quick(app, wf)
    assert server.execute(app, "wf")["error"] == "ValueError: no"
    assert server.names() == ["hotel COMPENSATION_FAILED"]


def test_long_retry_delays_need_no_process(app: App, server: FakeServer) -> None:
    calls = Calls()
    quick(app, lambda ctx: ctx.run(calls.step("flaky", "ok", failures=1), retry_delay="1h"))
    assert server.execute(app, "wf")["result"] == "ok"
    assert server.turns == [0, 1]
    (end,) = [b for p, b in server.requests if p.endswith("/end") and b["outcome"] == "waiting"]
    assert end["waiting"] == [0]
    assert end["wake_seconds"] == pytest.approx(3600, abs=5)


def test_failures_look_the_same_in_a_replay(app: App, server: FakeServer) -> None:
    calls = Calls()
    seen = []

    def wf(ctx: Context) -> str:
        try:
            ctx.run(calls.step("charge", failures=9), retries=0)
        except StepFailed as e:
            seen.append((e.step, e.error))
        ctx.sleep(1)
        return "went on"

    quick(app, wf)
    assert server.execute(app, "wf")["result"] == "went on"
    assert seen == [("charge", "ValueError: no")] * 2
    assert calls.made == ["charge"]


def test_permanent_errors_are_not_retried(app: App, server: FakeServer) -> None:
    def wf(ctx: Context) -> None:
        def refuse() -> None:
            raise PermanentError("card is stolen")

        ctx.run(refuse)

    quick(app, wf)
    run = server.execute(app, "wf")
    assert run["error"] == "StepFailed: step refuse failed: card is stolen"
    assert server.steps[0]["attempt"] == 1


@pytest.mark.parametrize("asynchronous", [False, True])
def test_timeouts(app: App, server: FakeServer, asynchronous: bool) -> None:
    cancelled = threading.Event()

    def slow() -> None:
        time.sleep(5)

    async def slow_async() -> None:
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    quick(app, lambda ctx: ctx.run(slow_async if asynchronous else slow, timeout=0.05, retries=0))
    began = time.monotonic()
    run = server.execute(app, "wf")
    assert "TimeoutError: no result after 0.05 seconds" in run["error"]
    assert time.monotonic() - began < 4
    assert cancelled.is_set() == asynchronous


@pytest.mark.parametrize(
    ("result", "error"),
    [
        (object(), "can't be written as JSON"),
        (float("nan"), "can't be written as JSON"),
        ("x" * MAX_RESULT_BYTES, "at most 262144 are kept"),
    ],
)
def test_results_that_cannot_be_kept(app: App, server: FakeServer, result: Any, error: str) -> None:
    calls = Calls()
    quick(app, lambda ctx: ctx.run(calls.step("load", result)))
    run = server.execute(app, "wf")
    assert run["status"] == "FAILED"
    assert error in run["error"]
    assert calls.made == ["load"]  # again wouldn't help


def test_the_result_of_the_function_must_be_json_too(app: App, server: FakeServer) -> None:
    quick(app, lambda ctx: object())
    assert "can't be written as JSON" in server.execute(app, "wf")["error"]


# --- At the same time ---


def test_gather(app: App, server: FakeServer) -> None:
    together = threading.Barrier(3, timeout=5)

    async def half(n: int) -> float:
        await asyncio.to_thread(together.wait)
        return n / 2

    def wf(ctx: Context) -> Any:
        ctx.sleep(1)
        return ctx.gather(*(ctx.start(half, n) for n in range(3)))

    quick(app, wf)
    assert server.execute(app, "wf")["result"] == [0, 0.5, 1]
    assert server.names() == ["sleep COMPLETED", "half COMPLETED", "half-2 COMPLETED", "half-3 COMPLETED"]


def test_gather_tells_of_the_first_failure_once_all_have_ended(app: App, server: FakeServer) -> None:
    calls = Calls()

    def wf(ctx: Context) -> None:
        ctx.gather(
            ctx.start(lambda: time.sleep(0.2), name="slow"),
            ctx.start(calls.step("a", failures=9), retries=0),
            ctx.start(calls.step("b", failures=9), retries=0),
        )

    quick(app, wf)
    assert server.execute(app, "wf")["error"] == "StepFailed: step a failed: ValueError: no"
    assert server.names() == ["slow COMPLETED", "a FAILED", "b FAILED"]


def test_started_steps_end_before_the_run_waits(app: App, server: FakeServer) -> None:
    calls = Calls()

    def wf(ctx: Context) -> Any:
        def work() -> int:
            time.sleep(0.3)
            calls.made.append("slow")
            return 5

        slow = ctx.start(work, name="slow")
        ctx.sleep(60)
        return slow.result()

    quick(app, wf)
    assert server.execute(app, "wf")["result"] == 5
    assert calls.made == ["slow"]


def test_steps_that_nobody_asks_about_count(app: App, server: FakeServer) -> None:
    calls = Calls()
    quick(app, lambda ctx: (ctx.start(calls.step("bad", failures=9), retries=0), 1)[1])
    assert server.execute(app, "wf")["error"] == "StepFailed: step bad failed: ValueError: no"


# --- What goes on without a process ---


def test_waiting(app: App) -> None:
    def script(step: dict[str, Any]) -> tuple[str, Any, str]:
        no = {"approved": False, "by": "timeout", "comment": "", "timed_out": True}
        yes = {"approved": True, "by": "kim", "comment": "fine", "timed_out": False}
        return {
            "legal": ("COMPLETED", yes, ""),
            "approval": ("FAILED", no, "approval timed out"),
            "paid": ("COMPLETED", {"amount": 5}, ""),
            "refunded": ("FAILED", None, "no signal arrived in time"),
            "build": ("COMPLETED", {"output": "done\n", "outputs": {"tag": "v1"}}, ""),
            "broken": ("FAILED", {"output": "", "outputs": {}}, "exit status 1"),
        }[step["name"]]

    server = FakeServer(script)
    seen: list[Any] = []

    def wf(ctx: Context) -> None:
        seen.clear()
        seen.append(ctx.wait_for_approval("OK?", name="legal"))
        seen.append(ctx.wait_for_approval("Really?", timeout="1h"))
        seen.append(ctx.wait_for_signal("paid"))
        seen.append(ctx.wait_for_signal("refunded", timeout=5))
        good, bad = (
            ctx.start_task("make", name="build"),
            ctx.start_task(container={"image": "x"}, name="broken"),
        )
        seen.append(good.result())
        try:
            bad.result()
        except StepFailed as e:
            seen.append(e.error)

    quick(app, wf)
    assert server.execute(app, "wf")["status"] == "COMPLETED"
    assert seen == [
        Decision(approved=True, by="kim", comment="fine"),
        Decision(approved=False, by="timeout", timed_out=True),
        {"amount": 5},
        None,
        TaskResult(output="done\n", outputs={"tag": "v1"}),
        "exit status 1",
    ]
    assert seen[0]
    assert not seen[1]
    assert server.steps[4]["task"] == {"type": "shell", "command": "make"}
    assert server.steps[1]["seconds"] == 3600
    assert server.steps[0]["seconds"] == 0


def test_time_and_chance_stay_the_same(app: App, server: FakeServer) -> None:
    seen = []

    def wf(ctx: Context) -> None:
        seen.append((ctx.now(), ctx.uuid(), ctx.uuid(), ctx.random.random()))
        ctx.sleep(1)

    quick(app, wf)
    server.execute(app, "wf")
    assert len(seen) == 2
    assert seen[0] == seen[1]
    assert isinstance(seen[0][0], datetime)
    assert seen[0][1] != seen[0][2]


# --- Undoing ---


def booking(app: App, calls: Calls, *, broken_undo: bool = False) -> None:
    def cancel(what: str) -> None:
        calls.made.append(f"cancel {what}")
        if broken_undo and what == "hotel":
            raise PermanentError("closed")

    def wf(ctx: Context) -> None:
        ctx.run(calls.step("hotel", "hotel"), undo=cancel)
        ctx.run(calls.step("look"))
        ctx.run(calls.step("flight", "flight"), undo=cancel)
        ctx.run(calls.step("pay", failures=9), retries=0)

    quick(app, wf)


def test_a_failed_run_is_undone_in_reverse(app: App, server: FakeServer) -> None:
    calls = Calls()
    booking(app, calls)
    run = server.execute(app, "wf")
    assert run["error"] == "StepFailed: step pay failed: ValueError: no"
    assert calls.made == ["hotel", "look", "flight", "pay", "cancel flight", "cancel hotel"]
    assert server.names() == ["hotel COMPENSATED", "look COMPLETED", "flight COMPENSATED", "pay FAILED"]


def test_undoing_goes_on_after_a_crash(app: App, server: FakeServer) -> None:
    calls = Calls()
    booking(app, calls, broken_undo=True)
    done = {"kind": "run", "status": "COMPLETED"}
    steps = [
        {**done, "number": 0, "name": "hotel", "result": "hotel", "has_undo": True},
        {**done, "number": 1, "name": "look"},
        {
            **done,
            "number": 2,
            "name": "flight",
            "result": "flight",
            "has_undo": True,
            "status": "COMPENSATED",
        },
    ]
    server.execute(app, "wf", steps=steps, status="COMPENSATING", error="cancelled")
    assert calls.made == ["cancel hotel"]
    assert server.names() == ["hotel COMPENSATION_FAILED", "look COMPLETED", "flight COMPENSATED"]
    assert server.steps[0]["error"] == "closed"


def test_what_a_fork_took_over_is_not_undone(app: App, server: FakeServer) -> None:
    calls = Calls()
    booking(app, calls)
    old = {
        "number": 0,
        "kind": "run",
        "name": "hotel",
        "status": "COMPLETED",
        "result": "hotel",
        "has_undo": True,
    }
    server.execute(app, "wf", steps=[{**old, "inherited": True}])
    assert calls.made == ["look", "flight", "pay", "cancel flight"]


def test_undo_that_the_code_no_longer_reaches(app: App, server: FakeServer) -> None:
    quick(app, lambda ctx: None)
    old = {
        "number": 0,
        "kind": "run",
        "name": "hotel",
        "status": "COMPLETED",
        "result": "hotel",
        "has_undo": True,
    }
    run = server.execute(app, "wf", steps=[old], status="COMPENSATING", error="cancelled")
    assert run["error"] == "cancelled"
    assert server.names() == ["hotel COMPENSATION_FAILED"]


def test_cancelling(app: App, server: FakeServer) -> None:
    calls = Calls()

    def wf(ctx: Context) -> None:
        try:
            ctx.run(calls.step("one", 1), undo=lambda n: calls.made.append(f"undo {n}"))
            server.run["cancel_requested"] = True
            ctx.run(calls.step("two"))
        except Exception:
            calls.made.append("caught")  # a cancelled run isn't an ordinary error
        finally:
            ctx.run(calls.step("tidy"))

    quick(app, wf)
    assert server.execute(app, "wf")["status"] == "CANCELLED"
    assert calls.made == ["one", "undo 1"]


def test_cancelled_at_the_very_end(app: App, server: FakeServer) -> None:
    def wf(ctx: Context) -> None:
        ctx.run(lambda: 1, name="one", undo=lambda n: None)
        server.run["cancel_requested"] = True

    quick(app, wf)
    assert server.execute(app, "wf")["status"] == "CANCELLED"
    assert server.names() == ["one COMPENSATED"]


# --- Code that changed ---

RECORDED = {"number": 0, "kind": "run", "name": "reserve", "call": "reserve('7')", "status": "COMPLETED"}


def digest_of(*args: Any) -> str:
    from conductor_client.context import _digest

    return _digest([args, {}])


@pytest.mark.parametrize(
    ("changed", "message"),
    [
        (lambda ctx, step: ctx.run(step("ship")), "step 1 is now ship(), but the run did reserve('7') there"),
        (lambda ctx, step: ctx.run(step("reserve"), "8"), "step 1 is now reserve('8'), but the run did"),
        (lambda ctx, step: ctx.sleep(5), "step 1 is now sleep(5), but the run did reserve('7') there"),
        (lambda ctx, step: None, "step 1 is now the end of the function, but the run did reserve('7') there"),
        (lambda ctx, step: 1 / 0, "step 1 is now the end of the function"),
    ],
)
def test_changed_code_is_noticed(app: App, server: FakeServer, changed: Any, message: str) -> None:
    calls = Calls()

    def wf(ctx: Context) -> None:
        with contextlib.suppress(StepFailed):
            changed(ctx, calls.step)

    quick(app, wf)
    run = server.execute(app, "wf", steps=[{**RECORDED, "args_hash": digest_of("7")}])
    assert run["status"] == "FAILED"
    assert message in run["error"]
    assert calls.made == []


def test_the_server_notices_too(app: App, server: FakeServer) -> None:
    """Another process with other code may have been faster."""

    def wf(ctx: Context) -> None:
        server.steps[0] = {**RECORDED, "failures": 0}
        ctx.run(lambda: None, name="ship")

    quick(app, wf)
    assert "step 1 is now ship(), but the run did reserve('7') there" in server.execute(app, "wf")["error"]


def test_arguments_that_json_cannot_say_are_not_compared(app: App, server: FakeServer) -> None:
    calls = Calls()
    quick(app, lambda ctx: (ctx.run(calls.step("reserve"), object()), ctx.sleep(1), 5)[2])
    assert server.execute(app, "wf")["result"] == 5
    assert calls.made == ["reserve"]


# --- Using it wrongly ---


def test_steps_have_no_steps(app: App, server: FakeServer) -> None:
    quick(app, lambda ctx: ctx.run(lambda: ctx.run(len, "x"), name="outer", retries=0))
    assert "a step can't have steps of its own" in server.execute(app, "wf")["error"]


def test_functions_that_cannot_be_workflows(app: App) -> None:
    async def asynchronous(ctx: Context) -> None: ...

    def positional(ctx: Context, *args: Any) -> None: ...

    for function in (asynchronous, positional, lambda: None):
        with pytest.raises(TypeError):
            app.workflow("x")(function)
    with pytest.raises(ValueError, match="lowercase"):
        app.workflow("My Order")(lambda ctx: None)
    app.workflow("x")(lambda ctx: None)
    with pytest.raises(ValueError, match="already has version 1"):
        app.workflow("x")(lambda ctx: None)
    with pytest.raises(ValueError, match="lowercase"):
        App("My Shop")


# --- What the server is told, and what it says ---


def test_definitions(app: App) -> None:
    @app.workflow("order", version=1)
    def order_v1(ctx: Context) -> None: ...

    @app.workflow(version=2, tool=True)
    def order(ctx: Context, order_id: str, note: str = "") -> None:
        """Ship an order.

        More about it."""

    @app.workflow()
    def anything(ctx: Context, **more: Any) -> None: ...

    assert app.definitions() == [
        {
            "name": "order",
            "code": {"app": "shop", "version": 2},
            "description": "Ship an order.",
            "inputs": {"order_id": {"required": True}, "note": {}},
            "tool": True,
        },
        {"name": "anything", "code": {"app": "shop", "version": 1}},
    ]


def test_each_run_gets_its_version(app: App, server: FakeServer) -> None:
    app.workflow("wf", version=2)(lambda ctx: "new")
    app.workflow("wf", version=1)(lambda ctx: "old")
    assert server.execute(app, "wf", version=1)["result"] == "old"
    assert [d["code"]["version"] for d in server.definitions] == [2]
    polls = [b for p, b in server.requests if p == "/v1/code/poll"]
    assert polls[0]["workflows"] == [{"name": "wf", "version": 2}, {"name": "wf", "version": 1}]


def test_inputs_from_a_command_line(app: App, server: FakeServer) -> None:
    @app.workflow("wf")
    def wf(
        ctx: Context, n: int, x: float, yes: bool, items: list[str], more: dict[str, int] | None, s: str
    ) -> Any:
        return [n, x, yes, items, more, s]

    text = {"n": "5", "x": "2", "yes": "true", "items": '["a"]', "more": '{"a": 1}', "s": "7"}
    assert server.execute(app, "wf", text)["result"] == [5, 2.0, True, ["a"], {"a": 1}, "7"]


def test_a_wrong_input(app: App, server: FakeServer) -> None:
    @app.workflow("wf")
    def wf(ctx: Context, n: int) -> None: ...

    assert server.execute(app, "wf", {"n": "five"})["error"] == (
        "ValueError: input n must be of type int, not 'five'"
    )


def test_stopping_hands_runs_back(app: App, server: FakeServer) -> None:
    calls = Calls()

    def one() -> None:
        calls.made.append("one")
        app.stop()
        server.over.set()
        time.sleep(0.3)

    quick(app, lambda ctx: (ctx.run(one), ctx.run(calls.step("two"))))
    assert server.execute(app, "wf")["status"] == "RUNNING"
    assert calls.made == ["one"]
    assert server.names() == ["one COMPLETED"]
    assert any(b.get("outcome") == "released" for _, b in server.requests)


def test_step_names(app: App, server: FakeServer) -> None:
    def pack(n: int) -> None: ...

    def wf(ctx: Context) -> None:
        ctx.run(pack, 1)
        ctx.run(functools.partial(pack, 2))
        ctx.run(lambda: None)
        ctx.run(pack, 3, name="pack-2")
        ctx.run(pack, 4, name="Paket für 4")

    quick(app, wf)
    server.execute(app, "wf")
    names = [s["name"] for _, s in sorted(server.steps.items())]
    assert names == ["pack", "pack-2", "step", "pack-2-2", "Paket_f_r_4"]


@pytest.mark.parametrize(
    ("text", "seconds"),
    [("90s", 90), ("1h 30m", 5400), ("1h30m", 5400), ("3 days", 259200), ("1 week, 2 hours", 612000)]
    + [("1.5 min", 90), ("250ms", 0.25), (5, 5), (timedelta(minutes=1), 60), (-3, 0)],
)
def test_durations(text: Any, seconds: float) -> None:
    assert seconds_of(text) == pytest.approx(seconds)


@pytest.mark.parametrize("text", ["", "soon", "5", "3 fortnights", "1h and a bit"])
def test_not_durations(text: str) -> None:
    with pytest.raises(ValueError, match="duration"):
        seconds_of(text)
