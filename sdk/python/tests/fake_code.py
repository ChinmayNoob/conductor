"""A server with just the four routes that App.serve needs, in memory, and
without its fences: enough to run workflows as code in a unit test."""

from __future__ import annotations

import json
import re
import threading
import uuid
from collections.abc import Callable
from typing import Any

import httpx

from conductor_client import App

DONE = ("COMPLETED", "FAILED", "CANCELLED")


class FakeServer:
    """Runs one workflow. ``script`` answers what goes on without a process:
    it is called with a step when the run waits for it, and returns the step's
    status, result and error."""

    def __init__(self, script: Callable[[dict[str, Any]], tuple[str, Any, str]] | None = None) -> None:
        self.script = script or (lambda step: ("COMPLETED", None, ""))
        self.steps: dict[int, dict[str, Any]] = {}
        self.run: dict[str, Any] = {}
        self.turns: list[int] = []  # how many steps the journal had at the start of each
        self.definitions: list[dict[str, Any]] = []
        self.requests: list[tuple[str, dict[str, Any]]] = []
        self.break_next: list[str] = []  # paths whose next answer gets lost
        self.over = threading.Event()
        self.lock = threading.Lock()
        self._queued = False
        self._lease = 0

    def execute(
        self,
        app: App,
        workflow: str,
        given: dict[str, Any] | None = None,
        *,
        version: int = 1,
        steps: list[dict[str, Any]] | None = None,
        status: str = "RUNNING",
        error: str = "",
    ) -> dict[str, Any]:
        """Run a workflow of the app to its end, and return the run."""
        self.steps = {s["number"]: {"attempt": 1, "failures": 0, **s} for s in steps or []}
        self.run = {
            "workflow_id": str(uuid.UUID(int=7)),
            "workflow": workflow,
            "version": version,
            "input": given or {},
            "status": status,
            "error": error,
            "cancel_requested": False,
        }
        self._queued = True
        app._http = httpx.Client(transport=httpx.MockTransport(self.handle))
        thread = threading.Thread(target=app.serve, kwargs={"grace": 5}, daemon=True)
        thread.start()
        ended = self.over.wait(20)
        app.stop()
        thread.join(10)
        assert ended, f"the run didn't end: {self.run} {self.steps}"
        assert not thread.is_alive()
        return self.run

    def names(self) -> list[str]:
        return [f"{s['name']} {s['status']}" for _, s in sorted(self.steps.items())]

    # --- The routes ---

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        path = request.url.path
        with self.lock:
            self.requests.append((path, body))
            answer = self._answer(path, body)
            for broken in self.break_next:
                if re.search(broken, path):
                    self.break_next.remove(broken)
                    raise httpx.ReadError("the answer got lost")
        return answer

    def _answer(self, path: str, body: dict[str, Any]) -> httpx.Response:
        if path == "/v1/workflow-definitions":
            self.definitions.append(body)
            return httpx.Response(201, json={})
        if path == "/v1/code/poll":
            return httpx.Response(200, json={"turns": self._poll(body)})
        if self.run["status"] in DONE or body["lease"] != self._lease:
            return httpx.Response(409, json={"error": "another process has the run now, or it has ended"})
        if path.endswith("/end"):
            return httpx.Response(200, json=self._end(body))
        if path.endswith("/steps"):
            return httpx.Response(200, json=self._start(body))
        step = self.steps[int(path.rsplit("/", 1)[1])]
        step.update({k: v for k, v in body.items() if k != "lease"})
        return httpx.Response(204)

    def _poll(self, body: dict[str, Any]) -> list[dict[str, Any]]:
        if not self._queued or self.run["status"] in DONE or body["draining"]:
            return []
        self._queued = False
        self._lease += 1
        self.turns.append(len(self.steps))
        steps = [dict(s) for _, s in sorted(self.steps.items())]
        return [{**self.run, "id": f"turn-{self._lease}", "lease": self._lease, "steps": steps}]

    def _start(self, body: dict[str, Any]) -> dict[str, Any]:
        if self.run["cancel_requested"] or self.run["status"] != "RUNNING":
            return {"cancelled": True}
        old = self.steps.get(body["number"])
        if old and old["status"] != "RUNNING":
            return {"conflict": old["call"]}
        self.steps[body["number"]] = {"attempt": 0, "failures": 0, **(old or {}), **body, "status": "RUNNING"}
        return {}

    def _end(self, body: dict[str, Any]) -> dict[str, Any]:
        outcome = body["outcome"]
        if outcome == "completed" and self.run["cancel_requested"]:
            return {"cancelled": True}
        self._queued = True
        if outcome == "completed":
            self._finish("COMPLETED", body["result"])
        elif outcome in ("undone", "diverged"):
            self._finish(
                "CANCELLED" if self.run["cancel_requested"] else "FAILED",
                error=body.get("error") or self.run["error"],
            )
        elif outcome == "failed":
            self.run.update(status="COMPENSATING", error=body["error"])
            if not any(s.get("has_undo") and s["status"] == "COMPLETED" for s in self.steps.values()):
                self._finish("FAILED", error=body["error"])
        elif outcome == "waiting":
            for number in body["waiting"]:
                step = self.steps[number]
                if step["kind"] == "run":
                    if "wake_seconds" not in body:
                        self._queued = False  # it ends in a turn only, and none will come
                    step["retry_in_seconds"] = 0
                else:
                    step["status"], step["result"], step["error"] = self.script(step)
        return {}

    def _finish(self, status: str, result: Any = None, error: str = "") -> None:
        self.run.update(status=status, result=result, error=error)
        self.over.set()
