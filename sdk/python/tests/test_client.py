from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from conftest import MakeClient

from conductor_client import (
    APIError,
    Client,
    ConductorError,
    ConflictError,
    ConnectionFailedError,
    NotFoundError,
    WaitTimeoutError,
)

NOW = "2026-12-22T10:00:00.12345Z"
RUN = {
    "id": "r1",
    "namespace": "default",
    "workflow": "w",
    "status": "RUNNING",
    "input": {},
    "cancel_requested": False,
    "created_at": NOW,
    "updated_at": NOW,
}
TASK = {
    "id": "t1",
    "namespace": "default",
    "queue": "default",
    "type": "shell",
    "command": "true",
    "status": "QUEUED",
    "priority": 5,
    "max_retries": 3,
    "retry_count": 0,
    "timeout_seconds": 300,
    "attempt": 0,
    "scheduled_at": NOW,
    "created_at": NOW,
}


class Server:
    """Answers requests from a list: a response, or an exception to raise. The
    last one is repeated."""

    def __init__(self, *answers: httpx.Response | Exception) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        # A response object can only be read once.
        return httpx.Response(answer.status_code, headers=answer.headers, content=answer.content)


def unavailable() -> httpx.Response:
    return httpx.Response(503, json={"error": "coordinator unavailable"})


# --- Settings ---


def test_settings_come_from_the_environment(make_client: MakeClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONDUCTOR_URL", "http://elsewhere:9000/")
    monkeypatch.setenv("CONDUCTOR_API_KEY", "from-env\n")
    server = Server(httpx.Response(200, json={"total": 0}))
    make_client(None, None, handler=server, namespace="team-a").stats()
    request = server.requests[0]
    assert str(request.url) == "http://elsewhere:9000/v1/stats"
    assert request.headers["authorization"] == "Bearer from-env"
    assert request.headers["x-conductor-namespace"] == "team-a"


def test_a_url_without_a_scheme_is_refused() -> None:
    with pytest.raises(ValueError, match="http://"):
        Client("localhost:8081")


def test_names_are_escaped(make_client: MakeClient) -> None:
    server = Server(httpx.Response(404, json={"error": "x"}))
    with pytest.raises(NotFoundError):
        make_client(handler=server).workflows.get("a/b ?c")
    assert server.requests[0].url.raw_path == b"/v1/workflow-definitions/a%2Fb%20%3Fc"


# --- Errors ---


@pytest.mark.parametrize(
    ("status", "cls"), [(400, APIError), (401, APIError), (404, NotFoundError), (409, ConflictError)]
)
def test_refusals_are_exceptions(make_client: MakeClient, status: int, cls: type[APIError]) -> None:
    server = Server(httpx.Response(status, json={"error": "the reason"}))
    with pytest.raises(cls) as caught:
        make_client(handler=server).runs.get("r1")
    assert type(caught.value) is cls
    assert isinstance(caught.value, ConductorError)
    assert (caught.value.status_code, caught.value.message) == (status, "the reason")
    assert str(caught.value) == f"HTTP {status}: the reason"
    assert len(server.requests) == 1


def test_an_error_that_is_not_from_conductor(make_client: MakeClient) -> None:
    with pytest.raises(APIError, match="HTTP 403: <h1>Forbidden</h1>"):
        make_client(handler=Server(httpx.Response(403, text="<h1>Forbidden</h1>\n"))).stats()


# --- Retries ---


def test_reads_are_repeated(make_client: MakeClient, delays: list[float]) -> None:
    server = Server(httpx.ConnectError("refused"), unavailable(), httpx.Response(200, json=RUN))
    run = make_client(handler=server).runs.get("r1")
    assert run.id == "r1"
    assert len(server.requests) == 3
    assert 0.2 <= delays[0] <= 0.3
    assert 0.4 <= delays[1] <= 0.6


def test_repeating_ends(make_client: MakeClient, delays: list[float]) -> None:
    server = Server(httpx.ReadTimeout("timed out"))
    with pytest.raises(ConnectionFailedError, match=r"http://conductor\.test: timed out") as caught:
        make_client(handler=server, retries=2).runs.get("r1")
    assert isinstance(caught.value.__cause__, httpx.ReadTimeout)
    assert len(server.requests) == 3


@pytest.mark.parametrize("answer", [httpx.ReadTimeout("timed out"), unavailable()])
@pytest.mark.parametrize(
    ("call", "repeated"),
    [
        (lambda c: c.runs.start("w", {"a": 1}), False),
        (lambda c: c.runs.start("w", {"a": 1}, idempotency_key="k"), True),
        (lambda c: c.tasks.submit("true"), False),
        (lambda c: c.tasks.submit("true", idempotency_key="k"), True),
        (lambda c: c.runs.approve("r1", "ok"), False),
        # A payload that looks like a key is no key.
        (lambda c: c.schedules.create("s", "@hourly", workflow="w", input={"idempotency_key": "k"}), False),
        (lambda c: c.schedules.delete("s"), False),
        (lambda c: c.workflows.apply("name: w"), False),
    ],
)
def test_only_safe_requests_are_repeated(
    make_client: MakeClient,
    delays: list[float],
    call: Callable[[Any], object],
    repeated: bool,
    answer: httpx.Response | Exception,
) -> None:
    server = Server(answer)
    with pytest.raises(ConductorError):
        call(make_client(handler=server))
    assert len(server.requests) == (4 if repeated else 1)
    assert len({r.content for r in server.requests}) == 1


def test_a_quota_is_not_waited_out_but_a_retry_after_is(make_client: MakeClient, delays: list[float]) -> None:
    server = Server(httpx.Response(429, json={"error": "over the daily budget"}))
    with pytest.raises(APIError, match="daily budget"):
        make_client(handler=server).tasks.submit("true", idempotency_key="k")
    assert len(server.requests) == 1

    server = Server(httpx.Response(429, headers={"retry-after": "7"}), httpx.Response(200, json=RUN))
    make_client(handler=server).runs.get("r1")
    assert delays == [7.0]


def test_a_signal_whose_payload_has_an_idempotency_key(make_client: MakeClient, delays: list[float]) -> None:
    # The key means nothing to the server there: a second signal would be kept
    # for the next step that waits.
    server = Server(unavailable())
    with pytest.raises(APIError):
        make_client(handler=server).runs.signal("r1", "paid", {"idempotency_key": "k"})
    assert len(server.requests) == 1


# --- Requests and answers ---


def test_submit_sends_the_type_and_only_what_was_given(make_client: MakeClient) -> None:
    server = Server(httpx.Response(201, json=TASK), httpx.Response(200, json=TASK))
    client = make_client(handler=server)
    at = datetime(2026, 12, 22, 10, tzinfo=timezone.utc)
    assert client.tasks.submit("true", max_retries=0, scheduled_at=at).created is True
    assert client.tasks.submit(llm={"prompt": "Hi"}).created is False
    first, second = (json.loads(r.content) for r in server.requests)
    assert first == {"type": "shell", "command": "true", "max_retries": 0, "scheduled_at": 1797933600}
    assert second == {"type": "llm", "llm": {"prompt": "Hi"}}


def test_a_program_for_a_sandbox_and_its_files(make_client: MakeClient) -> None:
    ended = {
        "exit_code": 0,
        "duration_ms": 12,
        "files": [{"path": "out/a b.txt", "size": 2}],
        "limits": {
            "memory_bytes": 1,
            "cpus": 0.5,
            "processes": 8,
            "disk_bytes": 1,
            "output_bytes": 1,
            "timeout_seconds": 90,
        },
        "from_a_newer_server": True,
    }
    server = Server(
        httpx.Response(201, json={**TASK, "sandbox": ended}), httpx.Response(200, content=b"\xff\x00")
    )
    client = make_client(handler=server)
    task = client.tasks.submit(sandbox={"code": "print(1)", "timeout": timedelta(seconds=90)})
    assert json.loads(server.requests[0].content) == {
        "type": "sandbox",
        "sandbox": {"code": "print(1)", "timeout": 90},
    }
    assert task.sandbox is not None
    assert (task.sandbox.stopped, task.sandbox.limits and task.sandbox.limits.cpus) == ("", 0.5)
    assert client.tasks.file("t1", task.sandbox.files[0].path) == b"\xff\x00"
    assert server.requests[1].url.path == "/v1/tasks/t1/file"
    assert server.requests[1].url.params["path"] == "out/a b.txt"


def test_before_is_sent_with_its_zone(make_client: MakeClient) -> None:
    server = Server(httpx.Response(200, json=[TASK]))
    at = datetime(2026, 12, 22, 10, 0, 0, 5, tzinfo=timezone.utc)
    tasks = make_client(handler=server).tasks.list(before=at, limit=5)
    params = server.requests[0].url.params
    assert datetime.fromisoformat(params["before"]) == at
    assert set(params) == {"before", "limit"}
    assert tasks[0].created_at == datetime(2026, 12, 22, 10, 0, 0, 123450, tzinfo=timezone.utc)


def test_fields_of_a_newer_server_are_ignored(make_client: MakeClient) -> None:
    server = Server(httpx.Response(200, json={**RUN, "novelty": 1}))
    assert make_client(handler=server).runs.get("r1").status == "RUNNING"


def test_apply_takes_text_files_and_dicts(make_client: MakeClient, tmp_path: Path) -> None:
    stored = {"name": "w", "version": 1, "steps": 1, "created_at": NOW}
    server = Server(httpx.Response(201, json=stored))
    file = tmp_path / "w.yaml"
    file.write_bytes(b"name: from-file")
    client = make_client(handler=server)
    for definition in ("name: text", b"name: bytes", file, {"name": "dict"}):
        assert client.workflows.apply(definition).created
    assert [r.content for r in server.requests] == [
        b"name: text",
        b"name: bytes",
        b"name: from-file",
        b'{"name": "dict"}',
    ]


def test_request_reaches_other_routes(make_client: MakeClient) -> None:
    server = Server(httpx.Response(200, json=[{"id": 1}]), httpx.Response(204))
    client = make_client(handler=server)
    assert client.request("GET", "/v1/workers") == [{"id": 1}]
    assert client.request("DELETE", "/v1/api-keys/x") is None


# --- Waiting ---


def test_wait(make_client: MakeClient) -> None:
    done = {**RUN, "status": "FAILED", "steps": [{"name": "a", "status": "FAILED", "error": "exit 1"}]}
    server = Server(httpx.Response(200, json=RUN), httpx.Response(200, json=done))
    run = make_client(handler=server).runs.wait("r1", poll=0.01, timeout=5)
    assert run.step("a").error == "exit 1"
    with pytest.raises(KeyError):
        run.step("b")


def test_wait_gives_up(make_client: MakeClient) -> None:
    server = Server(httpx.Response(200, json=TASK))
    with pytest.raises(WaitTimeoutError, match="still QUEUED") as caught:
        make_client(handler=server).tasks.wait("t1", poll=0.01, timeout=0.05)
    assert isinstance(caught.value, TimeoutError)


def test_naive_times_are_local(make_client: MakeClient) -> None:
    server = Server(httpx.Response(200, json=[]))
    naive = datetime.now() - timedelta(hours=1)
    make_client(handler=server).tasks.list(before=naive)
    assert datetime.fromisoformat(server.requests[0].url.params["before"]) == naive.astimezone()
