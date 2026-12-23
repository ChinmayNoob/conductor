"""The asynchronous client. The synchronous one, _client.py, is made from this
file by scripts/make_sync.py, so changes belong here."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import TracebackType
from typing import Any, List

import httpx

from . import _wire
from .errors import APIError, ConductorError, ConnectionFailedError, WaitTimeoutError
from .models import (
    AgentRun,
    Approval,
    Attempt,
    Definition,
    History,
    Item,
    Queue,
    Run,
    Schedule,
    Task,
    TaskOutput,
    Webhook,
    WebhookEvent,
    decode,
)
from .specs import ContainerSpec, HTTPSpec, K8sSpec, LLMSpec, MCPSpec, SandboxSpec, TaskTemplate
from .workflow import Workflow


class AsyncClient:
    """A client for a Conductor server.

    ``url`` and ``api_key`` default to the environment variables CONDUCTOR_URL
    (else http://localhost:8081) and CONDUCTOR_API_KEY. ``namespace`` is for
    admin keys; other keys act in their own.

    A request that failed because the server was away is repeated up to
    ``retries`` times if that is safe: if it only reads, or carries an
    idempotency key. Other requests raise at once.

    Pass an ``http_client`` for proxies, certificates and the like. It stays
    yours to close.
    """

    def __init__(
        self,
        url: str | None = None,
        api_key: str | None = None,
        *,
        namespace: str | None = None,
        timeout: float = 30.0,
        retries: int = 3,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._url = _wire.base_url(url)
        self._headers = _wire.headers(api_key, namespace)
        self._timeout = timeout
        self._retries = retries
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient()

        self.tasks = AsyncTasks(self)
        self.workflows = AsyncWorkflows(self)
        self.runs = AsyncRuns(self)
        self.agent_runs = AsyncAgentRuns(self)
        self.schedules = AsyncSchedules(self)
        self.webhooks = AsyncWebhooks(self)
        self.queues = AsyncQueues(self)

    async def __aenter__(self) -> AsyncClient:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the connections to the server."""
        if self._owns_http:
            await self._http.aclose()

    async def health(self) -> None:
        """Check that the server is up and reaches its database."""
        await self._send("GET", "/health")

    async def stats(self) -> dict[str, int]:
        """How many tasks have each status, and the ``total``."""
        return decode(dict[str, int], (await self._send("GET", "/v1/stats")).json())

    async def request(
        self, method: str, path: str, *, params: Mapping[str, Any] | None = None, json: Any = None
    ) -> Any:
        """Call a route this client has no method for, e.g. ``"/v1/workers"``.

        Returns the decoded JSON, or None if there is none. docs/openapi.json
        describes every route.
        """
        response = await self._send(method, path, params=params, json=json)
        return response.json() if response.content else None

    async def _send(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Any = None,
        content: bytes | None = None,
        repeatable: bool = False,
    ) -> httpx.Response:
        repeatable = repeatable or method == "GET"
        retry = 0
        while True:
            response = None
            error: ConductorError
            try:
                response = await self._http.request(
                    method,
                    self._url + path,
                    params=_wire.given(**(params or {})),
                    json=json,
                    content=content,
                    headers=self._headers,
                    timeout=self._timeout,
                )
            except httpx.TransportError as e:
                error = self._broken(e)
            else:
                if response.status_code < 300:
                    return response
                error = _wire.error_of(response.status_code, response.content)
            delay = _wire.retry_delay(retry, response)
            if not repeatable or retry >= self._retries or delay is None:
                raise error
            retry += 1
            await asyncio.sleep(delay)

    @asynccontextmanager
    async def _stream(
        self, path: str, params: Mapping[str, Any], silence: float | None
    ) -> AsyncIterator[httpx.Response]:
        """Open a response to read as it arrives. ``silence`` is how long it
        may be quiet before the connection counts as broken."""
        try:
            async with self._http.stream(
                "GET",
                self._url + path,
                params=_wire.given(**params),
                headers=self._headers,
                timeout=httpx.Timeout(self._timeout, read=silence),
            ) as response:
                if response.status_code >= 300:
                    raise _wire.error_of(response.status_code, await response.aread())
                yield response
        except httpx.TransportError as e:
            raise self._broken(e) from e

    def _broken(self, e: httpx.TransportError) -> ConnectionFailedError:
        error = ConnectionFailedError(f"no answer from {self._url}: {str(e) or type(e).__name__}")
        error.__cause__ = e
        return error


class AsyncTasks:
    """Single tasks, at ``client.tasks``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def submit(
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
        delay_seconds: int | None = None,
        scheduled_at: datetime | int | None = None,
        idempotency_key: str | None = None,
    ) -> Task:
        """Submit a task: a shell ``command``, or the settings of another type.

        With an ``idempotency_key``, submitting again returns the first task,
        with ``created`` False.
        """
        settings = _wire.given(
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
            delay_seconds=delay_seconds,
            scheduled_at=_wire.unix_time(scheduled_at),
            idempotency_key=idempotency_key,
        )
        response = await self._client._send(
            "POST", "/v1/tasks", json=_wire.task_body(settings), repeatable=bool(idempotency_key)
        )
        return replace(decode(Task, response.json()), created=response.status_code == 201)

    async def get(self, task_id: str) -> Task:
        return decode(Task, (await self._client._send("GET", _wire.path("tasks", task_id))).json())

    async def list(
        self,
        *,
        status: str | None = None,
        queue: str | None = None,
        search: str | None = None,
        workflow_id: str | None = None,
        before: datetime | None = None,
        limit: int | None = None,
    ) -> List[Task]:
        """Tasks, newest first, at most ``limit`` (100 if not given, up to 1000).

        ``search`` looks in commands and errors, ``workflow_id`` is a run's ID.
        To page, pass the last task's ``created_at`` as ``before``.
        """
        params = {
            "status": status,
            "queue": queue,
            "q": search,
            "workflow_id": workflow_id,
            "before": _wire.rfc3339(before),
            "limit": limit,
        }
        return decode(List[Task], (await self._client._send("GET", "/v1/tasks", params=params)).json())

    async def dead_letter(self, *, queue: str | None = None, limit: int | None = None) -> List[Task]:
        """Tasks that failed for good and belong to no workflow."""
        params = {"queue": queue, "limit": limit}
        return decode(List[Task], (await self._client._send("GET", "/v1/dead-letter", params=params)).json())

    async def attempts(self, task_id: str) -> List[Attempt]:
        """Every attempt of a task, oldest first."""
        response = await self._client._send("GET", _wire.path("tasks", task_id, "attempts"))
        return decode(List[Attempt], response.json())

    async def cancel(self, task_id: str) -> Task:
        """Cancel a task, killing it if it runs."""
        return decode(Task, (await self._client._send("POST", _wire.path("tasks", task_id, "cancel"))).json())

    async def requeue(self, task_id: str) -> Task:
        """Give a task that failed for good a fresh set of retries."""
        response = await self._client._send("POST", _wire.path("tasks", task_id, "requeue"))
        return decode(Task, response.json())

    async def logs(self, task_id: str) -> str:
        """What the task has written so far."""
        return (await self._client._send("GET", _wire.path("tasks", task_id, "logs"))).text

    async def file(self, task_id: str, path: str) -> bytes:
        """A file that a sandboxed program left; ``task.sandbox.files`` lists
        them. Nobody has checked what is in it."""
        params = {"path": path}
        return (await self._client._send("GET", _wire.path("tasks", task_id, "file"), params=params)).content

    async def follow_logs(self, task_id: str) -> AsyncIterator[str]:
        """What the task writes, as it does, until it ends, retries included.

        A broken connection raises ConnectionFailedError. If the server shuts
        down, the text just ends: ``wait`` says how the task did.
        """
        path = _wire.path("tasks", task_id, "logs")
        async with self._client._stream(path, {"follow": True}, silence=None) as response:
            async for text in response.aiter_text():
                yield text

    async def wait(self, task_id: str, *, timeout: float | None = None, poll: float = 0.5) -> Task:
        """Wait until the task has ended, and return it, however it ended.

        Raises WaitTimeoutError after ``timeout`` seconds.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            task = await self.get(task_id)
            if task.done:
                return task
            if deadline is not None and time.monotonic() + poll > deadline:
                raise WaitTimeoutError(f"task {task_id} is still {task.status} after {timeout} s")
            await asyncio.sleep(poll)


class AsyncWorkflows:
    """Workflow definitions, at ``client.workflows``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def apply(self, definition: Workflow | Mapping[str, Any] | str | bytes | Path) -> Definition:
        """Store a definition: a Workflow, a dict, YAML or JSON text, or the
        Path of a file. It becomes a new version only if it changed.

        If it isn't valid, the APIError's message lists everything wrong.
        """
        response = await self._client._send(
            "PUT", "/v1/workflow-definitions", content=_wire.definition_body(definition)
        )
        return replace(decode(Definition, response.json()), created=response.status_code == 201)

    async def list(self) -> List[Definition]:
        """The latest version of each definition, without its steps' settings."""
        response = await self._client._send("GET", "/v1/workflow-definitions")
        return decode(List[Definition], response.json())

    async def get(self, name: str, *, version: int | None = None) -> Definition:
        """A definition, in its latest version if none is given."""
        path = _wire.path("workflow-definitions", name)
        return decode(Definition, (await self._client._send("GET", path, params={"version": version})).json())

    async def get_yaml(self, name: str, *, version: int | None = None) -> str:
        params = {"version": version, "format": "yaml"}
        return (await self._client._send("GET", _wire.path("workflow-definitions", name), params=params)).text


class AsyncRuns:
    """Runs of workflows, at ``client.runs``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def start(
        self,
        workflow: str,
        input: Mapping[str, Any] | None = None,
        *,
        version: int | None = None,
        idempotency_key: str | None = None,
    ) -> Run:
        """Start a run of the workflow with this name.

        With an ``idempotency_key``, starting again returns the first run, with
        ``created`` False.
        """
        body = _wire.given(workflow=workflow, input=input, version=version, idempotency_key=idempotency_key)
        response = await self._client._send(
            "POST", "/v1/workflows", json=body, repeatable=bool(idempotency_key)
        )
        return replace(decode(Run, response.json()), created=response.status_code == 201)

    async def get(self, run_id: str, *, at: int | None = None) -> Run:
        """A run as it is, or as it was right after an entry of its history:
        ``at`` is the entry's ``seq``."""
        path = _wire.path("workflows", run_id)
        if at is not None:
            path = _wire.path("workflows", run_id, "history", str(at))
        return decode(Run, (await self._client._send("GET", path)).json())

    async def history(self, run_id: str, *, after: int | None = None, limit: int | None = None) -> History:
        """What happened to a run, oldest first, at most ``limit`` entries (100
        if not given, up to 1000).

        To page, pass the last entry's ``seq`` as ``after``.
        """
        path = _wire.path("workflows", run_id, "history")
        params = {"after": after, "limit": limit}
        return decode(History, (await self._client._send("GET", path, params=params)).json())

    async def fork(
        self,
        run_id: str,
        from_step: str,
        input: Mapping[str, Any] | None = None,
        *,
        version: int | None = None,
        idempotency_key: str | None = None,
    ) -> Run:
        """Start a new run from a finished one, at a step.

        That step and everything after it run anew. What else had completed,
        and was not undone, keeps its result. ``input`` has the inputs to
        change, and ``version`` is another version of the definition.
        """
        body = _wire.given(from_step=from_step, input=input, version=version, idempotency_key=idempotency_key)
        response = await self._client._send(
            "POST", _wire.path("workflows", run_id, "fork"), json=body, repeatable=bool(idempotency_key)
        )
        return replace(decode(Run, response.json()), created=response.status_code == 201)

    async def list(
        self, *, workflow: str | None = None, status: str | None = None, limit: int | None = None
    ) -> List[Run]:
        """Runs, newest first, without their steps."""
        params = {"workflow": workflow, "status": status, "limit": limit}
        return decode(List[Run], (await self._client._send("GET", "/v1/workflows", params=params)).json())

    async def cancel(self, run_id: str) -> Run:
        """Cancel a run: stop its running steps and undo the completed ones."""
        response = await self._client._send("POST", _wire.path("workflows", run_id, "cancel"))
        return decode(Run, response.json())

    async def wait(self, run_id: str, *, timeout: float | None = None, poll: float = 0.5) -> Run:
        """Wait until the run has ended, and return it, however it ended.

        Raises WaitTimeoutError after ``timeout`` seconds.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            run = await self.get(run_id)
            if run.done:
                return run
            if deadline is not None and time.monotonic() + poll > deadline:
                raise WaitTimeoutError(f"run {run_id} is still {run.status} after {timeout} s")
            await asyncio.sleep(poll)

    async def follow(self, run_id: str, *, output: bool = True) -> AsyncIterator[Run | TaskOutput]:
        """Follow a run live until it ends.

        Yields a Run at the start and after every change, and a TaskOutput for
        each piece its tasks write: a command's output, or a model's answer as
        it is written. The last one is the finished Run. ``output=False`` leaves
        out the output.

        When the connection breaks, e.g. because the server restarts, it
        connects again. No output comes twice, but a Run may. The server only
        sends the output of tasks that run while you are connected: what a task
        wrote before it ended without you is only in ``tasks.logs``.
        """
        path = _wire.path("workflows", run_id, "events")
        follower = _wire.Follower()
        failures = 0
        while True:
            error: ConductorError = ConnectionFailedError("the server keeps ending the stream of the run")
            try:
                async with self._client._stream(path, {"output": output}, _wire.FOLLOW_SILENCE) as response:
                    follower.connected()
                    async for chunk in response.aiter_bytes():
                        for event in follower.feed(chunk):
                            yield event
                            if isinstance(event, Run):
                                failures = 0
                                if event.done:
                                    return
            except ConnectionFailedError as e:
                error = e
            except APIError as e:
                if e.status_code < 500 and e.status_code != 429:
                    raise
                error = e
            failures += 1
            if failures > _wire.FOLLOW_FAILURES:
                raise error
            await asyncio.sleep(min(failures * 0.25, 2.0))

    async def items(self, run_id: str, step: str, *, at: int | None = None) -> List[Item]:
        """The items of a step with for_each, in order, as they are or, like
        with ``get``, as they were."""
        path = _wire.path("workflows", run_id, "steps", step, "items")
        response = await self._client._send("GET", path, params={"at": at})
        return decode(List[Item], response.json())

    async def approvals(self) -> List[Approval]:
        """The approval steps that wait for a decision, in all runs."""
        return decode(List[Approval], (await self._client._send("GET", "/v1/approvals")).json())

    async def approve(self, run_id: str, step: str, comment: str = "") -> Run:
        """Approve a waiting approval step."""
        path = _wire.path("workflows", run_id, "steps", step, "approve")
        return decode(Run, (await self._client._send("POST", path, json={"comment": comment})).json())

    async def reject(self, run_id: str, step: str, comment: str = "") -> Run:
        """Reject a waiting approval step. The run fails and undoes what it did."""
        path = _wire.path("workflows", run_id, "steps", step, "reject")
        return decode(Run, (await self._client._send("POST", path, json={"comment": comment})).json())

    async def signal(self, run_id: str, name: str, payload: Mapping[str, Any] | None = None) -> bool:
        """Send a run a signal. The payload's fields become the outputs of the
        step that waits for it. False if none does yet: the signal is kept."""
        path = _wire.path("workflows", run_id, "signals", name)
        response = await self._client._send("POST", path, json=payload or {})
        return bool(response.json()["delivered"])


class AsyncAgentRuns:
    """The agents of agent steps, at ``client.agent_runs``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def get(self, agent_run_id: str) -> AgentRun:
        """An agent's conversation and calls. A step's ``agent_run_id`` names it."""
        return decode(
            AgentRun, (await self._client._send("GET", _wire.path("agent-runs", agent_run_id))).json()
        )


class AsyncSchedules:
    """Cron schedules, at ``client.schedules``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def create(
        self,
        name: str,
        cron: str,
        *,
        workflow: str | None = None,
        input: Mapping[str, Any] | None = None,
        version: int | None = None,
        task: TaskTemplate | None = None,
        timezone: str | None = None,
        misfire_policy: str | None = None,
        enabled: bool | None = None,
    ) -> Schedule:
        """Start a ``workflow``, with ``input``, or submit a ``task`` at the
        times ``cron`` gives: ``"0 2 * * *"``, ``"@hourly"`` or ``"@every 5m"``.

        ``misfire_policy`` is what happens to times missed while the server was
        down: ``skip``, the default, ``run_once`` or ``catch_up``.
        """
        body = _schedule_body(name, cron, workflow, input, version, task, timezone, misfire_policy, enabled)
        response = await self._client._send("POST", "/v1/schedules", json=body)
        return replace(decode(Schedule, response.json()), created=True)

    async def put(
        self,
        name: str,
        cron: str,
        *,
        workflow: str | None = None,
        input: Mapping[str, Any] | None = None,
        version: int | None = None,
        task: TaskTemplate | None = None,
        timezone: str | None = None,
        misfire_policy: str | None = None,
        enabled: bool | None = None,
    ) -> Schedule:
        """Like ``create``, but replace the settings of a schedule that exists."""
        body = _schedule_body(name, cron, workflow, input, version, task, timezone, misfire_policy, enabled)
        response = await self._client._send("PUT", _wire.path("schedules", name), json=body)
        return replace(decode(Schedule, response.json()), created=response.status_code == 201)

    async def list(self) -> List[Schedule]:
        return decode(List[Schedule], (await self._client._send("GET", "/v1/schedules")).json())

    async def get(self, name: str) -> Schedule:
        return decode(Schedule, (await self._client._send("GET", _wire.path("schedules", name))).json())

    async def delete(self, name: str) -> None:
        await self._client._send("DELETE", _wire.path("schedules", name))

    async def pause(self, name: str) -> Schedule:
        return decode(
            Schedule, (await self._client._send("POST", _wire.path("schedules", name, "pause"))).json()
        )

    async def resume(self, name: str) -> Schedule:
        return decode(
            Schedule, (await self._client._send("POST", _wire.path("schedules", name, "resume"))).json()
        )

    async def trigger(self, name: str) -> Schedule:
        """Run it now, whatever its next time is."""
        response = await self._client._send("POST", _wire.path("schedules", name, "trigger"))
        return decode(Schedule, response.json())


class AsyncWebhooks:
    """Webhooks, which start runs on other services' events, at ``client.webhooks``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def create(
        self,
        name: str,
        *,
        provider: str,
        workflow: str,
        input: Mapping[str, Any] | None = None,
        events: Sequence[str] | None = None,
        match: Mapping[str, str] | None = None,
        secret: str | None = None,
        version: int | None = None,
        enabled: bool | None = None,
    ) -> Webhook:
        """Start ``workflow`` for each event a sender posts to the webhook's
        ``path``, with the ``secret`` it signs them with.

        ``provider`` is github, stripe or standard. ``input`` may refer to the
        event, like ``"${{ event.issue.title }}"``. ``events`` and ``match``
        (a payload field and its value) say which events count. Without a
        ``secret`` the server makes one and returns it this once.
        """
        body = _webhook_body(name, provider, workflow, input, events, match, secret, version, enabled)
        return decode(Webhook, (await self._client._send("POST", "/v1/webhooks", json=body)).json())

    async def update(
        self,
        name: str,
        *,
        provider: str,
        workflow: str,
        input: Mapping[str, Any] | None = None,
        events: Sequence[str] | None = None,
        match: Mapping[str, str] | None = None,
        secret: str | None = None,
        version: int | None = None,
        enabled: bool | None = None,
    ) -> Webhook:
        """Replace all settings of a webhook. Only the secret stays if left out."""
        body = _webhook_body(name, provider, workflow, input, events, match, secret, version, enabled)
        return decode(
            Webhook, (await self._client._send("PUT", _wire.path("webhooks", name), json=body)).json()
        )

    async def list(self) -> List[Webhook]:
        return decode(List[Webhook], (await self._client._send("GET", "/v1/webhooks")).json())

    async def get(self, name: str) -> Webhook:
        return decode(Webhook, (await self._client._send("GET", _wire.path("webhooks", name))).json())

    async def delete(self, name: str) -> None:
        await self._client._send("DELETE", _wire.path("webhooks", name))

    async def pause(self, name: str) -> Webhook:
        return decode(
            Webhook, (await self._client._send("POST", _wire.path("webhooks", name, "pause"))).json()
        )

    async def resume(self, name: str) -> Webhook:
        return decode(
            Webhook, (await self._client._send("POST", _wire.path("webhooks", name, "resume"))).json()
        )

    async def events(self, name: str, *, limit: int | None = None) -> List[WebhookEvent]:
        """The latest events a webhook received, newest first, without payloads."""
        path = _wire.path("webhooks", name, "events")
        return decode(
            List[WebhookEvent], (await self._client._send("GET", path, params={"limit": limit})).json()
        )

    async def event(self, name: str, event_id: str) -> WebhookEvent:
        """One event, with its payload."""
        path = _wire.path("webhooks", name, "events", event_id)
        return decode(WebhookEvent, (await self._client._send("GET", path)).json())

    async def replay(self, name: str, event_id: str) -> WebhookEvent:
        """Start another run for an event. Returns the new event that stands
        for it."""
        path = _wire.path("webhooks", name, "events", event_id, "replay")
        return decode(WebhookEvent, (await self._client._send("POST", path)).json())


class AsyncQueues:
    """Queues and their limits, at ``client.queues``."""

    def __init__(self, client: AsyncClient) -> None:
        self._client = client

    async def list(self) -> List[Queue]:
        return decode(List[Queue], (await self._client._send("GET", "/v1/queues")).json())

    async def put(
        self,
        name: str,
        *,
        concurrency_limit: int | None = None,
        rate_limit: int | None = None,
        rate_period_seconds: int | None = None,
        tokens_per_minute: int | None = None,
        paused: bool = False,
    ) -> Queue:
        """Set all of a queue's limits. One that is left out is removed."""
        body = _wire.given(
            concurrency_limit=concurrency_limit,
            rate_limit=rate_limit,
            rate_period_seconds=rate_period_seconds,
            tokens_per_minute=tokens_per_minute,
            paused=paused,
        )
        return decode(Queue, (await self._client._send("PUT", _wire.path("queues", name), json=body)).json())

    async def delete(self, name: str) -> None:
        await self._client._send("DELETE", _wire.path("queues", name))


def _schedule_body(
    name: str,
    cron: str,
    workflow: str | None,
    input: Mapping[str, Any] | None,
    version: int | None,
    task: TaskTemplate | None,
    timezone: str | None,
    misfire_policy: str | None,
    enabled: bool | None,
) -> dict[str, Any]:
    return _wire.given(
        name=name,
        cron=cron,
        workflow=_wire.given(name=workflow, input=input, version=version) if workflow else None,
        task=_wire.task_body(task) if task else None,
        timezone=timezone,
        misfire_policy=misfire_policy,
        enabled=enabled,
    )


def _webhook_body(
    name: str,
    provider: str,
    workflow: str,
    input: Mapping[str, Any] | None,
    events: Sequence[str] | None,
    match: Mapping[str, str] | None,
    secret: str | None,
    version: int | None,
    enabled: bool | None,
) -> dict[str, Any]:
    return _wire.given(
        name=name,
        provider=provider,
        workflow=workflow,
        input=input,
        events=events,
        match=match,
        secret=secret,
        version=version,
        enabled=enabled,
    )
