"""The package against docs/openapi.json, which is made from the server's own
types: every operation, setting and field is either here or left out below."""

from __future__ import annotations

import dataclasses
import json
import re
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from conftest import MakeClient

from conductor_client import Workflow, models, specs

REPOSITORY = Path(__file__).parents[3]
API = json.loads((REPOSITORY / "docs" / "openapi.json").read_text(encoding="utf-8"))
SCHEMAS: dict[str, Any] = API["components"]["schemas"]

ADMIN = "administration, which is conductorctl's job; client.request reaches it"
ASSISTANT = "the operations assistant, for people at a terminal or the dashboard"
CODE = "what App.serve speaks; test_app.py and test_app_integration.py have it"
LEFT_OUT = {
    "pollCode": CODE,
    "startCodeStep": CODE,
    "reportCodeStep": CODE,
    "endCodeTurn": CODE,
    "getOpenAPI": "describes the API; nothing to do with it at run time",
    "receiveEvent": "for the services that send events, which sign them and have no API key",
    "createDefinition": "the same as putDefinition",
    "getTimeline": "draws the dashboard's chart",
    "getCluster": ADMIN,
    "listWorkers": ADMIN,
    "listNamespaces": ADMIN,
    "createNamespace": ADMIN,
    "updateNamespace": ADMIN,
    "listAPIKeys": ADMIN,
    "createAPIKey": ADMIN,
    "revokeAPIKey": ADMIN,
    "ask": ASSISTANT,
    "draftWorkflow": ASSISTANT,
    "explainTask": ASSISTANT,
    "getExplanation": ASSISTANT,
}
SETTINGS_LEFT_OUT = {
    "CreateTaskRequest": {"data": "the older name for command"},
    "LLMSpec": {"messages": "set by the engine for agents", "tools": "set by the engine for agents"},
    "MCPSpec": dict.fromkeys(("coerce", "for_agent", "list", "only"), "set by the engine"),
    "WorkflowDefinition": {"code": "App.serve registers workflows as code"},
    "StepDefinition": {"type": "follows from the settings, except for an approval without any"},
    "Compensation": {
        "approval": "undoing doesn't wait",
        "signal": "undoing doesn't wait",
        "agent": "undoing should not be left to a model",
    },
}

AT = datetime(2026, 12, 22, tzinfo=timezone.utc)
HTTP: specs.HTTPSpec = {
    "url": "u",
    "method": "GET",
    "headers": {"a": "b"},
    "body": "b",
    "expect_status": [200],
}
CONTAINER: specs.ContainerSpec = {
    "image": "i",
    "command": ["c"],
    "memory": "1m",
    "cpus": 0.5,
    "network": "none",
}
K8S: specs.K8sSpec = {
    "image": "i",
    "command": ["c"],
    "args": ["a"],
    "cpu": "1",
    "memory": "1Mi",
    "service_account": "s",
    "node_selector": {"a": "b"},
    "run_as_user": 1,
}
LLM: specs.LLMSpec = {
    "prompt": "p",
    "model": "m",
    "system": "s",
    "schema": {"type": "object"},
    "max_tokens": 1,
    "temperature": 0.5,
}
MCP: specs.MCPSpec = {"tool": "t", "url": "u", "headers": {"a": "b"}, "command": "c", "arguments": {"a": 1}}
RUN_CODE: specs.RunCode = {
    "language": "python",
    "files": {"a": "b"},
    "files_from": "f",
    "image": "i",
    "memory": "64m",
    "cpus": 0.5,
    "processes": 8,
    "disk": "1m",
    "max_output": "1k",
    "timeout": "1s",
    "gvisor": True,
}
SANDBOX: specs.SandboxSpec = {"code": "c", **RUN_CODE}
TASK: specs.TaskTemplate = {
    "command": "c",
    "http": HTTP,
    "container": CONTAINER,
    "k8s": K8S,
    "llm": LLM,
    "mcp": MCP,
    "sandbox": SANDBOX,
    "env": {"a": "b"},
    "labels": {"a": "b"},
    "queue": "q",
    "priority": 1,
    "max_retries": 1,
    "retry_delay_seconds": 1,
    "timeout_seconds": 1,
}
SCHEDULE: dict[str, Any] = {
    "workflow": "w",
    "input": {},
    "version": 1,
    "task": TASK,
    "timezone": "UTC",
    "misfire_policy": "skip",
    "enabled": True,
}
WEBHOOK: dict[str, Any] = {
    "provider": "github",
    "workflow": "w",
    "input": {},
    "events": ["push"],
    "match": {"a": "b"},
    "secret": "s",
    "version": 1,
    "enabled": True,
}


def every_step() -> Workflow:
    """A definition with every type of step and every setting there is."""
    budget: specs.Budget = {"max_tokens": 1, "max_cost_usd": 0.5}
    defaults: specs.Scheduling = {
        "retries": 1,
        "retry_delay": "1s",
        "timeout": "1s",
        "priority": 1,
        "queue": "q",
        "labels": {"a": "b"},
    }
    wf = Workflow("w", description="d", tool=True, defaults=defaults, budget=budget)
    wf.input("i", required=True, default="x", description="d")
    undo: specs.Action = {
        "type": "http",
        "run": "r",
        "http": HTTP,
        "container": CONTAINER,
        "k8s": K8S,
        "llm": LLM,
        "mcp": MCP,
        "sandbox": SANDBOX,
        "env": {"a": "b"},
    }
    wf.shell(
        "shell",
        "r",
        env={"a": "b"},
        for_each=["x"],
        max_parallel=1,
        max_failures=1,
        compensate=undo,
        **defaults,
    )
    wf.http("http", **HTTP)
    wf.container("container", **CONTAINER)
    wf.k8s("k8s", **K8S)
    wf.llm("llm", **LLM)
    wf.mcp("mcp", **MCP)
    wf.sandbox(
        "sandbox",
        "c",
        language="python",
        files={"a": "b"},
        files_from="f",
        image="i",
        memory="64m",
        cpus=0.5,
        processes=8,
        disk="1m",
        max_output="1k",
        program_timeout="1s",
        gvisor=True,
    )
    wf.approval("approval", "m", timeout="1s", on_timeout="approve", after="shell")
    wf.signal("signal", "s", timeout="1s")
    tool: specs.AgentTool = {
        "name": "t",
        "run": "r",
        "description": "d",
        "parameters": {"type": "object"},
        "timeout": "1s",
    }
    server: specs.AgentMCP = {
        "name": "m",
        "url": "u",
        "headers": {"a": "b"},
        "command": "c",
        "tools": ["t"],
        "timeout": "1s",
    }
    wf.agent(
        "agent",
        "p",
        tools=[tool],
        mcp=[server],
        run_code=RUN_CODE,
        model="m",
        system="s",
        max_tokens=1,
        temperature=0.5,
        max_turns=1,
        max_tool_calls=1,
        max_duration="1s",
        budget=budget,
    )
    return wf


# The call for each operation, with everything it accepts.
CALLS: dict[str, Callable[[Any], object]] = {
    "health": lambda c: c.health(),
    "getStats": lambda c: c.stats(),
    "createTask": lambda c: c.tasks.submit(**TASK, delay_seconds=1, scheduled_at=AT, idempotency_key="k"),
    "getTask": lambda c: c.tasks.get("x"),
    "listTasks": lambda c: c.tasks.list(
        status="FAILED", queue="q", search="s", workflow_id="r", before=AT, limit=1
    ),
    "listDeadLetter": lambda c: c.tasks.dead_letter(queue="q", limit=1),
    "listTaskAttempts": lambda c: c.tasks.attempts("x"),
    "cancelTask": lambda c: c.tasks.cancel("x"),
    "requeueTask": lambda c: c.tasks.requeue("x"),
    "getTaskFile": lambda c: c.tasks.file("x", "x"),
    "getTaskLogs": lambda c: list(c.tasks.follow_logs("x")),
    "putDefinition": lambda c: c.workflows.apply(every_step()),
    "listDefinitions": lambda c: c.workflows.list(),
    "getDefinition": lambda c: c.workflows.get("x", version=1),
    "startWorkflow": lambda c: c.runs.start("w", {}, version=1, idempotency_key="k"),
    "getWorkflow": lambda c: c.runs.get("x"),
    "getWorkflowAt": lambda c: c.runs.get("x", at=1),
    "listWorkflowHistory": lambda c: c.runs.history("x", after=1, limit=1),
    "forkWorkflow": lambda c: c.runs.fork("x", "s", {}, version=1, idempotency_key="k"),
    "listWorkflows": lambda c: c.runs.list(workflow="w", status="FAILED", limit=1),
    "cancelWorkflow": lambda c: c.runs.cancel("x"),
    "watchWorkflow": lambda c: next(c.runs.follow("x")),
    "listStepItems": lambda c: c.runs.items("x", "x", at=1),
    "listApprovals": lambda c: c.runs.approvals(),
    "approveStep": lambda c: c.runs.approve("x", "x", "c"),
    "rejectStep": lambda c: c.runs.reject("x", "x", "c"),
    "signalWorkflow": lambda c: c.runs.signal("x", "x", {"a": 1}),
    "getAgentRun": lambda c: c.agent_runs.get("x"),
    "createSchedule": lambda c: c.schedules.create("x", "@hourly", **SCHEDULE),
    "putSchedule": lambda c: c.schedules.put("x", "@hourly", **SCHEDULE),
    "listSchedules": lambda c: c.schedules.list(),
    "getSchedule": lambda c: c.schedules.get("x"),
    "deleteSchedule": lambda c: c.schedules.delete("x"),
    "pauseSchedule": lambda c: c.schedules.pause("x"),
    "resumeSchedule": lambda c: c.schedules.resume("x"),
    "triggerSchedule": lambda c: c.schedules.trigger("x"),
    "createWebhook": lambda c: c.webhooks.create("x", **WEBHOOK),
    "updateWebhook": lambda c: c.webhooks.update("x", **WEBHOOK),
    "listWebhooks": lambda c: c.webhooks.list(),
    "getWebhook": lambda c: c.webhooks.get("x"),
    "deleteWebhook": lambda c: c.webhooks.delete("x"),
    "pauseWebhook": lambda c: c.webhooks.pause("x"),
    "resumeWebhook": lambda c: c.webhooks.resume("x"),
    "listWebhookEvents": lambda c: c.webhooks.events("x", limit=1),
    "getWebhookEvent": lambda c: c.webhooks.event("x", "x"),
    "replayWebhookEvent": lambda c: c.webhooks.replay("x", "x"),
    "listQueues": lambda c: c.queues.list(),
    "putQueue": lambda c: c.queues.put(
        "x", concurrency_limit=1, rate_limit=1, rate_period_seconds=1, tokens_per_minute=1, paused=True
    ),
    "deleteQueue": lambda c: c.queues.delete("x"),
}
# Query parameters that another method sends.
QUERY_LEFT_OUT = {
    "getDefinition": {"format": "get_yaml"},
    "getTaskLogs": {"offset": "resuming a log within an attempt; runs.follow does that by itself"},
}

OPERATIONS = {
    op["operationId"]: (method.upper(), path, op)
    for path, methods in API["paths"].items()
    for method, op in methods.items()
}


def test_every_operation_is_covered_or_left_out() -> None:
    assert set(CALLS) | set(LEFT_OUT) == set(OPERATIONS)
    assert not set(CALLS) & set(LEFT_OUT)


@pytest.mark.parametrize("operation", CALLS)
def test_requests_match_the_description(make_client: MakeClient, operation: str) -> None:
    method, path, op = OPERATIONS[operation]
    requests: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        status, response = next((int(k), v) for k, v in op["responses"].items() if k.startswith("2"))
        media, content = next(iter(response.get("content", {}).items()), ("", None))
        if media == "text/event-stream":
            run = json.dumps(sample(SCHEMAS["Workflow"]))
            return httpx.Response(status, text=f"event: run\ndata: {run}\n\n")
        if media != "application/json":
            return httpx.Response(status, text="text")
        assert content
        return httpx.Response(status, json=sample(content["schema"]))

    CALLS[operation](make_client(handler=answer))
    (request,) = requests
    assert request.method == method
    assert request.url.path == re.sub(r"\{\w+\}", "x", path.replace("{seq}", "1"))

    query = {p["name"] for p in op.get("parameters", []) if p.get("in") == "query"}
    assert set(request.url.params) == query - set(QUERY_LEFT_OUT.get(operation, {}))

    body = op.get("requestBody")
    assert bool(body) == bool(request.content)
    if body:
        used: dict[str, set[str]] = {}
        check(body["content"]["application/json"]["schema"], json.loads(request.content), used)
        for name, properties in used.items():
            expected = set(SCHEMAS[name]["properties"]) - set(SETTINGS_LEFT_OUT.get(name, {}))
            assert expected <= properties, f"{name}: missing {expected - properties}"


def resolve(schema: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """A schema with its name, following references."""
    if "allOf" in schema:
        return resolve(schema["allOf"][0])
    if "$ref" in schema:
        name = schema["$ref"].rsplit("/", 1)[1]
        return name, SCHEMAS[name]
    return "", schema


def check(schema: dict[str, Any], value: Any, used: dict[str, set[str]]) -> None:
    """Check a value sent to the server, and note which properties it has."""
    name, schema = resolve(schema)
    if "properties" in schema:
        assert set(value) <= set(schema["properties"]), name
        assert set(schema.get("required", [])) <= set(value), name
        used.setdefault(name, set()).update(value)
        for key, v in value.items():
            check(schema["properties"][key], v, used)
    elif schema.get("type") == "array":
        for v in value:
            check(schema["items"], v, used)
    elif schema.get("type") in ("integer", "number", "boolean", "string"):
        types: dict[str, Any] = {"integer": int, "number": (int, float), "boolean": bool, "string": str}
        assert isinstance(value, types[schema["type"]]), (name, value)


def sample(schema: dict[str, Any]) -> Any:
    """An answer with every property there is."""
    _, schema = resolve(schema)
    if "properties" in schema:
        return {k: sample(v) for k, v in schema["properties"].items()}
    if "enum" in schema:
        return schema["enum"][-1]
    match schema.get("type"):
        case "array":
            return [sample(schema["items"])]
        case "object":
            extra = schema.get("additionalProperties")
            return {"key": sample(extra)} if isinstance(extra, dict) else {}
        case "integer":
            return 1
        case "number":
            return 0.5
        case "boolean":
            return True
        case "string":
            return "2026-12-22T10:00:00.1Z" if schema.get("format") == "date-time" else "text"
    return {"any": "thing"}


# Where a model has another name than the schema.
RENAMED = {"Run": "Workflow", "Definition": "StoredDefinition", "History": "WorkflowHistory"}
NOT_DESCRIBED = {"TaskOutput": "comes in the event stream, which OpenAPI can't describe"}
MODELS = {n: m for n, m in vars(models).items() if dataclasses.is_dataclass(m) and n not in NOT_DESCRIBED}


@pytest.mark.parametrize("name", MODELS)
def test_models_have_the_servers_fields(name: str) -> None:
    schema = SCHEMAS[RENAMED.get(name, name)]
    fields = {f.name: f for f in dataclasses.fields(MODELS[name])}
    created = {"created"}  # from the HTTP status
    assert set(fields) - created == set(schema["properties"])
    needed = {n for n, f in fields.items() if f.default is f.default_factory is dataclasses.MISSING}
    assert needed <= set(schema.get("required", []))
