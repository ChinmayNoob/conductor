"""The settings of tasks and steps, as typed dictionaries.

Names and meaning are the server's: what docs/slashdocs says about a field of a
YAML definition holds here too. At run time these are plain dicts.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any, TypeAlias, TypedDict

if TYPE_CHECKING:  # in typing itself only from Python 3.11
    from typing_extensions import Required

Duration: TypeAlias = "str | int | float | timedelta"
"""``"90s"``, ``"1h30m"``, a number of seconds, or a timedelta."""


class HTTPSpec(TypedDict, total=False):
    url: Required[str]
    method: str
    headers: Mapping[str, str]
    body: str
    expect_status: Sequence[int]


class ContainerSpec(TypedDict, total=False):
    image: Required[str]
    command: Sequence[str]
    memory: str
    cpus: float
    network: str


class K8sSpec(TypedDict, total=False):
    image: Required[str]
    command: Sequence[str]
    args: Sequence[str]
    cpu: str
    memory: str
    service_account: str
    node_selector: Mapping[str, str]
    run_as_user: int


class LLMSpec(TypedDict, total=False):
    prompt: Required[str]
    model: str
    system: str
    schema: Mapping[str, Any]
    max_tokens: int
    temperature: float


class MCPSpec(TypedDict, total=False):
    """One tool of an MCP server, reached by ``url`` or started by ``command``."""

    tool: Required[str]
    url: str
    headers: Mapping[str, str]
    command: str
    arguments: Mapping[str, Any]


class RunCode(TypedDict, total=False):
    """What the programs that an agent writes run with. Sizes are text such as
    ``"256m"``; ``language`` is ``"python"`` or ``"shell"``."""

    language: str
    files: Mapping[str, str]
    files_from: str
    image: str
    memory: str
    cpus: float
    processes: int
    disk: str
    max_output: str
    timeout: Duration
    gvisor: bool


class SandboxSpec(RunCode, total=False):
    """A program that nobody has reviewed, and what it runs with."""

    code: Required[str]


class Budget(TypedDict, total=False):
    max_tokens: int
    max_cost_usd: float


class AgentTool(TypedDict, total=False):
    """A command a model may call. ``parameters`` is a JSON Schema object; the
    arguments arrive as ``$ARG_<NAME>`` and, as JSON, in ``$TOOL_ARGS``."""

    name: Required[str]
    run: Required[str]
    description: str
    parameters: Mapping[str, Any]
    timeout: Duration


class AgentMCP(TypedDict, total=False):
    """An MCP server whose tools an agent may call."""

    name: Required[str]
    url: str
    headers: Mapping[str, str]
    command: str
    tools: Sequence[str]
    timeout: Duration


class TaskTemplate(TypedDict, total=False):
    """What a schedule submits each time. ``type`` follows from the settings."""

    type: str
    command: str
    http: HTTPSpec
    container: ContainerSpec
    k8s: K8sSpec
    llm: LLMSpec
    mcp: MCPSpec
    sandbox: SandboxSpec
    env: Mapping[str, str]
    labels: Mapping[str, str]
    queue: str
    priority: int
    max_retries: int
    retry_delay_seconds: int
    timeout_seconds: int


class Action(TypedDict, total=False):
    """What undoes a step, when a shell command won't do: the settings of one
    type, e.g. ``{"http": {"method": "DELETE", "url": ...}}``."""

    type: str
    run: str
    http: HTTPSpec
    container: ContainerSpec
    k8s: K8sSpec
    llm: LLMSpec
    mcp: MCPSpec
    sandbox: SandboxSpec
    env: Mapping[str, str]


class Scheduling(TypedDict, total=False):
    """How tasks are run. For one step, or as the defaults of a workflow."""

    retries: int
    retry_delay: Duration
    timeout: Duration
    priority: int
    queue: str
    labels: Mapping[str, str]


class StepOptions(Scheduling, total=False):
    """What every step that runs something accepts.

    ``after`` names the steps to wait for: Step objects or names, one or
    several. Steps whose outputs are used are waited for without being named.
    """

    after: object  # a Step, a name, or an iterable of them
    env: Mapping[str, str]
    for_each: str | Iterable[Any]
    max_parallel: int
    max_failures: int
    compensate: str | Action
