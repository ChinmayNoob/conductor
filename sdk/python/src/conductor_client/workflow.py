"""Workflows written in Python.

A Workflow is only a way to write a definition: it holds the same steps and
settings as the YAML and becomes the same JSON. Nothing here runs a step. That
is done by Conductor's workers, once the definition is applied and started.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from .specs import Action, AgentMCP, AgentTool, Budget, Duration, RunCode, Scheduling, StepOptions

if TYPE_CHECKING:
    from typing_extensions import Unpack

# References to values that are only known when the workflow runs. They are
# plain strings, so they fit wherever text does, f-strings included. The server
# refuses them in shell commands: pass values to those in ``env``.
run_id = "${{ workflow.id }}"
item = "${{ item }}"
item_index = "${{ item_index }}"


def item_field(path: str) -> str:
    """A field of the item in a step with for_each, e.g. ``"owner.id"``."""
    return f"${{{{ item.{path} }}}}"


class Step:
    """A step of a workflow. ``step["key"]`` refers to one of its outputs."""

    def __init__(self, name: str, settings: dict[str, Any], after: object = ()) -> None:
        self.name = name
        self._settings = settings
        self._after = [s.name if isinstance(s, Step) else str(s) for s in _several(after)]

    def __getitem__(self, output: str) -> str:
        if not isinstance(output, str):  # else Python would try to iterate over a step
            raise TypeError("a step's outputs are named by strings")
        return f"${{{{ steps.{self.name}.outputs.{output} }}}}"

    def __repr__(self) -> str:
        return f"Step({self.name!r})"

    def __format__(self, spec: str) -> str:
        raise TypeError(f'a step is no text; use one of its outputs, like {self.name}["text"]')

    def compensate(self, action: str | Action) -> Step:
        """Say how to undo the step, like the option of the same name. Use this
        when the action refers to the step's own outputs."""
        self._settings["compensate"] = plain(action)
        return self


class Workflow:
    """A workflow definition. Add steps with the methods named after their
    types, then hand it to ``client.workflows.apply``.

    Steps run as soon as the steps they depend on are done, so independent
    steps run at the same time. A step depends on those whose outputs it uses,
    and on those named in ``after``.

    The server checks definitions; this class doesn't try to.
    """

    def __init__(
        self,
        name: str,
        *,
        description: str | None = None,
        tool: bool | None = None,
        defaults: Scheduling | None = None,
        budget: Budget | None = None,
    ) -> None:
        self.name = name
        self.steps: list[Step] = []
        self._inputs: dict[str, dict[str, Any]] = {}
        self._settings = _given(
            {"name": name, "description": description, "tool": tool, "defaults": defaults, "budget": budget}
        )

    def input(
        self,
        name: str,
        *,
        required: bool | None = None,
        default: object = None,
        description: str | None = None,
    ) -> str:
        """Declare an input and return a reference to it.

        Once one input is declared, runs may only pass declared ones. Commands
        see it as ``$INPUT_<NAME>``. A default that is no string becomes its
        JSON text, as a value given to a run does.
        """
        text = (
            default
            if default is None or isinstance(default, str)
            else json.dumps(default, ensure_ascii=False)
        )
        self._inputs[name] = _given({"required": required, "default": text, "description": description})
        return f"${{{{ inputs.{name} }}}}"

    # --- Steps ---

    def shell(self, name: str, run: str, **options: Unpack[StepOptions]) -> Step:
        """Run a command with ``sh -c``. Its outputs are the ``key=value`` lines
        it appends to the file ``$CONDUCTOR_OUTPUT``."""
        return self._add(name, {"run": run}, options)

    def http(
        self,
        name: str,
        url: str,
        *,
        method: str | None = None,
        headers: Mapping[str, str] | None = None,
        body: str | None = None,
        expect_status: Sequence[int] | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Send an HTTP request. Outputs: ``status`` and ``body``."""
        spec = _given(
            {"url": url, "method": method, "headers": headers, "body": body, "expect_status": expect_status}
        )
        return self._add(name, {"http": spec}, options)

    def container(
        self,
        name: str,
        image: str,
        command: Sequence[str] | None = None,
        *,
        memory: str | None = None,
        cpus: float | None = None,
        network: str | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Run a container, on workers that have Docker."""
        spec = _given(
            {"image": image, "command": command, "memory": memory, "cpus": cpus, "network": network}
        )
        return self._add(name, {"container": spec}, options)

    def k8s(
        self,
        name: str,
        image: str,
        args: Sequence[str] | None = None,
        *,
        command: Sequence[str] | None = None,
        cpu: str | None = None,
        memory: str | None = None,
        service_account: str | None = None,
        node_selector: Mapping[str, str] | None = None,
        run_as_user: int | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Run a Kubernetes pod, on workers that have this enabled."""
        spec = _given(
            {
                "image": image,
                "command": command,
                "args": args,
                "cpu": cpu,
                "memory": memory,
                "service_account": service_account,
                "node_selector": node_selector,
                "run_as_user": run_as_user,
            }
        )
        return self._add(name, {"k8s": spec}, options)

    def llm(
        self,
        name: str,
        prompt: str,
        *,
        model: str | None = None,
        system: str | None = None,
        schema: Mapping[str, Any] | None = None,
        max_tokens: int | None = None,
        temperature: float | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Ask a language model. The output is ``text``, or with a JSON Schema
        the fields of the object the model answers with."""
        spec = _given(
            {
                "model": model,
                "system": system,
                "prompt": prompt,
                "schema": schema,
                "max_tokens": max_tokens,
                "temperature": temperature,
            }
        )
        return self._add(name, {"llm": spec}, options)

    def sandbox(
        self,
        name: str,
        code: str,
        *,
        language: str | None = None,
        files: Mapping[str, str] | None = None,
        files_from: str | None = None,
        image: str | None = None,
        memory: str | None = None,
        cpus: float | None = None,
        processes: int | None = None,
        disk: str | None = None,
        max_output: str | None = None,
        program_timeout: Duration | None = None,
        gvisor: bool | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Run Python, or another ``language``, that nobody has reviewed: with
        no network, no secrets and limits on what it uses.

        ``program_timeout`` is for the program alone, ``timeout`` for the whole
        step. The output ``files`` stands for the files it left; give it to
        another step as ``files_from``. Other outputs are the ``key=value``
        lines it appends to the file ``$CONDUCTOR_OUTPUT``.
        """
        spec = _given(
            {
                "language": language,
                "code": code,
                "files": files,
                "files_from": files_from,
                "image": image,
                "memory": memory,
                "cpus": cpus,
                "processes": processes,
                "disk": disk,
                "max_output": max_output,
                "timeout": program_timeout,
                "gvisor": gvisor,
            }
        )
        return self._add(name, {"sandbox": spec}, options)

    def agent(
        self,
        name: str,
        prompt: str,
        *,
        tools: Sequence[AgentTool] | None = None,
        mcp: Sequence[AgentMCP] | None = None,
        run_code: RunCode | None = None,
        model: str | None = None,
        system: str | None = None,
        max_tokens: int | None = None,
        temperature: float | None = None,
        max_turns: int | None = None,
        max_tool_calls: int | None = None,
        max_duration: Duration | None = None,
        budget: Budget | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Let a model call tools until it has an answer: the output ``answer``.

        Every model call and every tool call is a task of its own, so a crash
        repeats only the call it interrupted.

        With ``run_code``, the model may write programs and run them in a
        sandbox: ``{}`` for the default limits. They share their files, which
        the output ``files`` stands for in the end.
        """
        spec = _given(
            {
                "model": model,
                "system": system,
                "prompt": prompt,
                "tools": tools,
                "mcp": mcp,
                "run_code": run_code,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "max_turns": max_turns,
                "max_tool_calls": max_tool_calls,
                "max_duration": max_duration,
                "budget": budget,
            }
        )
        return self._add(name, {"agent": spec}, options)

    def mcp(
        self,
        name: str,
        tool: str,
        *,
        url: str | None = None,
        headers: Mapping[str, str] | None = None,
        command: str | None = None,
        arguments: Mapping[str, Any] | None = None,
        **options: Unpack[StepOptions],
    ) -> Step:
        """Call one tool of an MCP server, reached by ``url`` or started by
        ``command``. Outputs: ``text`` and the fields of a structured result."""
        spec = _given(
            {"url": url, "headers": headers, "command": command, "tool": tool, "arguments": arguments}
        )
        return self._add(name, {"mcp": spec}, options)

    def approval(
        self,
        name: str,
        message: str | None = None,
        *,
        timeout: Duration | None = None,
        on_timeout: str | None = None,
        after: object = (),
    ) -> Step:
        """Wait for a person to approve or reject. Rejecting fails the run.

        After ``timeout``, ``on_timeout`` decides: ``"reject"``, the default, or
        ``"approve"``. Outputs: ``comment`` and ``decided_by``.
        """
        spec = _given({"message": message, "timeout": timeout, "on_timeout": on_timeout})
        # Without settings, only the type says what the step is.
        return self._add(name, {"approval": spec} if spec else {"type": "approval"}, {"after": after})

    def signal(
        self, name: str, signal: str | None = None, *, timeout: Duration | None = None, after: object = ()
    ) -> Step:
        """Wait for a signal, by default one named like the step. The fields of
        its payload are the outputs. After ``timeout`` the step fails."""
        spec = _given({"name": signal or name, "timeout": timeout})
        return self._add(name, {"signal": spec}, {"after": after})

    def _add(self, name: str, action: Mapping[str, Any], options: StepOptions) -> Step:
        settings = {k: v for k, v in options.items() if k != "after"}
        step = Step(name, plain({**action, **settings}), options.get("after") or ())
        self.steps.append(step)
        return step

    # --- The definition ---

    def to_dict(self) -> dict[str, Any]:
        """The definition, as the server takes it."""
        out = dict(self._settings)
        if self._inputs:
            out["inputs"] = self._inputs
        out["steps"] = []
        for step in self.steps:
            after = self._depends_on(step)
            out["steps"].append(
                {"name": step.name, **({"depends_on": after} if after else {}), **step._settings}
            )
        return out

    def to_json(self, indent: int | None = 2) -> str:
        """The definition as JSON, which is also YAML: save it to a file and
        ``conductorctl workflow apply -f`` takes it."""
        return dumps(self.to_dict(), indent)

    def _depends_on(self, step: Step) -> list[str]:
        """The steps named in ``after``, and those whose outputs are used unless
        another dependency waits for them already."""
        named = step._after
        used = [s for s in dict.fromkeys(_steps_used(step._settings)) if s != step.name and s not in named]
        return named + [
            s for s in used if not any(s in self._ancestors(other) for other in [*named, *used] if other != s)
        ]

    def _ancestors(self, name: str) -> set[str]:
        by_name = {s.name: s for s in self.steps}
        found: set[str] = set()
        todo = [name]
        while todo:
            step = by_name.get(todo.pop())
            if step is None:
                continue  # unknown: the server says so
            before = {*step._after, *_steps_used(step._settings)} - found - {step.name}
            found |= before
            todo.extend(before)
        return found


_step_ref = re.compile(r"\$\{\{\s*steps\.([^.}\s]+)\.outputs\.")


def _steps_used(value: Any) -> Iterator[str]:
    """The names of the steps that expressions in ``value`` refer to."""
    if isinstance(value, str):
        yield from _step_ref.findall(value)
    elif isinstance(value, dict):
        for v in value.values():
            yield from _steps_used(v)
    elif isinstance(value, list):
        for v in value:
            yield from _steps_used(v)


def _several(value: object) -> Iterable[object]:
    if isinstance(value, (Step, str)):
        return (value,)
    if isinstance(value, Iterable):
        return value
    raise TypeError(f"after takes steps or their names, not {value!r}")


def _given(settings: Mapping[str, Any]) -> dict[str, Any]:
    """The settings that were given. What is None is left to the server."""
    return {k: plain(v) for k, v in settings.items() if v is not None}


def plain(value: Any) -> Any:
    """Copy a value into what JSON has."""
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, Mapping):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, Iterable) and not isinstance(value, (str, bytes)):
        return [plain(v) for v in value]
    return value


def dumps(value: Any, indent: int | None = None) -> str:
    """JSON that a YAML parser reads the same way.

    The server parses definitions as YAML, of which JSON is a subset but for
    two things: YAML knows no surrogate pairs (``\\ud83d\\ude00``, which json
    writes by default), and forbids or folds some characters unless escaped.
    """
    text = json.dumps(value, ensure_ascii=False, allow_nan=False, indent=indent)
    return re.sub("[\x7f-\x9f\u2028\u2029\ufeff\ufffe\uffff]", lambda m: f"\\u{ord(m[0]):04x}", text)
