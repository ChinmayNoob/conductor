# Conductor for Python

A client for [Conductor](https://github.com/ChinmayNoob/conductor), a durable task and workflow engine that needs only Postgres. With it you

- write durable workflows as [ordinary Python functions](#workflows-as-code), which survive the process they run in,
- start and follow runs from Python,
- write definitions of [workflows that Conductor's workers run](#workflows-that-workers-run): commands, requests, containers and model calls,
- read inputs and write outputs in [scripts that run as tasks](#scripts-that-run-as-a-task).

## Quick start

You need Python 3.10 or later and a running Conductor. In a clone of the repository:

```bash
docker compose up -d --build                      # Conductor at http://localhost:8081
pip install ./sdk/python                          # not on PyPI yet

export CONDUCTOR_URL=http://localhost:8081
export CONDUCTOR_API_KEY=insecure-dev-api-key     # the development default
python hello.py
```

`hello.py`:

```python
from conductor_client import Client, Workflow

wf = Workflow("hello_python")
name = wf.input("name", default="world")
greet = wf.shell("greet", 'echo "greeting=Hello, $INPUT_NAME" >> "$CONDUCTOR_OUTPUT"')
wf.shell("show", 'echo "$GREETING"', env={"GREETING": greet["greeting"]})

with Client() as client:
    client.workflows.apply(wf)  # a new version only if it changed
    run = client.runs.start("hello_python", {"name": "Ada"})
    run = client.runs.wait(run.id)
    print(run.status)  # COMPLETED
    print(run.step("greet").outputs["greeting"])  # Hello, Ada
```

[examples/python/refund_agent.py](../../examples/python/refund_agent.py) goes further: an agent looks into a refund, a person approves it, and the output is shown as it is written.

## Workflows as code

```python
from conductor_client import App, Context

app = App("shop")  # CONDUCTOR_URL and CONDUCTOR_API_KEY, or url= and api_key=


@app.workflow("order")
def order(ctx: Context, order_id: str) -> dict:
    stock = ctx.run(reserve, order_id, undo=put_back)
    for parcel in stock["parcels"]:
        ctx.run(pack, parcel, retries=5)
    if not ctx.wait_for_approval("Ship it?", timeout="1h"):
        raise RuntimeError("nobody approved it")  # put_back is called
    label, invoice = ctx.gather(ctx.start(print_label, order_id), ctx.start(send_invoice, order_id))
    ctx.sleep("3 days")
    ctx.run(ask_for_review, order_id)
    return {"label": label}


app.serve()  # until SIGTERM or Ctrl-C
```

Start a run with `client.runs.start("order", {"order_id": "1007"})`, `conductorctl workflow start`, a schedule or a webhook. [examples/python/order_workflow.py](../../examples/python/order_workflow.py) is complete: run it, and kill it in the middle.

**What happens when the process dies:** the next one calls the function again from the top. Each step that is recorded returns its result at once, so the function gets to where it was and goes on. Hence two rules: what touches the world belongs in a step, and between steps the function has to go the same way every time (`ctx.now()`, `ctx.uuid()` and `ctx.random` help).

| | |
|---|---|
| `ctx.run(f, *args, **kwargs)` | Call `f`, sync or async, as a step. Settings: `name` `retries` (3) `retry_delay` (1 s, doubling) `timeout` `undo` `at_most_once` |
| `ctx.start(...)`, `ctx.gather(...)` | Steps in parallel, each in a thread |
| `ctx.sleep(...)` | `90`, `"1h 30m"`, `"3 days"`, a `timedelta`. Holds no process |
| `ctx.wait_for_approval(question, timeout=)` | A `Decision`, true if approved |
| `ctx.wait_for_signal(name, timeout=)` | The signal's data, or `None` |
| `ctx.task(command, ...)`, `ctx.start_task(...)` | A task on a Conductor worker, with the settings of `client.tasks.submit`. `sandbox={"code": ...}` runs [code nobody has reviewed](#code-that-nobody-has-reviewed) |

- A step whose process dies in the middle is called again. `current_step().idempotency_key` is the same then; pass it on.
- `StepFailed` is raised in the function when a step's retries are used up. Raise `PermanentError` in a step to have none. A step that calls `sys.exit()` has failed too; the process goes on.
- Results must be JSON, at most 256 KiB each. Tuples come back as lists. They can be read by whoever can read the run, and so can the arguments, in short form: no secrets.
- When you change which steps there are, or their order, register the function under a new `version=2` and keep the old one as `version=1` until its runs are done. A mismatch fails the run with a message that names the step.
- An ordinary step that times out goes on in its thread, since Python can't stop it. Async steps are cancelled.

More in the [docs](../../docs/slashdocs/pages/code.html).

## The client

`Client()` reads `CONDUCTOR_URL` and `CONDUCTOR_API_KEY`, or takes `url` and `api_key`. `AsyncClient` has the same methods, to be awaited; `follow` and `follow_logs` go with `async for`.

| | |
|---|---|
| `client.tasks` | `submit` `get` `list` `wait` `logs` `follow_logs` `file` `attempts` `cancel` `requeue` `dead_letter` |
| `client.workflows` | `apply` `list` `get` `get_yaml` |
| `client.runs` | `start` `get` `list` `wait` `follow` `cancel` `history` `fork` `items` `approvals` `approve` `reject` `signal` |
| `client.agent_runs` | `get` |
| `client.schedules` | `create` `put` `list` `get` `delete` `pause` `resume` `trigger` |
| `client.webhooks` | `create` `update` `list` `get` `delete` `pause` `resume` `events` `event` `replay` |
| `client.queues` | `list` `put` `delete` |
| `client` | `stats` `health` `request` |

```python
task = client.tasks.submit("make report", queue="reports", max_retries=5)
task = client.tasks.wait(task.id, timeout=600)
print(task.status, task.outputs)

# Once per order, however often this code runs.
run = client.runs.start("order_pipeline", {"order_id": "A1"}, idempotency_key="order-A1")
run = client.runs.wait(run.id)
print(run.status, run.step("charge_card").outputs)
```

`request` reaches the routes without a method of their own, such as the administrative ones: `client.request("GET", "/v1/workers")`.

**Errors** are exceptions below `ConductorError`. `APIError` is a refusal by the server and has `status_code` and `message`; `NotFoundError` (404) and `ConflictError` (409) are kinds of it. `ConnectionFailedError` means there was no answer. `wait` returns a failed task or run like any other, and raises `WaitTimeoutError` only when the time is up.

**Retries.** When the server is away, the client repeats requests that only read and those that carry an `idempotency_key`, three times by default. It repeats nothing else, because the first attempt may have worked. `created` is False when the key matched something earlier, which can be your own first attempt whose answer got lost.

**Following.** `runs.follow` shows a run as it happens. It yields a `Run` after every change and a `TaskOutput` for each piece of output, a model's answer included as it is written. It ends with the finished `Run`.

```python
for event in client.runs.follow(run.id):
    if isinstance(event, TaskOutput):
        print(event.text, end="", flush=True)
    else:
        run = event
```

When the connection breaks, it connects again and leaves out what you already have. A new connection starts with what running tasks have written so far and what ended in the ten seconds before. What ended earlier than that is missing here; `client.tasks.logs(task_id)` has all of it. Pieces of tasks that run at the same time are mixed, and `event.task_id` tells them apart.

**Looking back.** `runs.history` lists what happened to a run, attempt by attempt, and `runs.get(run_id, at=seq)` shows the run as it was right after one of those entries. `runs.fork` starts a new run from a step of a finished one. The other steps that had completed keep their results:

```python
for entry in client.runs.history(run.id, limit=1000).entries:
    print(entry.seq, entry.at, entry.text)

fixed = client.workflows.apply(wf)
run = client.runs.fork(run.id, "charge_card", version=fixed.version)
```

### Code that nobody has reviewed

`sandbox` runs a program with no network, no secrets, and limits on what it uses. It needs a [worker with Docker](../../docs/slashdocs/pages/task-types.html).

```python
task = client.tasks.submit(sandbox={"code": code_from_a_model, "files": {"data.csv": data}, "timeout": "30s"})
task = client.tasks.wait(task.id)
print(task.status, task.sandbox.exit_code, task.sandbox.stopped)
for f in task.sandbox.files:
    save(f.path, client.tasks.file(task.id, f.path))
```

`stdout`, `stderr` and the names and contents of the files are whatever the program chose. Look at them as you would at an upload from a stranger.

## Workflows that workers run

A `Workflow` written here becomes the same definition as one in YAML. Conductor stores it, and its workers run the steps, not your Python process. The program that started a run may exit; the run goes on.

Each step type has a method: `shell`, `http`, `container`, `sandbox`, `k8s`, `llm`, `agent`, `mcp`, `approval`, `signal`.

```python
from datetime import timedelta
from conductor_client import Workflow, item

wf = Workflow("digest", defaults={"retries": 1, "timeout": "2m"}, budget={"max_tokens": 50_000})
folder = wf.input("folder", required=True)

find = wf.shell("find", './list_files.sh "$INPUT_FOLDER" >> "$CONDUCTOR_OUTPUT"')
summarise = wf.llm("summarise", f"Summarise the file {item}", for_each=find["files"], max_parallel=5)
digest = wf.llm("digest", f"One digest of {folder} from these: {summarise['text']}")
ok = wf.approval("ok", f"Send this?\n{digest['text']}", timeout=timedelta(hours=4))
wf.shell("send", './send.sh "$TEXT"', env={"TEXT": digest["text"]}, after=ok, compensate="./recall.sh")
```

- `wf.input(...)` and `step["output"]` return references, such as `${{ steps.find.outputs.files }}`. They are plain strings and are replaced when the workflow runs.
- A step waits for the steps whose outputs it uses. Name others in `after`.
- Never put a reference into a shell command; the server refuses it. Pass it in `env` and write `"$NAME"`, so a value can't be read as shell code.
- `compensate` is a shell command, or the settings of another type: `{"http": {"method": "DELETE", "url": ...}}`. If it needs the step's own outputs, add it afterwards: `step.compensate(...)`.
- `print(wf.to_json())` shows the definition. JSON is YAML, so `conductorctl workflow apply -f` takes it too.

The server checks the definition when you apply it, and the `APIError` lists everything that is wrong. What the settings mean is described in the [workflow reference](../../docs/slashdocs/pages/workflows.html).

## Scripts that run as a task

When a step runs a Python script, `conductor_client.task` reads its inputs and writes its outputs. The package must be installed where the worker runs the script. The server and an API key are not needed.

```python
from conductor_client import task

charge = payments.charge(
    order=task.input("order_id"),  # always text; JSON for lists and objects
    idempotency_key=task.idempotency_key(),  # the same for every attempt
)
task.output(charge_id=charge.id, amount=charge.amount)
```

A task can run more than once, for example when its worker dies. `task.idempotency_key()` is the task's ID, which stays the same, so the payment provider can tell that it was asked before. `task.attempt()` changes each time and must not be part of such a key.

An output is a single line of text. Values other than strings are written as JSON. Text with line breaks is refused with a `ValueError`; publish `json.dumps(text)` instead. All outputs together may take 64 KB (4 KB for `k8s` tasks).

## Development

```bash
cd sdk/python
uv run ruff check . ../../examples/python
uv run ruff format --check . ../../examples/python
uv run mypy
uv run pytest                                     # with CONDUCTOR_URL set, against that server too
uv run scripts/make_sync.py                       # after changing _async_client.py
```

`_client.py` is made from `_async_client.py`. A test compares the package with `docs/openapi.json`: a route, a field or a setting that is added there must be added here, or be listed as left out with a reason.
