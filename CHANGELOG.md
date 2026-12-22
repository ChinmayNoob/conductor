# Changelog

Notable changes, newest first. Versions follow [Semantic Versioning](https://semver.org); before 1.0, a minor version may break things, and says so here.

## [Unreleased]

The first release will be 0.1.0.

### What it does

- **Tasks:** shell, HTTP, container, Kubernetes pod, language model and MCP tool tasks, with retries, back-off, timeouts, priorities, labels, delays, idempotency keys and a dead-letter queue.
- **Workflows:** versioned YAML DAGs whose completed steps are undone when a later one fails, with approvals, signals and data passed between steps. A step can run once per item of a list (`for_each`).
- **Agents:** a model calling tools in a loop, every call its own durable task, so a crash repeats no finished call. Their tools are commands or come from MCP servers. Token and cost budgets.
- **AI tools:** an MCP server at `/mcp`: Claude, Cursor and others start and follow workflows, and people approve from there.
- **Webhooks:** signed events from GitHub, Stripe and Standard Webhooks senders start workflows, once per event, also when no coordinator is up as they arrive.
- **Scheduling:** cron schedules with time zones and misfire policies; queues with concurrency, rate and token limits.
- **High availability:** standby coordinators take over within seconds; an old leader's late writes are fenced off.
- **Live view:** the dashboard, `conductorctl workflow watch` and any HTTP client follow a run as it happens: each change of its steps, their output, and a model's answer word by word.
- **Time travel:** every change of a run is recorded in the transaction that makes it. The dashboard, `conductorctl workflow history`, the API, the SDKs and MCP show a run as it was at any moment.
- **Forks:** a finished run goes on as a new one from a step you choose, with another version of the definition or other inputs if you like. Work that still stands isn't repeated, and a fork never undoes what the original run did.
- **Operations:** a web dashboard, Prometheus metrics, OpenTelemetry traces (model calls and agents follow the GenAI conventions), an optional assistant that explains failures.
- **Kubernetes:** a Helm chart, autoscaling on queue depth, and an operator for GitOps.
- **Interfaces:** an HTTP API described in OpenAPI, clients for Go and Python, and `conductorctl`.
- **Python:** `sdk/python` has a synchronous and an asynchronous client that follows runs live, a builder that writes workflow definitions in Python, and a helper for scripts that run as tasks. Not on PyPI yet.
- **Simulation tests:** `test/sim` runs whole clusters in virtual time through storms decided by a seed, so any failure can be repeated exactly.
- **Retention:** `CONDUCTOR_RETENTION` deletes finished tasks and runs after a while. It is off by default.

### Upgrading from a build of `master`

- Migration 0019 adds the history. It is short, but creating its triggers waits for writes to tasks and runs to finish, and blocks new ones meanwhile. Runs that are going on get a history from then on; those that had finished have none.
- The history takes space, about 1.3 KB for each task of a run, and goes with its run when `CONDUCTOR_RETENTION` deletes it.

### Known limits

- Tasks run at least once: a worker that dies in the middle of a task makes it run again.
- Shell tasks run as the worker's own user; use container or Kubernetes tasks for code you don't trust.
