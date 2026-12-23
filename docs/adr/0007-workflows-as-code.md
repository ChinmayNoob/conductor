# ADR 0007: Workflows as code

- **Status:** Accepted

## Context

A YAML graph has to be known before the run starts. "Pack each parcel, and if
the third one fails ask someone, unless it is a small order" is three lines in
a programming language and a contortion in a graph. People who meet such a
case write a script instead, and lose what a workflow gives them: a script
that dies at line 30 starts again at line 1.

So a workflow can be an ordinary Python function. It runs in a process of the
people who wrote it, with their libraries. What it does goes through a context
object, and Conductor keeps a **journal** of that: one entry per step, with
its result. When the process dies, the function is called again, from the
start, in whatever process is there. Each step that is in the journal returns
its recorded result at once instead of being done, so the function gets to
where it was with the same values in its variables, and goes on.

This is how Temporal, Restate and DBOS work too. What had to be decided is how
it fits an engine that has runs, tasks, waits, history and forks already.

## Decisions

**1. The journal is the run's list of steps.** A run of code is a row in
`workflows`, and its journal is its rows in `workflow_steps`, with a kind, the
call as text, a hash of the arguments and a result. So the history, the live
view, the dashboard, retention, quotas, approvals, signals and cancellation
work as they are, because they read those tables. What differs is only who
adds the steps: the reconciler from a graph, or a function as it goes.
`code_runs` holds what no other run has: which turn it is at, and what it
waits for.

**2. A process gets a run for a turn, and a turn is a task.** A turn lasts
from the moment a process takes the run until the function has returned or
must wait. It is a task of type `code`, so claiming, fencing by epoch and
attempt, slots, priorities and recovery of lost tasks are the engine's. A
turn is never retried: a lost one stays `FAILED`, and the reconciler starts
the next. That keeps one rule simple: *a journal is written by exactly one
claim of one turn*.

**3. Steps are not tasks.** That was the first idea, and agents work that way.
But a task needs the leader to dispatch it, a queue, and a worker that has the
code; a function call that takes 2 ms would wait for all three. A step is a
call in the process that has the turn, and costs two short statements: one
before, one after. The one before is needed to show what is going on, to count
attempts, and to know after a crash that a call *may* have happened. The API
server executes both itself; they don't need the leader, so a failover isn't
noticed by a function that is busy with its steps. When real isolation is
wanted, `ctx.task(...)` does run a task on a worker.

**4. Every write names its claim.** A process sends the turn's ID and its
`lease`, which is the attempt. The write is one statement that first finds the
turn's row with that attempt, still running, and locks it; taking the turn
away changes that row, so one waits for the other. A process that was frozen
for a minute, declared dead and replaced gets `409` for whatever it still
sends, stops the function and drops the turn. Every write can be repeated: a
second "started" or "completed" with the same content changes nothing, so an
answer that gets lost is asked for again.

**5. Processes ask for work.** Conductor's workers are dialled by the leader
(ADR 0001). A process with somebody's code may be a laptop behind a NAT with
nothing but an API key, so here it is a long poll over HTTP: one request says
"I'm alive, I have these functions, I hold these turns, I have room", and
waits up to 20 seconds for a turn. That is heartbeat and claim in one. A
process that is killed closes that connection, which is noticed within about
three seconds; one that freezes or loses its network is found by missed
heartbeats after 30.

**6. Waiting ends the turn.** A function that sleeps, or waits for a person, a
signal or a task, leaves: the SDK raises an exception that isn't an
`Exception`, so an ordinary `except Exception` in the function doesn't catch
it, and gives the turn back with the numbers of the steps it waits for. No
process, thread, slot or connection is kept, for three seconds or three
months. When the wait is over the reconciler starts a turn, and the function
is replayed. That is also done for retries that are more than ten seconds
away. The price is a replay per wait, which is cheap (see below).

**7. A changed function is noticed, and fails the run.** When the function
asks for step *n*, the journal's step *n* must have the same kind, name and
hash of arguments. If not, or if the function returns while the journal has
more, the run fails with both calls in the message:

    the code no longer matches what this run has done: step 2 is now
    weigh("A"), but the run did pack("A") there. ...

Nothing is undone then: the function that knows how is not the one that did
the work. A run that failed this way can be forked from the step, with code
that fits.

**8. Versions are numbers that people give.** A workflow has a version in the
code. A run keeps the one it began with, and only processes that serve this
version get its turns. To change a function under way: give the new one a new
number and keep the old one in the program until its runs are done. A run
whose version nobody serves waits, and says so everywhere. We considered a
hash of the source, but it changes with a comment and doesn't when a helper
does; and Temporal's `patched()` branches, which can be built from an `if` on
the run's data anyway. An old program that starts after a new one can't take
the workflow back: the server refuses a lower version as the latest.

**9. `undo` belongs to a step, and is found by replay.** `ctx.run(reserve,
undo=put_back)`: if the function raises, or the run is cancelled, the run
becomes `COMPENSATING`, and a turn replays the function up to where it was to
learn the undo functions and their arguments, then calls them in reverse
order, each noted in the journal. So undoing survives crashes like everything
else. An undo function therefore can't be a closure over something that
isn't replayed. If the replay no longer reaches a step that has one, that step
is marked `COMPENSATION_FAILED` rather than forgotten. Python's `except` and
`finally` work for what a function wants to handle itself.

**10. A cancelled run stops between steps.** The next write of its process
hears it. A step's function that is running is not interrupted, since Python
can't stop a thread; its result is recorded, so that it can be undone.

**11. A crash is not an error of the function.** A lost turn is followed by
another after one second, then two, four, up to a minute. A run whose turns
are lost ten times in a row *without one step getting done* is given up:
that is a function that kills its process, and it would take down each
process in turn. Steps count their own failures, separately from how often
they were started. A step may be marked `at_most_once`: if it is found
started and not finished, it fails instead of being called again.

**12. Forks copy the journal.** A fork from step *n* takes over the steps
before it, with their results, as far as their work still stands: from the
first one that was undone or never finished, everything is done anew, since
what came later was built on it. It may use the same or a newer version of the
code; if that doesn't fit the copied steps, decision 7 applies. As for other
runs, a fork never undoes what it took over.

**13. Whoever has a namespace's key may serve its workflows.** A key can
already define workflows and run commands in its namespace, so serving is no
new power, and it sees no other namespace: a turn of another one is as good as
non-existent (`409`). But a process of the app is given the *input* and all
results of the runs it serves, and could serve an app it isn't meant to. If
that matters, give it a namespace of its own.

**14. Limits have clear errors.** A result is at most 256 KiB of JSON, a run
has at most 10,000 steps and the SDK stops at 16 MiB of results, since every
replay reads all of them. A step's arguments are shown shortened next to its
name; the results are kept in Postgres and are shown to who can read the run.
Don't return secrets from steps.

## What a crash does

| The process dies … | What happens |
|---|---|
| before the step is noted | The next process does the step. Nothing had happened |
| after it is noted, in the middle of the call | The step is called again, as attempt 2. The same as with any task: at least once. `current_step().idempotency_key` is the same both times |
| after the call, before its result is recorded | The same: nobody can know that it had finished |
| after the result is recorded, before the answer arrives | The step is not called again; the next process gets the result |
| between two steps | The function is replayed and goes on |
| while it hands back the turn to wait | Either it counted, and the run waits; or the next process replays, gets to the same wait and hands it back |
| while the run waits | Nobody notices: no process has it |
| after the function returned, before that is recorded | The next process replays the function, which returns the same |
| while undoing | The next process goes on undoing, with the step it was at |

A leader that dies costs new turns a second or so. Steps go on meanwhile, and
the next leader takes over the turns that processes say they hold.

## What it costs

Measured on a laptop shared with other work, everything in Linux containers
beside each other, Postgres with `fsync=off`. The steps do nothing.

| | |
|---|---|
| A step, one after the other | 6 to 8 ms: two requests of about 2.3 ms in the API, the rest is the client |
| A run without steps, from start to end | 55 ms |
| Replaying 100 recorded steps | 3 ms |
| Replaying 1,000 recorded steps | 120 ms |
| 16 runs at once, in 1, 2 and 4 processes | 255, 379 and 547 steps/s |
| In Postgres | 0.4 KB for a step with a small result, and 0.2 KB for each of its history entries (two, if all goes well) |

One Python process is at its limit with some 250 steps a second, using a whole
core for JSON and HTTP; more processes do more. With `fsync=on` nothing was
measured: each step waits for two commits, so add twice what a commit takes on
your disk.

## Alternatives

- **Steps as tasks**, see 3.
- **A library that writes to Postgres itself**, as DBOS does. It has fewer
  parts and is faster. But every program would need credentials for the
  database and network access to it, and could write to all namespaces.
- **A WebSocket or gRPC stream** instead of polling. The SDK depends on
  `httpx` only, every proxy lets a POST through, and waiting costs one
  request in ten seconds.
- **Freezing the function instead of replaying it** (pickled generators,
  CRIU). It would make the rules about determinism unnecessary, but not work
  with most real objects, nor across versions of Python or of the code.

## Consequences

- The function must do the same again when it is called again. The clock,
  random numbers and everything outside belong in steps; `ctx.now()`,
  `ctx.uuid()` and `ctx.random` are there for the usual cases. What escapes is
  noticed only if it changes a step.
- The simulation (ADR 0005) has processes with code among its machines. Their
  functions are made from the seed, and at the end each is run over the
  journal of its runs once more and must return the same.
- `ctx.run` in a tight loop is the wrong tool for millions of small things.
  Put the loop into one step, or start a run per batch.
- **Not done:** starting another workflow as a step; `async def` as the
  workflow function (steps may be async); waiting for whichever of several
  things comes first, or sleeping and waiting side by side; runs without an
  end, which would need to begin a fresh journal; a way to test a workflow
  without a server; SDKs for other languages, though the protocol is four
  routes in the OpenAPI document. The live view reads all steps of a run at
  each change, which is noticeable beyond a few thousand.
