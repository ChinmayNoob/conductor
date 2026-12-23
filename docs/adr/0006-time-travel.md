# ADR 0006: Time travel: a run's history, and forks

- **Status:** Accepted

## Context

Postgres holds what a run is like now. When one fails at night, the
questions in the morning are about before: what ran when the card was
charged, how often was it tried, what was undone first? Attempts, logs and
traces each have a part of the answer. And once the cause is fixed, the only
way on is a new run from the start, which does again what had worked.

So every run keeps its history, any moment of it can be looked at, and a new
run can branch off from an old one at a step. Conductor's workflows are data
and not code: nothing is executed again to find out what happened, as engines
that replay code have to do.

## Decisions: history

**1. Triggers write it, in the transaction of the change.** The leader, the
API and the retention job write to these tables from some thirty places, and
each would have to remember. A trigger can't forget, and the history can't
disagree with the tables, since both are committed or neither is. The price
is logic in PL/pgSQL. It stays small, because an entry only says what the
changed thing is like now; making sense of that is Go's part.

**2. An entry is a state, not a difference.** The last entry about a step
or a task is its state, so the fold is "the last one wins" and has no order
of cases to get wrong. Entries are small: outputs aren't copied, as a step
that has completed keeps its outputs in its own row, and errors are cut to
500 characters, with the whole in the task. `history.Replay` is that fold: one
pure function in Go, used by the API. The dashboard, the command line and the
SDKs ask the API for a moment and don't fold anything themselves. After every
coordinator test, the fold of each run's whole history is compared with its
tables.

**3. Plain tasks don't pay.** Most tasks belong to no run. The triggers on
`tasks` are per row with a `WHEN (workflow_id IS NOT NULL …)`, so a plain task
costs the evaluation of a condition. Triggers per statement would mean fewer
calls for the leader's batches, but they collect the rows of every task the
statement touched, plain ones too.

**4. No foreign key to the run.** Checking it takes a lock on the run's row
for every task that starts or ends, and the leader holds that row while it
advances the run. A trigger on `workflows` deletes the history with its run,
so retention needs no change. Another makes entries impossible to change.

**5. Entries are numbered by one sequence, so a run's numbers have gaps.**
A counter per run would need a lock on the run for every change of a task.
The consequence is that two changes made at the same moment may be committed
in the other order: #41 can appear just after #42 was read. The API returns
the `total` with every page, so a reader who follows a live run sees that one
is missing and reads again; the clients do. Times are those of the
transactions' start, and may be off by milliseconds against the order. The
order is what counts, and the fold never lets time run backwards.

**6. Not everything is an entry.** A step that waits for others has none,
nor does the output a running task writes, token counts, or the messages of an
agent (its turns and phases are there). The past therefore shows an agent at
its third turn, but its conversation only as it is now.

**7. Old runs say what they don't have.** Runs that had finished before the
migration have no history: `recording` is `none`, and that isn't an error. For
one that was going on, the migration writes down the state it was in, and the
rest follows: `partial`.

## Decisions: forks

**8. What the chosen step doesn't need to redo is kept.** The step and
everything after it run anew. Every other step that had completed keeps its
result, whether it came before the chosen step or lay on another branch. The
rest runs as in any run. Outputs are copied and nothing refers to the
original's rows, so retention may delete the original while the fork is still
going; the fork then says that its origin is gone.

**9. A result is kept only if the work behind it stands.** A failed run has
undone what it could. A step that was compensated, or whose compensation
failed, runs again in the fork, and so does everything that depends on it,
because its results came from work that is gone. A step without a compensation
ends as `COMPENSATED` too, but nothing was done to it, so it is kept.

**10. A fork never undoes what it inherited.** That work belongs to the
original run. If the fork fails, it compensates what it ran itself, and the
inherited steps stay `COMPLETED`. The other choice would refund a payment that
the original, completed run still counts on.

**11. Only finished runs can be forked.** One that is going on may yet fail
and undo the very work the fork builds on. Cancel it, or wait.

**12. Kept results have to be right for the new run.** A fork may use
another version of the definition, or change inputs. If a kept step does
something else in that version, or used an input that has changed, the fork is
refused, with the step's name: start there, or before. The alternative, to run
those steps quietly again, could charge a card twice for a changed comment
field. New retries, timeouts, compensations or dependencies don't count as
other work. A script that reads `$INPUT_X` without the step mentioning it
can't be seen, and the docs say so.

**13. The other kinds of steps follow from these.**

| | In a fork |
|---|---|
| `for_each` | Kept or run as a whole. A list of which some items failed starts over |
| Approvals | A kept one keeps its decision and who made it. One that runs anew asks again |
| Signals | A kept step keeps the data it got. One that waits anew needs a new signal; those the original got and never used stay there |
| Agents | A kept one keeps its answer. One that runs anew begins a new conversation |

Since an approval can be kept, forking is something people do: the MCP server
lets a model read a run's history but has no tool to fork.

**14. Otherwise a fork is a run.** It counts against the namespace's quotas
like any start, only its own model calls count against budgets, and its
idempotency key is one of the same kind as a start's. It never takes over the
original's key. Original and forks name each other in the API and link to each
other in the dashboard. A step kept through several forks names the run that
really did the work.

## What it costs

`BenchmarkDrain` lets the leader work through a backlog with workers that
finish at once, so nothing but the leader and Postgres is measured. Before and
after alternated on a laptop shared with other work, with `fsync=off`:

| | Before | After | |
|---|---|---|---|
| Tasks of runs, the four rounds while the machine was quiet | 274/s | 248/s | −9 % (−6 to −11) |
| Tasks of runs, all 14 pairs | | | median −5 %, single pairs −42 to +73 % |
| WAL for each task of a run | 4.2 KB | 5.4 KB | +28 % |
| Plain tasks, WAL | 1.76 KB | 1.74 KB | none measurable |

The throughput is the weak number: under load the machine's noise is larger
than the difference, and the quiet rounds were picked afterwards. The WAL is
the same in every round. For plain tasks, 30 batches of 3,000 with the
triggers on and 30 with them off took the same time too (412 and 422 ms for
two updates, 635 and 644 ms for the insert). With `fsync=on` nothing was
measured; the history adds no commits, only bytes to them.

A task of a run has five to six entries of about 220 bytes each, index
included, and an entry takes Postgres somewhat under 0.1 ms. If that ever
matters, the first to go is `task.picked`, which nearly always comes a few
milliseconds before `task.started`.

## Consequences

- A step's items are now written before the step they belong to. Both happen
  in one transaction, so nobody could see the difference, but the history has
  the moment in between.
- New columns that matter to a run's state need a line in the triggers and in
  the fold. The comparison after every coordinator test fails without it.
- The simulation (ADR 0005) forks runs in the middle of its storms. At the end
  it checks what each fork kept and did again, and that every history ends
  where the tables are.
- History grows with its runs: about 1.3 KB for each task of a run. Set
  `CONDUCTOR_RETENTION` on busy clusters.
- Not done: forking from the middle of a list or of an agent's conversation,
  comparing two runs side by side, and a history for plain tasks, whose
  attempts are kept already.
