# ADR 0005: Deterministic simulation testing

- **Status:** Accepted

## Context

What Conductor promises is about bad luck: a leader that dies between two
writes, a report that arrives after its task was retried, a connection that
drops while a commit is under way. The end-to-end and chaos suites run real
containers through some of that, but they are slow, they try the few moments
someone thought of, and when they fail once in fifty runs there is nothing to
run again.

Simulation testing turns this around. The system runs in one process where
the clock, the network and every accident come from a seed. A minute passes
in about a second, each seed is another story, and a story that ends badly
can be told again exactly as it was.

## Decisions

**1. The engine runs as it is.** The simulation starts the real coordinators,
workers and API server, not models of them. They get their surroundings
through a few seams that production uses too: a database connector, a
listener for notifications, a dialer for gRPC, and a worker's executor. There
is no clock to inject: Go's `testing/synctest` gives everything inside it a
virtual clock that moves only when every goroutine waits, so `time.Now`,
timers and context deadlines work unchanged.

**2. SQL runs on a real Postgres.** Most of what keeps tasks safe is in the
queries: `SKIP LOCKED`, the fences, the constraints. A model of Postgres
would have tested the model. A query takes real time, but the virtual clock
stands still meanwhile, because a goroutine that waits for a socket doesn't
count as waiting. What Postgres would do by its own clock or chance is
replaced by functions of the same names in a schema that comes first in the
search path: `now()`, `gen_random_uuid()` and `pg_notify()`. A statement that
waits for another session's lock is noticed (`pg_blocking_pids`) and becomes
virtual waiting.

**3. Same seed, same run.** Every message's delay is computed from the seed
and the message, not drawn from a shared source, so it doesn't matter which
goroutine asks first; and no two things happen at the same moment, so there
are no ties to break. Each world has a process of its own with one thread,
which leaves the Go scheduler nothing to decide. A test runs seeds twice and
compares everything that happened. (Not under the race detector: it shuffles
goroutines on purpose.) The engine had to give up a few habits
for this, such as going through a map in whatever order it comes.

**4. Storms are planned, then shrunk.** A seed first decides the cluster, the
users' work and a list of faults: crashes, lost power, freezes, slow
machines, cuts in one or both directions, restarts of Postgres, a leader that
loses only the connection holding its lock, and a Postgres whose clock is
wrong. Each seed leaves out some kinds, since one kind of trouble hides
another. When a seed fails, faults are taken away as long as it keeps
failing, and what remains is reported with the command that repeats it.

**5. Promises are checked, not guessed at.** Triggers in the database check
every change of a task as it happens. At the end, what users were told is
compared with the database, and the database with what the workers really did:
nothing lost or stuck, a result comes from the attempt it names, compensation
in reverse order and only where it is due, every minute of a schedule exactly
once, one run per webhook event, limits kept. Then a probe checks that the
cluster is as good as new: every slot is used again, at once.

**6. The simulation itself is tested by sabotage.** Passing means nothing if
it can't fail. So bugs were put into the engine on purpose, one at a time:
fencing removed, reports of old attempts accepted, a slot not given back,
steps undone in the wrong order. Most are caught within the first 24 seeds.
The ones that weren't at first showed what the simulation lacked: storms had
to outlast the time after which a silent worker counts as dead, dead workers
had to be replaced by new ones instead of coming back, and nothing checked
for tasks that nobody asked for. Two are never caught, and shouldn't be: a
slot that isn't given back when a worker refuses a task, and a new leader
that starts without reading what is running. Heartbeats repair both.

Workflows as code (ADR 0007) got the same treatment. A fork that takes over
work that was undone and a wait that never ends were caught at once. But with
the fence around the journal taken out, forty seeds passed. The storms never
froze a process just while it did a step, and for so long that another one was
given the run. Not one late write had been sent. A fault that does exactly
this is now part of every other storm, and the missing fence is caught in one
seed of six. The report counts the late writes that were refused, so that it
shows if that ever goes back to none.

## What it found

- The dispatcher worked out how long to sleep from its own clock, while
  Postgres decides what is due. With Postgres' clock two seconds behind, a
  new task waited two seconds, and the leader asked for it a hundred times a
  second meanwhile. Durations now come from Postgres.
- A task that came due between two queries of the dispatcher was seen by
  neither, and waited up to five seconds for the next round. No clock has to
  be wrong for that, though it took a wrong one to notice: the moment is a few
  milliseconds wide.
- A leader stepping down could wait far beyond its time limit for a ping that
  hung, and release its lock late.
- A ping that started just as its leader stepped down waited forever, and
  leaked its goroutine. One world in 300 met that moment.
- A process with a workflow as code froze, and the leader changed before the
  30 seconds were over after which it counts as dead. The new leader didn't
  know the process, so it never missed it, and the run hung. This was found
  while workflows as code were written, by the first storm that froze a
  process on purpose.

## Consequences

- `go test ./test/sim` runs a dozen seeds with the other tests; a nightly job
  runs hundreds.
- It doesn't replace the chaos and end-to-end suites. gRPC's own transport,
  the drivers' sockets, containers, pods and real processes are not in it, and
  neither is retention, for now. Of agents, those that write programs are
  (ADR 0008), with a model and programs that are made up. Nor is a
  used-up connection pool: `database/sql` gives the next free connection to a
  waiter picked at random, so the pools have no limit here.
- A change that makes a run depend on chance (map order, a random number that
  isn't from `crypto/rand` or `uuid`) shows up as a failure of the test that
  compares runs.
