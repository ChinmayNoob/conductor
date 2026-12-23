# ADR 0008: Code that nobody has reviewed

- **Status:** Accepted

## Context

A model that can write a program and see what it does is far more useful than
one that can only talk: it computes instead of guessing, and corrects itself.
But such a program is written by nobody one could ask. It may be wrong, and if
the model has read a stranger's text, it may be the stranger's.

Shell tasks run as the worker's own user, next to other tasks, with the
network. Container tasks are apart, but are made for images that somebody
chose: they have a network, a writable root, and whatever the image's user may
do. The advice to "use containers for code you don't trust" left all of that
to the reader.

So there is a task type whose only purpose is to run a program that is assumed
to be hostile, and a tool for agents that uses it.

## What it protects, and from whom

The attacker is the program. It knows how the sandbox is made and does what it
likes inside. It should not be able to

- read secrets: the worker's environment, its files, the Docker socket, the
  cluster token, the inputs of the run it belongs to;
- reach anything: the internet, the cluster, the host, a cloud's metadata
  address;
- change anything outside, or find something that an earlier program left;
- take more than its share of memory, CPU, processes, disk, output or time;
- outlive its task;
- do harm with what it returns: names of files, links, archives, HTML, control
  characters.

Whoever may *submit* tasks is not the attacker. They choose the image and the
limits, and with an API key can run shell commands anyway.

## Decisions

**1. A container for each program, on the Docker that container tasks use.**
It is created for the program and thrown away. What it has:

| | |
|---|---|
| Network | none: no interface but `lo`, and the host's DNS servers aren't listed |
| Files | the image, read-only. `/work` and `/tmp` in memory, `nosuid,nodev,noexec`, with a limit on size and on files. From outside there are only the three files Docker writes for every container (`/etc/hosts`, `hostname`, `resolv.conf`), read-only |
| User | 65534, all capabilities dropped, `no-new-privileges` |
| System calls | Docker's default seccomp profile |
| Memory | a hard limit, and no swap |
| CPU, processes | a quota; a limit on processes and threads |
| Namespaces | its own for processes, IPC and cgroups; no core dumps, 1024 open files |
| Environment | what the task's `env` says, and the path for outputs. Not the run's inputs |
| Logs | none on the host: the output goes to the worker |

These are not settings. A task can lower or raise the limits, name an image,
and ask for gVisor. It can't ask for a network, a mount or a capability.

**2. All walls or none.** The worker asks Docker what it can do. If seccomp or
the limits on memory, swap, processes or CPU are missing, or if a task wants
gVisor and it isn't installed, the task fails for good and says what is
missing. Images that declare volumes are refused, since a volume is a
directory on the host that can be written to. Nothing falls back to something
weaker.

**3. The container dies with the worker.** Its first process does nothing but
read its input, which the worker holds open. When the worker is killed, the
connection breaks, that process ends, and Docker removes the container with
everything in it. That takes a fraction of a second and needs nobody to notice.
The same process has a time limit, for the case that a connection hangs. The
program itself runs beside it (`docker exec`) as another user, so it can't
signal it. A sweep once a minute removes what a worker created and didn't live
to start.

**4. Files go in and out as streams.** Input files are an archive on the
standard input of a process inside; what the program leaves in `/work` comes
back the same way. The worker reads that archive in memory and never unpacks
it. It keeps plain files with harmless names: relative, without `..`,
backslashes, colons, or characters that can't be seen. Links, pipes and
devices are listed as not kept. There may be 100 files of 2 MB together. The
coordinator checks the names again, since a worker is easier to take over than
a coordinator.

**5. What a program did is the task's result, and isn't tried again.** Exit
status, the reason it was stopped, the output, the limits and the files are
stored in the transaction that ends the task, for the attempt that has it. A
late report of a lost attempt changes nothing. A program that fails would fail
again, so the task fails at once; only trouble with Docker is retried.

**6. `files` is a reference.** A sandbox step's output `files` is its task's
ID, and `files_from` puts those files into another sandbox. The leader loads
them from Postgres when it dispatches, so the next program can run on any
worker. A program that can't have the files it was promised doesn't start.

**7. An agent's workspace is a chain of such references.** `run_code` is a tool
like the others: each call is a durable task. The programs of one turn run one
after the other, and each begins with the files that the last one left. A
program that was stopped may have left half-written files, so the next one
begins with the files from before it, and the model is told so. This survives
the death of the worker, the coordinator or both, because nothing of it is
anywhere but in Postgres. Processes and variables don't last from call to
call. We looked at keeping a container open for the whole run. It would feel
more like a notebook, but would be lost with its worker, and an agent that
silently loses its state is worse than one that never had it.

**8. Code is not a place for expressions.** `${{ }}` among code would put a
value where it is read as code. In `sandbox.code` it is allowed only as the
whole program, which is what a model's answer is. Values go in `env` and
`files`.

**9. Whatever comes back is shown as text.** The dashboard inserts text, not
HTML, and has a policy that forbids inline scripts. It and `conductorctl` show
control characters, invisible ones and those that turn text around as escapes.
Such characters can clear a terminal, but also make code look different from
what it does, just when a person is asked to approve it. Files are always sent
as downloads.

## What it does not protect against

- **A hole in the kernel.** Containers share the host's kernel. A program that
  exploits one gets out, and the worker's host has the Docker socket. seccomp
  and missing capabilities close many of these ways, not all. With `gvisor:
  true`, or `CONDUCTOR_SANDBOX_GVISOR=true` on the worker, the program talks to
  gVisor's kernel instead. Do that, or give these workers machines of their
  own, when strangers can write the code. We have tested that a missing gVisor
  is refused, but not run a program on it.
- **Side channels** between programs on one machine, such as timing and caches.
- **Knowing the host.** `/proc` and `/sys` tell the kernel's version, the
  number of CPUs, the machine's memory, and paths of Docker's storage.
- **Being a nuisance.** A program may use all it is allowed until its time is
  up. What it may cost together is slots × limits; choose them so.
- **What you do with its results.** Files and output are kept as they are. A
  program can write a wrong number, a harmful document or instructions for the
  next model.
- **The image.** The task names it and Docker pulls it, with the network and
  the credentials of the daemon. The program has no influence on that.
- **The worker.** It holds the Docker socket, which is as good as root. Let it
  run nothing else: `CONDUCTOR_WORKER_TASK_TYPES=sandbox`. A shell task on the
  same worker could use the socket.

## How it was tested

`pkg/worker/sandbox_attack_test.go` runs hostile programs against a real
Docker, in containers with limits. On Docker 29.6 with runc 1.3.6 and a 6.18
kernel (WSL2):

| Attack | Outcome |
|---|---|
| Fork bomb, limit 16 | 15 processes, then `EAGAIN`; everything gone after 2.4 s |
| Memory, limit 64 MB | killed after 0.5 s, reason `memory` |
| Endless output | stopped at 256 KB after 0.7 s, reason `output` |
| Endless loop that ignores signals, limit 2 s | killed after 2.0 s, reason `timeout` |
| Filling the disk | `ENOSPC` at the limit, for bytes and for files |
| Internet, metadata address, DNS, the host | nothing reached; only `lo` is there |
| The worker's environment, the socket, other processes | not there |
| Root, mounts, namespaces, raw sockets, modules, `ptrace` | refused; no capabilities, seccomp on |
| Links, pipes, `..`, escape codes in names, 300 files | not kept, and said so |
| 9 GB of holes in 300 sparse files | over after 5.4 s, the worker's memory unmoved |
| Leaving a process that forges the archive of files | the task fails, the worker goes on. This crashed the worker at first |
| Cancelling | the container is gone after 0.14 s |
| Killing the worker | the container is gone after 0.24 s |

The simulation (ADR 0005) runs agents that write programs through its storms,
with a small language in place of Docker, and checks that every program began
with exactly the files it should have. Starting two programs of a turn
together, taking files from a stopped program, or forgetting the workspace
between turns is caught in the first few seeds. Losing the result when a
coordinator dies between two writes was not, in 16 seeds; a test of its own
covers it.

## What it costs

Measured with Docker Desktop on a laptop shared with other work, for a Python
program that does nothing:

| | |
|---|---|
| The program itself, with Python's start | 0.12 s |
| Everything around it: container, files in, files out, removal | 0.9 s |
| The same with two at once on one worker | 1.7 s |
| For comparison, `docker run --rm` with the same image | 0.76 s |
| In Postgres | the code, up to 128 KB of output, and the files |

Nothing is kept warm. A pool of waiting containers would hide most of the 0.9 s,
but each would hold memory, and its limits would have to be chosen before the
task is known.

## Alternatives

- **Firecracker or Kata.** A virtual machine per program is the stronger wall.
  It needs `/dev/kvm`, a kernel and root images to look after, and is
  unavailable on most cloud machines and laptops. gVisor gives a good part of
  it as a runtime that Docker already knows how to use. Kata is a runtime too,
  and could be allowed in the same way.
- **WebAssembly.** A small, clean wall and a start in milliseconds. But Python
  in it is slower and lacks much of what models import, and there is no shell.
- **bubblewrap or nsjail in the worker.** No daemon and no socket, which is
  attractive. It needs user namespaces, which many distributions, Docker and
  Kubernetes turn off, and limits on memory and processes need cgroups that a
  worker in a container can't create.
- **A hosted sandbox.** Conductor needs only Postgres, and code and data would
  leave the house.

## Not done

- **A network with a list of allowed hosts.** It needs a proxy that every
  packet has to go through, name resolution that can't be used to smuggle data
  out, and care with addresses that change after the check. Half of that is a
  hole. Fetch data in an `http` step and pass it in as a file.
- **Kubernetes.** The `k8s` executor has no way to give a pod files or get them
  back, and a NetworkPolicy is only as good as the cluster's network plugin,
  which can't be asked. Until then, a cluster needs a separate machine with
  Docker for these workers.
- **Approval of each `run_code` call.** A person can approve a program that an
  `llm` step wrote, see `examples/workflows/reviewed_code.yaml`.
- **Installing packages.** Build an image that has them, and name it.
- **Binary input files.** Files given in a definition are text. Those that a
  program left may be anything, and are passed on as they are.
