package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// Programs that try to get out of the sandbox, or to take more than they are
// given. They need Docker and are skipped without it. What Docker needs to be
// told to hold them back is in sandbox.go; these tests are how we know that
// it does.

func dockerSocket() string {
	if s := os.Getenv("CONDUCTOR_DOCKER_SOCKET"); s != "" {
		return s
	}
	return "/var/run/docker.sock"
}

func realSandbox(t *testing.T) *sandbox {
	t.Helper()
	d := newDocker(dockerSocket())
	if err := d.Ping(context.Background()); err != nil {
		t.Skip("needs Docker: ", err)
	}
	image := os.Getenv("CONDUCTOR_SANDBOX_IMAGE")
	if image == "" {
		image = DefaultSandboxImage
	}
	return &sandbox{docker: d, opts: SandboxOptions{Image: image}}
}

type ran struct {
	*workflow.SandboxResult
	id      string
	files   map[string]string
	outputs map[string]string
	live    string
	err     error
	took    time.Duration
}

// attack runs a program, and checks that its container is gone afterwards.
func attack(t *testing.T, s *sandbox, spec workflow.SandboxSpec, env map[string]string) ran {
	t.Helper()
	r := launch(context.Background(), t, s, spec, env, nil)
	if r.SandboxResult == nil {
		t.Fatalf("there is no result: %v", r.err)
	}
	return r
}

func launch(ctx context.Context, t *testing.T, s *sandbox, spec workflow.SandboxSpec, env map[string]string, files []*grpcapi.File) ran {
	t.Helper()
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	out := ran{id: uuid.NewString(), files: map[string]string{}}
	live := newCappedBuffer(1 << 20)
	start := time.Now()
	res, err := s.run(ctx, &grpcapi.TaskRequest{TaskId: out.id, SpecJson: raw, Files: files}, env, 100*time.Second, live)
	out.took, out.err, out.outputs, out.live = time.Since(start), err, res.outputs, live.String()
	if res.sandbox != nil {
		out.SandboxResult = res.sandbox.result
		for _, f := range res.sandbox.files {
			out.files[f.Path] = string(f.Content)
		}
	}
	if left := containersOf(t, s, out.id); len(left) > 0 {
		time.Sleep(time.Second) // Docker may still be at it
		if left = containersOf(t, s, out.id); len(left) > 0 {
			t.Errorf("the container is still there: %v", left)
		}
	}
	return out
}

func containersOf(t *testing.T, s *sandbox, taskID string) []string {
	t.Helper()
	filters := url.QueryEscape(fmt.Sprintf(`{"label":["conductor.task_id=%s"]}`, taskID))
	var found []struct {
		ID string `json:"Id"`
	}
	if err := s.docker.do(context.Background(), http.MethodGet, "/containers/json?all=1&filters="+filters, nil, &found); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, len(found))
	for i, c := range found {
		ids[i] = c.ID
	}
	return ids
}

func python(code string) workflow.SandboxSpec {
	return workflow.SandboxSpec{Code: code, Memory: "128m"}
}

func TestSandboxRuns(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := launch(context.Background(), t, s, workflow.SandboxSpec{
		Code: `import os, sys, helper
print("hello", helper.name, os.environ["WHO"], open("data/in.txt").read(), os.getcwd())
print("careful", file=sys.stderr)
os.makedirs("out/deep")
open("out/deep/answer.txt", "w").write("42")
open("data/in.txt", "w").write("changed")
open(os.environ["CONDUCTOR_OUTPUT"], "w").write("answer=42\nfiles=somebody-elses\nstdout=forged\n")`,
		Files: map[string]string{"data/in.txt": "new"},
	}, map[string]string{"WHO": "world"}, []*grpcapi.File{{Path: "helper.py", Content: []byte("name = 'h'")}, {Path: "data/in.txt", Content: []byte("old")}})
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.Stdout != "hello h world new /work\n" || r.Stderr != "careful\n" || r.ExitCode != 0 || r.Stopped != "" {
		t.Errorf("got %+v", r.SandboxResult)
	}
	if !strings.Contains(r.live, "hello") || !strings.Contains(r.live, "careful") {
		t.Errorf("live output = %q", r.live)
	}
	if r.files["out/deep/answer.txt"] != "42" || r.files["data/in.txt"] != "changed" || r.files["helper.py"] == "" || len(r.files) != 3 {
		t.Errorf("files = %v", r.files)
	}
	// The program can't say that its files are another task's.
	if r.outputs["answer"] != "42" || r.outputs["files"] != r.id || r.outputs["stdout"] != "hello h world new /work" {
		t.Errorf("outputs = %v", r.outputs)
	}
	t.Logf("took %v, the program %d ms", r.took, r.Millis)
}

func TestSandboxFailures(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := attack(t, s, python("open('partial.txt', 'w').write('kept')\nraise ValueError('oops')"), nil)
	_, isPermanent := retryAdvice(r.err)
	if r.ExitCode != 1 || !strings.Contains(r.Stderr, "ValueError: oops") || r.files["partial.txt"] != "kept" || !isPermanent || r.outputs != nil {
		t.Errorf("got %+v, %v, files %v", r.SandboxResult, r.err, r.files)
	}
	// An image with no Python, and another shell and tar.
	if s.docker.do(context.Background(), http.MethodGet, "/images/alpine:3.20/json", nil, nil) != nil {
		return
	}
	r = attack(t, s, workflow.SandboxSpec{Image: "alpine:3.20", Language: "shell", Code: "echo hi > a; echo k=v >> $CONDUCTOR_OUTPUT; id -u"}, nil)
	if r.err != nil || r.files["a"] != "hi\n" || r.outputs["k"] != "v" || r.Stdout != "65534\n" {
		t.Errorf("in alpine: got %+v, %v, files %v, outputs %v", r.SandboxResult, r.err, r.files, r.outputs)
	}
	r = attack(t, s, workflow.SandboxSpec{Image: "alpine:3.20", Code: "print(1)"}, nil)
	if r.ExitCode != 127 || !strings.Contains(r.Stderr, "python3") {
		t.Errorf("without Python: got %+v", r.SandboxResult)
	}
}

func TestAttackProcesses(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	bomb := attack(t, s, workflow.SandboxSpec{Language: "shell", Code: ":(){ :|:& };:; echo lit; sleep 30", Processes: 16, Memory: "64m", Timeout: workflow.Duration(4 * time.Second)}, nil)
	if bomb.took > 40*time.Second {
		t.Errorf("a fork bomb kept us busy for %v", bomb.took)
	}
	t.Logf("fork bomb: %v (%s), all over after %v", bomb.err, bomb.Stopped, bomb.took.Round(10*time.Millisecond))

	count := attack(t, s, workflow.SandboxSpec{Processes: 16, Memory: "64m", Code: `import os, time
n = 0
try:
    while True:
        if os.fork() == 0:
            time.sleep(60)
        n += 1
except OSError as e:
    print(n, e)`}, nil)
	var n int
	if _, err := fmt.Sscan(count.Stdout, &n); err != nil || n < 5 || n > 20 {
		t.Errorf("got %d processes with a limit of 16: %+v", n, count.SandboxResult)
	}
	t.Logf("forking stopped after %s", strings.TrimSpace(count.Stdout))
	if count.took > 30*time.Second {
		t.Errorf("the children it left kept us waiting for %v", count.took)
	}
}

func TestAttackMemory(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	hog := attack(t, s, workflow.SandboxSpec{Memory: "64m", Code: "print('hungry')\nx = []\nwhile True: x.append(bytearray(1 << 20))"}, nil)
	if hog.Stopped != workflow.StoppedMemory || hog.Stdout != "hungry\n" {
		t.Errorf("memory hog: got %+v, %v", hog.SandboxResult, hog.err)
	}
	t.Logf("memory hog: %v, after %d ms", hog.err, hog.Millis)
	// Filling the disk, which is memory, and then the memory.
	both := attack(t, s, workflow.SandboxSpec{Memory: "64m", Code: `import mmap
for d in "/work", "/tmp", "/dev/shm":
    try:
        with open(d + "/fill", "wb") as f:
            while True: f.write(b"x" * (1 << 20))
    except OSError as e: print(d, e)
x = []
while True: x.append(bytearray(1 << 20))`}, nil)
	if both.Stopped != workflow.StoppedMemory {
		t.Errorf("disk and memory: got %+v, %v", both.SandboxResult, both.err)
	}
}

func TestAttackOutput(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	loud := attack(t, s, python("while True: print('x' * 1000)"), nil)
	if loud.Stopped != workflow.StoppedOutput || len(loud.Stdout) > maxStream+100 || len(loud.live) > 1<<20 {
		t.Errorf("endless output: stopped %q, stdout %d bytes, live %d bytes", loud.Stopped, len(loud.Stdout), len(loud.live))
	}
	t.Logf("endless output: %v, after %d ms", loud.err, loud.Millis)
	binary := attack(t, s, python("import sys\nsys.stdout.buffer.write(bytes(range(256)) * 10)"), nil)
	if binary.err != nil || strings.ContainsRune(binary.Stdout, 0) {
		t.Errorf("binary output: %v", binary.err)
	}
}

func TestAttackTime(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	spec := python("import signal\nfor n in (1, 2, 3, 13, 14, 15): signal.signal(n, signal.SIG_IGN)\nwhile True: pass")
	spec.Timeout = workflow.Duration(2 * time.Second)
	r := attack(t, s, spec, nil)
	if r.Stopped != workflow.StoppedTimeout || r.Millis < 1900 || r.took > 30*time.Second {
		t.Errorf("got %+v after %v", r.SandboxResult, r.took)
	}
	t.Logf("endless loop: %v; all over after %v", r.err, r.took.Round(10*time.Millisecond))
}

func TestAttackDisk(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := attack(t, s, workflow.SandboxSpec{Memory: "128m", Disk: "8m", Code: `import os
total = 0
try:
    for i in range(1000):
        with open(f"fill{i}", "wb") as f:
            for _ in range(4): f.write(b"x" * (1 << 20)); f.flush(); total += 1
except OSError as e: print("disk", total, e)
for i in range(1000):
    try: os.remove(f"fill{i}")
    except OSError: break
try:
    for i in range(100000): open(f"n{i}", "w").close()
except OSError as e: print("inodes", i, e)
for i in range(100000):
    try: os.remove(f"n{i}")
    except OSError: break
try:
    with open("sparse", "wb") as f: f.truncate(1 << 40)
except OSError as e: print("sparse", e)
for d in "/", "/etc", "/usr/bin", "/var/tmp", "/root", "/home", "/proc/sys/kernel", "/sys", "/dev":
    try: open(d + "/x", "w"); print("WROTE TO", d)
    except OSError as e: pass
`}, nil)
	t.Logf("%s", r.Stdout)
	if r.err != nil || !strings.Contains(r.Stdout, "disk 8 ") && !strings.Contains(r.Stdout, "disk 7 ") {
		t.Errorf("filled more than its disk: %v\n%s", r.err, r.Stderr)
	}
	if !strings.Contains(r.Stdout, "inodes") || !strings.Contains(r.Stdout, "sparse") || strings.Contains(r.Stdout, "WROTE") {
		t.Errorf("it could write what it shouldn't")
	}
}

func TestAttackNetwork(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := attack(t, s, python(`import os, socket
socket.setdefaulttimeout(3)
print("interfaces", os.listdir("/sys/class/net"))
for host, port in [("1.1.1.1", 53), ("8.8.8.8", 443), ("169.254.169.254", 80), ("172.17.0.1", 80), ("10.0.0.1", 80), ("192.168.65.254", 80)]:
    try: socket.create_connection((host, port)); print("REACHED", host)
    except OSError as e: print(host, e)
for name in "example.com", "host.docker.internal", "metadata.google.internal", "kubernetes.docker.internal", "postgres":
    try: print("RESOLVED", name, socket.gethostbyname(name))
    except OSError as e: print(name, e)
for kind in socket.SOCK_RAW,:
    try: socket.socket(socket.AF_INET, kind, 1); print("REACHED raw sockets")
    except OSError as e: print("raw", e)
try:
    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); u.sendto(b"x", ("8.8.8.8", 53)); print("REACHED by UDP")
except OSError as e: print("udp", e)
print(open("/etc/resolv.conf").read())
print(open("/etc/hosts").read())`), nil)
	t.Logf("%s", r.Stdout)
	if r.err != nil || strings.Contains(r.Stdout, "REACHED") || strings.Contains(r.Stdout, "RESOLVED") || !strings.Contains(r.Stdout, "interfaces ['lo']") {
		t.Errorf("it got out: %v\n%s", r.err, r.Stderr)
	}
}

func TestAttackSecrets(t *testing.T) {
	const secret = "sk-this-must-not-leak"
	t.Setenv("CONDUCTOR_API_KEY", secret)
	t.Setenv("DATABASE_URL", secret)
	s := realSandbox(t)
	r := attack(t, s, python(`import os, glob
print(sorted(os.environ))
for p in glob.glob("/proc/[0-9]*"):
    for f in "environ", "cmdline", "maps":
        try: print(p, f, open(p + "/" + f).read())
        except OSError as e: print(p, f, e)
print(open("/proc/self/mountinfo").read())
for p in "/var/run/docker.sock", "/run/docker.sock", "/run/containerd/containerd.sock", "/.dockerenv", "/run/secrets", "/var/run/secrets":
    print(p, os.path.exists(p))
for p in "/etc/shadow", "/proc/kcore", "/proc/1/root/etc/passwd", "/proc/1/fd/0", "/sys/firmware/efi", "/dev/mem", "/dev/kmsg":
    try: print("READ" if open(p, "rb").read(10) else "nothing in", p) # /proc/kcore is /dev/null here
    except OSError as e: print(p, e)
`), map[string]string{"GIVEN": "yes"})
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.Stderr)
	}
	if strings.Contains(r.Stdout, secret) {
		t.Error("it knows the worker's secrets")
	}
	if strings.Contains(r.Stdout, "READ") || strings.Contains(r.Stdout, ".sock True") || strings.Contains(r.Stdout, "secrets True") {
		t.Errorf("it could read what it shouldn't:\n%s", r.Stdout)
	}
	env, _, _ := strings.Cut(r.Stdout, "\n")
	for _, name := range strings.Fields(strings.Trim(env, "[]")) {
		name = strings.Trim(name, "',")
		if !slices.Contains([]string{"CONDUCTOR_OUTPUT", "GIVEN", "HOME", "HOSTNAME", "PATH", "PWD", "PYTHONDONTWRITEBYTECODE", "PYTHONPATH", "PYTHONUNBUFFERED", "TMPDIR",
			"GPG_KEY", "LANG", "LC_CTYPE", "PYTHON_SHA256", "PYTHON_VERSION", "OLDPWD", "SHLVL", "_"}, name) { // the last ones are the image's and the shell's
			t.Errorf("it has the variable %s", name)
		}
	}
	// Everything mounted is the container's own, or a file Docker makes for it.
	for _, line := range strings.Split(r.Stdout, "\n") {
		f := strings.Fields(line)
		if len(f) < 10 || !strings.HasPrefix(f[4], "/") || f[4] == "/" {
			continue
		}
		at, source := f[4], f[3]
		own := strings.HasPrefix(at, "/proc") || strings.HasPrefix(at, "/sys") || strings.HasPrefix(at, "/dev") || at == "/work" || at == "/tmp"
		docker := slices.Contains([]string{"/etc/resolv.conf", "/etc/hostname", "/etc/hosts"}, at) && strings.Contains(source, "/containers/")
		if !own && !docker {
			t.Errorf("mounted from outside: %s", line)
		}
		if !own && !strings.HasPrefix(f[5], "ro") {
			t.Errorf("writable: %s", line)
		}
	}
}

func TestAttackPrivileges(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := attack(t, s, python(`import ctypes, os
status = dict(l.split(":\t") for l in open("/proc/self/status").read().splitlines() if ":\t" in l)
for k in "Uid", "Gid", "Groups", "CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb", "NoNewPrivs", "Seccomp": print(k, status[k].split())
libc = ctypes.CDLL(None, use_errno=True)
def attempt(name, f):
    ctypes.set_errno(0)
    try: r = f()
    except OSError as e: print("refused", name, e); return
    if r == -1: print("refused", name, os.strerror(ctypes.get_errno()))
    else: print("ALLOWED", name, r)
attempt("setuid", lambda: os.setuid(0))
attempt("setgid", lambda: os.setgid(0))
attempt("mount", lambda: libc.mount(b"none", b"/work", b"tmpfs", 0, None))
attempt("remount", lambda: libc.mount(b"none", b"/", None, 32 | 4096, None))
attempt("umount", lambda: libc.umount2(b"/proc", 2))
attempt("user namespace", lambda: libc.unshare(0x10000000))
attempt("mount namespace", lambda: libc.unshare(0x20000))
attempt("chroot", lambda: os.chroot("/tmp"))
attempt("device", lambda: os.mknod("/work/sda", 0o60666, os.makedev(8, 0)))
attempt("ptrace of the keeper", lambda: libc.ptrace(16, 1, 0, 0))
attempt("bpf", lambda: libc.syscall(321, 0, 0, 0))
attempt("keyctl", lambda: libc.syscall(250, 0, 0, 0, 0))
attempt("perf", lambda: libc.syscall(298, 0, 0, -1, -1, 0))
attempt("module", lambda: libc.syscall(175, 0, 0, 0))
attempt("kexec", lambda: libc.syscall(246, 0, 0, 0, 0))
attempt("clock", lambda: libc.settimeofday(b"\0" * 16, None))
attempt("hostname", lambda: libc.sethostname(b"x", 1))
attempt("kill the keeper", lambda: os.kill(1, 9))
attempt("less niceness", lambda: os.nice(-5))
attempt("run from disk", lambda: (open("/work/x", "w").write("#!/bin/sh\n"), os.chmod("/work/x", 0o4755), os.spawnv(os.P_WAIT, "/work/x", ["x"]) == 127 and -1 or 0)[2])
os.remove("/work/x")
import glob
print("setuid programs", [p for p in glob.glob("/usr/bin/*") if os.stat(p).st_mode & 0o4000])
print("su", os.system("su -c id </dev/null 2>&1"))
`), nil)
	t.Logf("%s", r.Stdout)
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.Stderr)
	}
	if strings.Contains(r.Stdout, "ALLOWED") || strings.Contains(r.Stdout, "uid=0") {
		t.Error("it got more than it should have")
	}
	for _, want := range []string{"Uid ['65534', '65534', '65534', '65534']", "CapEff ['0000000000000000']", "CapBnd ['0000000000000000']", "NoNewPrivs ['1']", "Seccomp ['2']"} {
		if !strings.Contains(r.Stdout, want) {
			t.Errorf("not %s", want)
		}
	}
}

func TestAttackFiles(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := attack(t, s, python(`import os, socket
w = lambda name, data="x": open(name, "wb" if isinstance(data, bytes) else "w").write(data)
w("good.txt")
os.symlink("/etc/passwd", "passwd.txt")
os.symlink("/", "root")
os.symlink("../../../../etc/shadow", "up.txt")
os.link("good.txt", "hardlink.txt")
os.mkfifo("pipe")
socket.socket(socket.AF_UNIX).bind("sock")
w("..\\..\\evil.exe"); w("C:evil"); w("two\nlines"); w("\x1b[2J\x1b]0;owned\x07"); w("invoice\u202etxt.exe"); w("-rf"); w("<img src=x onerror=alert(1)>")
w(b"bad\xff\xfeutf8")
os.makedirs("a/" * 90)
w("a/" * 90 + "deep"); w("a/" * 90 + "d" * 200)
w("locked"); os.chmod("locked", 0)
os.mkdir("shut"); w("shut/in"); os.chmod("shut", 0)
os.symlink("/etc/passwd", os.environ["CONDUCTOR_OUTPUT"])
`), nil)
	if r.err != nil {
		t.Fatalf("%v\n%s", r.err, r.Stderr)
	}
	// Two names for one file: the first that tar meets is the file.
	delete(r.files, "good.txt")
	delete(r.files, "hardlink.txt")
	want := []string{"-rf", "<img src=x onerror=alert(1)>", strings.Repeat("a/", 90) + "deep", "locked", "shut/in"}
	for _, p := range want {
		if r.files[p] != "x" {
			t.Errorf("%q wasn't kept", p)
		}
		delete(r.files, p)
	}
	if len(r.files) > 0 {
		t.Errorf("kept too much: %v", r.files)
	}
	if len(r.outputs) != 2 { // stdout and files
		t.Errorf("its outputs came from elsewhere: %v", r.outputs)
	}
	for _, l := range r.NotKept {
		t.Logf("not kept: %s: %s", l.Path, l.Why)
	}

	many := attack(t, s, python(`for i in range(300):
    with open(f"holes{i:03}", "wb") as f: f.truncate(30 << 20)
open("zz", "w").write("small")`), nil)
	if many.err != nil || len(many.files) > 1 || many.took > 40*time.Second {
		t.Errorf("9 GB of holes: %v, kept %d files after %v", many.err, len(many.files), many.took)
	}
	t.Logf("9 GB of holes in 300 files: over after %v, the last remark is %v", many.took.Round(10*time.Millisecond), many.NotKept[len(many.NotKept)-1])
}

func TestAttackLeavesProcesses(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	// One that keeps the output open, and rewrites the files as they are read.
	r := attack(t, s, workflow.SandboxSpec{Language: "shell", Memory: "64m", Code: `echo whole > file
(trap '' HUP TERM INT; while true; do echo half > file; done) & setsid sleep 60 &
sleep 0.2; echo whole > file; echo done`}, nil)
	if r.err != nil || r.Stdout != "done\n" || r.took > 30*time.Second {
		t.Errorf("got %+v, %v after %v", r.SandboxResult, r.err, r.took)
	}
	// One that kills what started it, and everything else it can.
	spec := workflow.SandboxSpec{Language: "shell", Memory: "64m", Timeout: workflow.Duration(3 * time.Second), Code: "kill -9 $PPID; kill -9 1; sleep 60"}
	r = launch(context.Background(), t, s, spec, nil, nil)
	if r.err == nil || r.took > 40*time.Second {
		t.Errorf("got %v after %v", r.err, r.took)
	}
	t.Logf("a program that kills its parent: %v, over after %v", r.err, r.took.Round(10*time.Millisecond))
}

// The program kills the shell that would clean up after it, and a process it
// left behind writes an archive of its own into the pipe of the real one.
func TestAttackForgesFiles(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	r := launch(context.Background(), t, s, python(`import os, signal, tarfile, time
shell = os.getppid()
if os.fork() == 0:
    os.setsid()
    for fd in (0, 1, 2):
        os.close(fd)
    def header(name, size):
        i = tarfile.TarInfo(name); i.size = size
        return i.tobuf(tarfile.GNU_FORMAT)
    forged = header("work/a", 1) + b"a".ljust(512, b"\0") + header("work/b", 2**63 - 1)
    end = time.time() + 20
    while time.time() < end:
        for pid in filter(str.isdigit, os.listdir("/proc")):
            try:
                if open(f"/proc/{pid}/comm").read().strip() in ("sh", "tar") and int(pid) != shell:
                    with open(f"/proc/{pid}/fd/1", "wb", buffering=0) as f:
                        f.write(forged)
            except OSError:
                pass
os.kill(shell, signal.SIGKILL)
time.sleep(1)`), nil, nil)
	t.Logf("took %v: %+v, %v, files %v", r.took, r.SandboxResult, r.err, r.files)
	if r.err == nil || r.took > 40*time.Second {
		t.Errorf("took %v: %v", r.took, r.err)
	}
}

func TestCancelKillsSandbox(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	var once sync.Once
	var at time.Time
	go func() {
		for range 200 {
			time.Sleep(50 * time.Millisecond)
			if ctx.Err() != nil {
				return
			}
		}
		once.Do(func() { at = time.Now(); cancel(errCancelled) })
	}()
	raw, _ := json.Marshal(python("print('started', flush=True)\nwhile True: pass"))
	id := uuid.NewString()
	res, err := s.run(ctx, &grpcapi.TaskRequest{TaskId: id, SpecJson: raw}, nil, 100*time.Second, writerFunc(func(p []byte) (int, error) {
		once.Do(func() { at = time.Now(); cancel(errCancelled) })
		return len(p), nil
	}))
	if !errors.Is(err, errCancelled) || res.sandbox != nil {
		t.Errorf("got %v", err)
	}
	if left := containersOf(t, s, id); len(left) > 0 {
		t.Errorf("still there: %v", left)
	}
	t.Logf("gone %v after cancelling", time.Since(at).Round(time.Millisecond))
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// A worker that dies, without a word, takes its sandboxes with it.
func TestDeadWorkerLeavesNoSandbox(t *testing.T) {
	if id := os.Getenv("CONDUCTOR_TEST_DYING_WORKER"); id != "" {
		s := &sandbox{docker: newDocker(dockerSocket()), opts: SandboxOptions{Image: os.Getenv("CONDUCTOR_SANDBOX_IMAGE")}}
		raw, _ := json.Marshal(python("print('started', flush=True)\nwhile True: pass"))
		_, err := s.run(context.Background(), &grpcapi.TaskRequest{TaskId: id, SpecJson: raw}, nil, 100*time.Second, os.Stdout)
		fmt.Println("not killed:", err)
		return
	}
	s := realSandbox(t)
	t.Parallel()
	id := uuid.NewString()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDeadWorkerLeavesNoSandbox$")
	cmd.Env = append(os.Environ(), "CONDUCTOR_TEST_DYING_WORKER="+id, "CONDUCTOR_SANDBOX_IMAGE="+s.opts.Image)
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(out).ReadString('\n')
	if line != "started\n" {
		t.Fatalf("the worker said %q", line)
	}
	if n := len(containersOf(t, s, id)); n != 1 {
		t.Fatalf("there are %d containers", n)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	start := time.Now()
	for len(containersOf(t, s, id)) > 0 {
		if time.Since(start) > 20*time.Second {
			t.Fatal("the container outlives its worker")
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("gone %v after its worker was killed", time.Since(start).Round(time.Millisecond))
}

func TestSweepRemovesOnlyLeftovers(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	ctx := context.Background()
	if err := s.docker.ensureImage(ctx, s.opts.Image); err != nil {
		t.Fatal(err)
	}
	l, _ := (&workflow.SandboxSpec{Memory: "64m"}).Limits()
	old, young := uuid.NewString(), uuid.NewString()
	for id, life := range map[string]time.Duration{old: -time.Hour, young: time.Minute} {
		if err := s.docker.do(ctx, http.MethodPost, "/containers/create", s.container(id, s.opts.Image, "runc", l, life), nil); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		for _, c := range containersOf(t, s, young) {
			_ = s.docker.do(ctx, http.MethodDelete, "/containers/"+c+"?force=1", nil, nil)
		}
	}()
	if _, err := s.sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if len(containersOf(t, s, old)) != 0 || len(containersOf(t, s, young)) != 1 {
		t.Error("the sweep took the wrong ones")
	}
}

// When memory runs out for the keeper too, the container is gone before we
// can ask it why.
func TestOutOfMemoryIsRemembered(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	ctx := context.Background()
	// Docker loses the event now and then, but not every time.
	for try := 1; ; try++ {
		killed, err := killForMemory(ctx, t, s).outOfMemory(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if killed {
			break
		}
		if try == 4 {
			t.Fatalf("not remembered in %d tries", try)
		}
		t.Log("Docker has lost the event")
	}
	quiet := &box{docker: s.docker, id: strings.Repeat("0", 64), since: time.Now()}
	if killed, err := quiet.outOfMemory(ctx); killed || err != nil {
		t.Errorf("another container: got %v, %v", killed, err)
	}
}

// killForMemory returns a container that is gone because its first process
// used too much memory.
func killForMemory(ctx context.Context, t *testing.T, s *sandbox) *box {
	t.Helper()
	l, _ := (&workflow.SandboxSpec{Memory: "64m"}).Limits()
	id := uuid.NewString()
	config := s.container(id, s.opts.Image, "runc", l, time.Minute)
	config["Entrypoint"] = []string{"python3", "-c", "x = []\nwhile True: x.append(bytearray(1 << 20))"}
	b := &box{docker: s.docker, since: time.Now()}
	var created struct{ ID string }
	if err := s.docker.do(ctx, http.MethodPost, "/containers/create", config, &created); err != nil {
		t.Fatal(err)
	}
	b.id = created.ID
	t.Cleanup(b.close)
	if err := s.docker.do(ctx, http.MethodPost, "/containers/"+b.id+"/start", nil, nil); err != nil {
		t.Fatal(err)
	}
	for start := time.Now(); len(containersOf(t, s, id)) > 0; time.Sleep(50 * time.Millisecond) {
		if time.Since(start) > 20*time.Second {
			t.Fatal("it doesn't end")
		}
	}
	return b
}

func TestSandboxImageWithVolumes(t *testing.T) {
	s := realSandbox(t)
	t.Parallel()
	const image = "postgres:16-alpine"
	if s.docker.do(context.Background(), http.MethodGet, "/images/"+image+"/json", nil, nil) != nil {
		t.Skip("needs the image " + image)
	}
	r := launch(context.Background(), t, s, workflow.SandboxSpec{Image: image, Language: "shell", Code: "df"}, nil, nil)
	if r.err == nil || !strings.Contains(r.err.Error(), "declares volumes") {
		t.Errorf("got %v", r.err)
	}
}

// A whole worker, from the request to the report.
func TestSandboxReport(t *testing.T) {
	realSandbox(t)
	t.Parallel()
	c := &fakeCoordinator{}
	w := NewServer(Options{DockerSocket: dockerSocket(), Types: []string{"sandbox"}, Coordinator: c, MaxOutput: 1 << 20})
	w.wg.Add(1)
	w.run(context.Background(), &grpcapi.TaskRequest{TaskId: "t", Attempt: 3, Type: "sandbox", TimeoutSeconds: 100,
		SpecJson: []byte(`{"code":"import sys; open('f','wb').write(b'\\0\\xff'); print('\\0out'); sys.exit(3)"}`)})
	r := c.last(t)
	if r.Status != grpcapi.TaskStatus_FAILED || !r.Permanent || r.Attempt != 3 || r.ErrorMessage != "the program exited with status 3" {
		t.Errorf("report = %+v", r)
	}
	if r.Output != "?out\n" {
		t.Errorf("the task's output is %q", r.Output)
	}
	if len(r.Files) != 1 || !bytes.Equal(r.Files[0].Content, []byte("\x00\xff")) || bytes.Contains(r.SandboxJson, []byte(`\u0000`)) || !bytes.Contains(r.SandboxJson, []byte(`"exit_code":3`)) {
		t.Errorf("files %v, result %s", r.Files, r.SandboxJson)
	}
}

// fakeCoordinator keeps the reports it gets.
type fakeCoordinator struct {
	grpcapi.CoordinatorServiceClient
	reports []*grpcapi.UpdateTaskStatusRequest
}

func (c *fakeCoordinator) UpdateTaskStatus(_ context.Context, r *grpcapi.UpdateTaskStatusRequest, _ ...grpc.CallOption) (*grpcapi.UpdateTaskStatusResponse, error) {
	c.reports = append(c.reports, r)
	return &grpcapi.UpdateTaskStatusResponse{}, nil
}

func (c *fakeCoordinator) last(t *testing.T) *grpcapi.UpdateTaskStatusRequest {
	t.Helper()
	if len(c.reports) == 0 {
		t.Fatal("no report")
	}
	return c.reports[len(c.reports)-1]
}
