package worker

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// LabelSandbox advertises that the worker runs sandboxed programs.
const LabelSandbox = "type.sandbox"

// DefaultSandboxImage has Python and a shell, and little else.
const DefaultSandboxImage = "python:3.14-slim"

// SandboxOptions configure the sandboxes of a worker.
type SandboxOptions struct {
	Image  string // for programs that name none
	GVisor bool   // run all of them on gVisor
}

// sandbox runs programs nobody has reviewed. docs/adr/0008-sandbox.md says
// what it protects against, and what not.
//
// Each program gets a container of its own, which is thrown away. The first
// process in it does nothing but read its standard input, which this worker
// holds open: when the worker dies, the connection breaks, the process ends,
// and Docker removes the container. The program runs next to it, as another
// user, so it can't touch it.
type sandbox struct {
	docker *docker
	opts   SandboxOptions

	mu   sync.Mutex
	host *dockerInfo // once Docker has been found fit
}

const (
	keeperUser  = "65533:65533"
	programUser = "65534:65534"

	sandboxLabel      = "conductor.sandbox"
	sandboxUntilLabel = "conductor.sandbox.until"
	// How long a container may outlive its task before a sweep removes it.
	sandboxGrace = time.Minute

	maxStream = 64 << 10 // what the result keeps of stdout, and of stderr
	maxLeft   = 20       // how many of the files that weren't kept are listed
	maxInodes = 4096     // files and directories, in /work and in /tmp
	shmBytes  = 16 << 20
)

// dockerInfo is what a sandbox needs to know of the Docker daemon.
type dockerInfo struct {
	OSType          string
	SecurityOptions []string
	MemoryLimit     bool
	SwapLimit       bool
	PidsLimit       bool
	CPUCfsQuota     bool `json:"CpuCfsQuota"`
	Runtimes        map[string]json.RawMessage
	DefaultRuntime  string
}

// unfit says what this Docker lacks to hold a program back, or returns "".
func (i *dockerInfo) unfit() string {
	seccomp := slices.ContainsFunc(i.SecurityOptions, func(o string) bool {
		return strings.HasPrefix(o, "name=seccomp") && !strings.Contains(o, "profile=unconfined")
	})
	var lacks []string
	for _, c := range []struct {
		has  bool
		what string
	}{
		{i.OSType == "linux", "Linux containers"}, {seccomp, "a seccomp profile"}, {i.MemoryLimit, "memory limits"},
		{i.SwapLimit, "swap limits"}, {i.PidsLimit, "limits on processes"}, {i.CPUCfsQuota, "CPU limits"},
	} {
		if !c.has {
			lacks = append(lacks, c.what)
		}
	}
	return strings.Join(lacks, ", ")
}

// check finds out whether Docker can hold a program back, and with which
// runtime. A sandbox that can't have all of its walls isn't started.
func (s *sandbox) check(ctx context.Context, gvisor bool) (runtime string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.host == nil {
		info := &dockerInfo{}
		if err := s.docker.do(ctx, http.MethodGet, "/info", nil, info); err != nil {
			return "", fmt.Errorf("sandboxes need Docker, which doesn't answer: %w", err)
		}
		if lacks := info.unfit(); lacks != "" {
			return "", permanent(fmt.Errorf("this worker's Docker can't isolate a program: it lacks %s", lacks))
		}
		s.host = info
	}
	runtime = "runc"
	if gvisor || s.opts.GVisor || s.host.DefaultRuntime == "runsc" {
		runtime = "runsc"
	}
	if _, ok := s.host.Runtimes[runtime]; !ok {
		runtimes := strings.Join(slices.Sorted(maps.Keys(s.host.Runtimes)), ", ")
		s.host = nil // it may be installed by the next time
		if runtime == "runsc" {
			return "", permanent(fmt.Errorf("the sandbox must run on gVisor, but this worker's Docker has no runtime named runsc (only %s)", runtimes))
		}
		return "", permanent(fmt.Errorf("this worker's Docker has no runtime named runc (only %s)", runtimes))
	}
	return runtime, nil
}

// container is the configuration of a sandbox's container: nothing of the
// host's, nothing of the worker's, and no way to get more.
func (s *sandbox) container(taskID, image, runtime string, l workflow.SandboxLimits, life time.Duration) map[string]any {
	disk := fmt.Sprintf("rw,nosuid,nodev,noexec,size=%d,nr_inodes=%d,mode=0700,uid=65534,gid=65534", l.DiskBytes, maxInodes)
	ulimit := func(name string, n int64) map[string]any { return map[string]any{"Name": name, "Soft": n, "Hard": n} }
	return map[string]any{
		"Image":    image,
		"User":     keeperUser,
		"Hostname": "sandbox",
		// It ends when its input does, or when its time is up.
		"Entrypoint":  []string{"/bin/sh", "-c", fmt.Sprintf("timeout %d cat >/dev/null; true", int(life.Seconds())+1)},
		"Cmd":         []string{},
		"WorkingDir":  "/",
		"OpenStdin":   true,
		"StdinOnce":   true,
		"AttachStdin": true,
		"Healthcheck": map[string]any{"Test": []string{"NONE"}},
		"Labels": map[string]string{
			"conductor.task_id": taskID, sandboxLabel: "true",
			sandboxUntilLabel: strconv.FormatInt(time.Now().Add(life+sandboxGrace).Unix(), 10),
		},
		"NetworkDisabled": true,
		"HostConfig": map[string]any{
			"AutoRemove":     true,
			"Runtime":        runtime,
			"NetworkMode":    "none",
			"Dns":            []string{"127.0.0.1"}, // or it could read the host's
			"DnsSearch":      []string{"."},
			"ReadonlyRootfs": true,
			"CapDrop":        []string{"ALL"},
			"SecurityOpt":    []string{"no-new-privileges"},
			"IpcMode":        "private",
			"CgroupnsMode":   "private",
			"Memory":         l.MemoryBytes,
			"MemorySwap":     l.MemoryBytes, // with swap, that is: none
			"NanoCpus":       int64(l.CPUs * 1e9),
			"PidsLimit":      l.Processes + 4, // the keeper and what starts the program
			"ShmSize":        min(shmBytes, l.DiskBytes),
			"Tmpfs":          map[string]string{"/work": disk, "/tmp": disk},
			"Ulimits":        []any{ulimit("core", 0), ulimit("nofile", 1024), ulimit("fsize", l.DiskBytes)},
			"LogConfig":      map[string]any{"Type": "none"},
		},
	}
}

const (
	// The files arrive as a tar archive of a known size.
	unpackScript = `umask 022; head -c "$1" | tar -xf - -C /`
	// The program goes first when memory runs out. Whatever it started ends
	// with it: that kills every process of this user but the shell itself.
	runScript = `cd /work; { echo 1000 >/proc/self/oom_score_adj; } 2>/dev/null
"$@" </dev/null; code=$?; kill -9 -1 2>/dev/null; exit $code`
	// A program that killed that shell may have left processes, which could write
	// into this archive.
	packScript = `kill -9 -1 2>/dev/null; chmod -R u+rwX /work 2>/dev/null; cd / && tar -cf - work tmp/output 2>/dev/null; true`
)

var interpreters = map[string][]string{
	"python": {"python3", "/tmp/main.py"},
	"shell":  {"sh", "/tmp/main.sh"},
}

// run runs one program. An error that isn't about the program itself may be
// worth another attempt; what the program did is in the result either way.
func (s *sandbox) run(ctx context.Context, task *grpcapi.TaskRequest, env map[string]string, timeout time.Duration, live io.Writer) (res result, err error) {
	var spec workflow.SandboxSpec
	if err := json.Unmarshal(task.SpecJson, &spec); err != nil {
		return res, permanent(fmt.Errorf("invalid sandbox settings: %w", err))
	}
	if err := workflow.ValidateSandbox(&spec); err != nil {
		return res, permanent(err)
	}
	limits, _ := spec.Limits()
	spec.Language = strings.ToLower(spec.Language)
	if spec.Language == "" {
		spec.Language = workflow.SandboxLanguages[0]
	}
	input, err := packInput(&spec, interpreters[spec.Language][1], task.Files)
	if err != nil {
		return res, permanent(err)
	}
	image := spec.Image
	if image == "" {
		image = s.opts.Image
	}

	deadline := time.Now().Add(timeout)
	taskCtx := ctx
	ctx, cancel := context.WithDeadlineCause(ctx, deadline, fmt.Errorf("task timed out after %v", timeout))
	defer cancel()
	// What went wrong in the way of a cancellation is its cause.
	defer func() {
		if err != nil && ctx.Err() != nil && taskCtx.Err() == nil && res.sandbox == nil {
			err = context.Cause(ctx)
		}
	}()

	runtime, err := s.check(ctx, spec.GVisor)
	if err != nil {
		return res, err
	}
	if err := s.docker.ensureImage(ctx, image); err != nil {
		return res, err
	}
	box, err := s.open(ctx, task.TaskId, image, runtime, limits, time.Until(deadline)+10*time.Second)
	if err != nil {
		return res, err
	}
	defer box.close()

	var complaint bytes.Buffer
	if code, err := box.exec(ctx, []string{"sh", "-c", unpackScript, "sh", strconv.Itoa(len(input))}, nil, input, io.Discard, &capped{w: &complaint, left: 1000}); err != nil {
		return res, err
	} else if code != 0 {
		return res, permanent(fmt.Errorf("the image %s can't be a sandbox, it needs sh, head, tar and timeout: %s", image, text.Clean(strings.TrimSpace(complaint.String()))))
	}

	// The program's own time, which must fit into the task's.
	allowed := time.Duration(limits.TimeoutSeconds) * time.Second
	if left := time.Until(deadline) - 5*time.Second; left < allowed {
		allowed = max(left, time.Second)
		limits.TimeoutSeconds = int(allowed.Seconds())
	}
	var stopped string
	var once sync.Once
	stop := func(why string) {
		once.Do(func() { stopped = why; box.kill() })
	}
	timer := time.AfterFunc(allowed, func() { stop(workflow.StoppedTimeout) })
	stdout, stderr := newCappedBuffer(maxStream), newCappedBuffer(maxStream)
	budget := &meter{left: limits.OutputBytes, over: func() { stop(workflow.StoppedOutput) }}
	start := time.Now()
	code, runErr := box.exec(ctx, append([]string{"sh", "-c", runScript, "sh"}, interpreters[spec.Language]...), programEnv(env), nil,
		io.MultiWriter(budget, live, stdout), io.MultiWriter(budget, live, stderr))
	took := time.Since(start)
	timer.Stop()
	once.Do(func() {}) // from here on, nothing changes why it stopped
	if ctx.Err() != nil {
		return res, context.Cause(ctx)
	}
	if stopped == "" {
		// A program killed for its memory looks like any other that failed.
		if killed, err := box.outOfMemory(ctx); err != nil {
			return res, err
		} else if killed && (code != 0 || runErr != nil) {
			stopped = workflow.StoppedMemory
		} else if runErr != nil {
			return res, fmt.Errorf("the sandbox ended before its program: %w", runErr)
		}
	}

	r := &workflow.SandboxResult{
		ExitCode: code, Stopped: stopped, Limits: &limits, Runtime: runtime, Millis: took.Milliseconds(),
		Stdout: text.Clean(stdout.String()), Stderr: text.Clean(stderr.String()),
	}
	if stopped != "" {
		r.ExitCode = 137 // as of any killed process
		return programResult(task.TaskId, r, nil)
	}
	left, err := box.collect(ctx, limits.DiskBytes)
	if err != nil {
		return res, fmt.Errorf("failed to get the files of the sandbox: %w", err)
	}
	r.NotKept = left.notKept
	for _, f := range left.files {
		r.Files = append(r.Files, workflow.SandboxFile{Path: f.Path, Size: int64(len(f.Content))})
	}
	if res, err = programResult(task.TaskId, r, left.files); err != nil {
		return res, err
	}
	for k, v := range parseOutputs(left.outputs) {
		if k != "stdout" && k != "files" { // those aren't the program's to say
			res.outputs[k] = v
		}
	}
	if stdout.total > maxStream {
		delete(res.outputs, "stdout") // rather none than half of it
	}
	return res, nil
}

// programResult is what becomes of a task when its program did r. Trying again
// wouldn't change what a program does.
func programResult(taskID string, r *workflow.SandboxResult, files []*grpcapi.File) (res result, err error) {
	res.sandbox = &sandboxRun{result: r, files: files}
	if r.Stopped != "" {
		return res, permanent(errors.New(stopReason(r.Stopped, *r.Limits)))
	}
	if r.ExitCode != 0 {
		return res, permanent(fmt.Errorf("the program exited with status %d", r.ExitCode))
	}
	res.outputs = map[string]string{"stdout": strings.TrimRight(r.Stdout, "\r\n"), "files": taskID}
	return res, nil
}

func stopReason(why string, l workflow.SandboxLimits) string {
	switch why {
	case workflow.StoppedTimeout:
		return fmt.Sprintf("the program was stopped after %d s, its time limit", l.TimeoutSeconds)
	case workflow.StoppedMemory:
		return fmt.Sprintf("the program was stopped: it used more than %d MB of memory", l.MemoryBytes>>20)
	}
	return fmt.Sprintf("the program was stopped: it printed more than %d KB", l.OutputBytes>>10)
}

// sandboxRun is what a program did and left, for the report.
type sandboxRun struct {
	result *workflow.SandboxResult
	files  []*grpcapi.File
}

func (r *sandboxRun) addTo(report *grpcapi.UpdateTaskStatusRequest) error {
	raw, err := json.Marshal(r.result)
	if err != nil {
		return err
	}
	report.SandboxJson, report.Files = raw, r.files
	return nil
}

func programEnv(env map[string]string) []string {
	out := []string{"PYTHONUNBUFFERED=1", "PYTHONDONTWRITEBYTECODE=1", "PYTHONPATH=/work", "HOME=/tmp", "TMPDIR=/tmp"}
	for _, k := range slices.Sorted(maps.Keys(env)) {
		out = append(out, k+"="+env[k])
	}
	return append(out, "CONDUCTOR_OUTPUT=/tmp/output")
}

// packInput makes the archive a sandbox starts with: the program, and the
// files it was given. Those of the definition replace those of files_from.
func packInput(spec *workflow.SandboxSpec, program string, from []*grpcapi.File) ([]byte, error) {
	files := make(map[string][]byte, len(from)+len(spec.Files))
	for _, f := range from {
		files[f.Path] = f.Content
	}
	for path, content := range spec.Files {
		files[path] = []byte(content)
	}
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	add := func(name string, content []byte) error {
		if err := w.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: 0o644, Size: int64(len(content)), Uid: 65534, Gid: 65534}); err != nil {
			return err
		}
		_, err := w.Write(content)
		return err
	}
	if err := add(strings.TrimPrefix(program, "/"), []byte(spec.Code)); err != nil {
		return nil, err
	}
	dirs := make(map[string]bool)
	for _, path := range slices.Sorted(maps.Keys(files)) {
		if err := workflow.CheckFilePath(path); err != nil {
			return nil, err
		}
		for i, c := range path {
			if dir := path[:i]; c == '/' && !dirs[dir] {
				if _, isFile := files[dir]; isFile {
					return nil, fmt.Errorf("%q is both a file and a directory", dir)
				}
				dirs[dir] = true
				if err := w.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: "work/" + dir + "/", Mode: 0o755, Uid: 65534, Gid: 65534}); err != nil {
					return nil, err
				}
			}
		}
		if err := add("work/"+path, files[path]); err != nil {
			return nil, err
		}
	}
	err := w.Close() // which writes the end of the archive
	return buf.Bytes(), err
}

// leftovers are what a program left behind.
type leftovers struct {
	files   []*grpcapi.File
	notKept []workflow.SandboxLeft
	outputs []byte // what it wrote to $CONDUCTOR_OUTPUT
}

// readLeftovers reads the archive of a program's files. Everything in it was
// up to the program: only plain files with harmless names are taken, and only
// so many. It never writes anything anywhere.
func readLeftovers(archive io.Reader) (*leftovers, error) {
	out := &leftovers{}
	total, more := int64(0), 0
	leave := func(name, why string) {
		if len(out.notKept) == maxLeft {
			more++
			return
		}
		if workflow.CheckFilePath(name) != nil {
			name = strconv.QuoteToASCII(text.Truncate(name, 100, "…"))
		}
		out.notKept = append(out.notKept, workflow.SandboxLeft{Path: name, Why: why})
	}
	defer func() {
		if more > 0 {
			out.notKept = append(out.notKept, workflow.SandboxLeft{Path: fmt.Sprintf("%d more", more), Why: "not listed"})
		}
	}()
	r := tar.NewReader(archive)
	for {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if errors.Is(err, errTooMuch) {
			leave("the rest", "there was too much to look through")
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if h.Name == "tmp/output" {
			if h.Typeflag == tar.TypeReg {
				if out.outputs, err = io.ReadAll(io.LimitReader(r, maxOutputsBytes)); err != nil && !errors.Is(err, errTooMuch) {
					return out, err
				}
			}
			continue
		}
		name, inWork := strings.CutPrefix(h.Name, "work/")
		switch h.Typeflag {
		case tar.TypeDir:
			continue
		case tar.TypeReg:
		case tar.TypeSymlink, tar.TypeLink:
			leave(name, "it is a link")
			continue
		default:
			leave(name, "it is not a plain file")
			continue
		}
		if err := workflow.CheckFilePath(name); err != nil || !inWork {
			leave(name, "its name is not allowed")
			continue
		}
		if len(out.files) == workflow.MaxSandboxFiles {
			leave(name, fmt.Sprintf("only %d files are kept", workflow.MaxSandboxFiles))
			continue
		}
		if h.Size < 0 || h.Size > workflow.MaxSandboxFileBytes-total {
			leave(name, fmt.Sprintf("only %d MB are kept", workflow.MaxSandboxFileBytes>>20))
			continue
		}
		content := make([]byte, h.Size)
		if _, err := io.ReadFull(r, content); errors.Is(err, errTooMuch) {
			leave(name, "there was too much to look through")
			return out, nil
		} else if err != nil {
			return out, err
		}
		if slices.ContainsFunc(out.files, func(f *grpcapi.File) bool { return f.Path == name }) {
			continue
		}
		total += h.Size
		out.files = append(out.files, &grpcapi.File{Path: name, Content: content})
	}
}

// --- the container ---

// box is a running container for one program.
type box struct {
	docker *docker
	id     string
	keep   io.Closer // the keeper's standard input
	gone   sync.Once
	since  time.Time
}

func (s *sandbox) open(ctx context.Context, taskID, image, runtime string, l workflow.SandboxLimits, life time.Duration) (*box, error) {
	var about struct {
		Config struct{ Volumes map[string]struct{} }
	}
	if err := s.docker.do(ctx, http.MethodGet, "/images/"+image+"/json", nil, &about); err != nil {
		return nil, err
	}
	if len(about.Config.Volumes) > 0 {
		return nil, permanent(fmt.Errorf("the image %s can't be a sandbox: it declares volumes, which are on the host's disk and have no limit", image))
	}
	var created struct {
		ID       string
		Warnings []string
	}
	b := &box{docker: s.docker, since: time.Now()}
	if err := s.docker.do(ctx, http.MethodPost, "/containers/create", s.container(taskID, image, runtime, l, life), &created); err != nil {
		return nil, err
	}
	b.id = created.ID
	fail := func(err error) (*box, error) {
		b.close()
		return nil, err
	}
	// Docker starts containers without the limits its host can't enforce.
	if len(created.Warnings) > 0 {
		return fail(permanent(fmt.Errorf("this worker's Docker can't isolate the program as it should: %s", strings.Join(created.Warnings, "; "))))
	}
	keep, err := s.docker.stream(ctx, "/containers/"+b.id+"/attach?stream=1&stdin=1", nil)
	if err != nil {
		return fail(err)
	}
	b.keep = keep
	if err := s.docker.do(ctx, http.MethodPost, "/containers/"+b.id+"/start", nil, nil); err != nil {
		return fail(err)
	}
	return b, nil
}

// kill ends everything in the container, and the container.
func (b *box) kill() {
	b.gone.Do(func() {
		// Even if the task was cancelled.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		// If this fails, the keeper's input ends below, and there is the sweep.
		_ = b.docker.do(ctx, http.MethodDelete, "/containers/"+b.id+"?force=1&v=1", nil, nil)
	})
}

func (b *box) close() {
	b.kill()
	if b.keep != nil {
		_ = b.keep.Close()
	}
}

// exec runs a command in the container, as the program's user, and returns
// its exit status. When ctx ends, so does the container.
func (b *box) exec(ctx context.Context, command, env []string, input []byte, stdout, stderr io.Writer) (int, error) {
	stop := context.AfterFunc(ctx, b.kill)
	defer stop()
	var created struct{ ID string }
	if err := b.docker.do(ctx, http.MethodPost, "/containers/"+b.id+"/exec", map[string]any{
		"AttachStdin": input != nil, "AttachStdout": true, "AttachStderr": true,
		"Cmd": command, "Env": env, "User": programUser, "WorkingDir": "/",
	}, &created); err != nil {
		return 0, err
	}
	conn, err := b.docker.stream(ctx, "/exec/"+created.ID+"/start", map[string]any{"Detach": false, "Tty": false})
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	unblock := context.AfterFunc(ctx, func() { conn.Close() })
	defer unblock()
	if input != nil {
		go func() { _, _ = conn.Write(input) }() // the command knows how much there is
	}
	if err := demux(conn, stdout, stderr); err != nil {
		return 0, err
	}
	for wait := time.Millisecond; ; wait *= 2 {
		var state struct {
			Running  bool
			ExitCode *int
		}
		if err := b.docker.do(ctx, http.MethodGet, "/exec/"+created.ID+"/json", nil, &state); err != nil {
			return 0, err
		}
		if !state.Running && state.ExitCode != nil {
			return *state.ExitCode, nil
		}
		if wait > time.Second {
			return 0, errors.New("a command in the sandbox closed its output, but doesn't end")
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return 0, context.Cause(ctx)
		}
	}
}

// outOfMemory reports whether the kernel has killed something in the
// container because its memory was used up.
func (b *box) outOfMemory(ctx context.Context) (bool, error) {
	var about struct{ State struct{ OOMKilled bool } }
	if b.docker.do(ctx, http.MethodGet, "/containers/"+b.id+"/json", nil, &about) == nil && about.State.OOMKilled {
		return true, nil
	}
	// If that ended the container, it is gone, but Docker remembers, as a rule:
	// now and then the event is lost with the container. Then the task is tried
	// again, as after any other trouble with Docker.
	filters, _ := json.Marshal(map[string][]string{"container": {b.id}, "event": {"oom"}})
	q := url.Values{"filters": {string(filters)}, "since": {strconv.FormatInt(b.since.Unix()-1, 10)}, "until": {strconv.FormatInt(time.Now().Unix()+1, 10)}}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var event struct{ Action string }
	err := b.docker.do(ctx, http.MethodGet, "/events?"+q.Encode(), nil, &event)
	if errors.Is(err, io.EOF) {
		return false, nil // no event
	}
	return err == nil && event.Action != "", err
}

// collect returns what the program left.
func (b *box) collect(ctx context.Context, disk int64) (*leftovers, error) {
	pr, pw := io.Pipe()
	done := make(chan struct{})
	var left *leftovers
	var err error
	go func() {
		defer close(done)
		// More than the disk holds comes only of files with holes in them.
		left, err = readLeftovers(&limitedReader{r: pr, left: 2*disk + 1<<20})
		_ = pr.CloseWithError(errTooMuch) // stops exec
	}()
	_, execErr := b.exec(ctx, []string{"sh", "-c", packScript}, nil, nil, pw, io.Discard)
	pw.CloseWithError(io.EOF)
	<-done
	if err == nil && execErr != nil && !errors.Is(execErr, errTooMuch) {
		err = execErr
	}
	return left, err
}

// sweep removes the containers whose task is long over. There are none, as a
// rule: they end with their worker. One that a worker created and didn't live
// to start is an example.
func (s *sandbox) sweep(ctx context.Context) (removed int, err error) {
	filters, _ := json.Marshal(map[string][]string{"label": {sandboxLabel + "=true"}})
	var found []struct {
		ID     string `json:"Id"`
		Labels map[string]string
	}
	if err := s.docker.do(ctx, http.MethodGet, "/containers/json?all=1&filters="+url.QueryEscape(string(filters)), nil, &found); err != nil {
		return 0, err
	}
	for _, c := range found {
		until, err := strconv.ParseInt(c.Labels[sandboxUntilLabel], 10, 64)
		if err != nil || time.Now().Unix() < until {
			continue
		}
		if err := s.docker.do(ctx, http.MethodDelete, "/containers/"+c.ID+"?force=1&v=1", nil, nil); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// --- streams ---

// stream makes a request that Docker answers by handing over the connection.
func (d *docker) stream(ctx context.Context, path string, body any) (io.ReadWriteCloser, error) {
	b := []byte{}
	if body != nil {
		var err error
		if b, err = json.Marshal(body); err != nil {
			return nil, err
		}
	}
	// The connection outlives this call; its user closes it.
	req, err := http.NewRequestWithContext(context.WithoutCancel(ctx), http.MethodPost, "http://docker"+path, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "tcp")
	resp, err := d.http.Do(req)
	if err != nil {
		return nil, err
	}
	conn, ok := resp.Body.(io.ReadWriteCloser)
	if resp.StatusCode != http.StatusSwitchingProtocols || !ok {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		return nil, fmt.Errorf("docker POST %s: %s (HTTP %d)", path, bytes.TrimSpace(msg), resp.StatusCode)
	}
	return conn, nil
}

// demux splits a stream of Docker's into stdout and stderr. Without a TTY it
// comes in frames: a header of 8 bytes (stream, 0, 0, 0, size), then the data.
func demux(r io.Reader, stdout, stderr io.Writer) error {
	header := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, header); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		w := stdout
		if header[0] == 2 {
			w = stderr
		}
		if _, err := io.CopyN(w, r, int64(binary.BigEndian.Uint32(header[4:]))); err != nil {
			return err
		}
	}
}

// meter calls over once more than left bytes went through it. It drops
// nothing: the end of the output is on its way by then.
type meter struct {
	mu   sync.Mutex
	left int64
	over func()
}

func (m *meter) Write(p []byte) (int, error) {
	m.mu.Lock()
	m.left -= int64(len(p))
	over := m.left < 0
	m.mu.Unlock()
	if over {
		m.over()
		return 0, errTooMuch
	}
	return len(p), nil
}

var errTooMuch = errors.New("too much data")

// limitedReader is io.LimitReader with an error of its own at the end.
type limitedReader struct {
	r    io.Reader
	left int64
}

func (l *limitedReader) Read(p []byte) (int, error) {
	if l.left <= 0 {
		return 0, errTooMuch
	}
	n, err := l.r.Read(p[:min(int64(len(p)), l.left)])
	l.left -= int64(n)
	return n, err
}

// capped passes on the first left bytes, and drops the rest.
type capped struct {
	w    io.Writer
	left int
}

func (c *capped) Write(p []byte) (int, error) {
	n := min(len(p), c.left)
	c.left -= n
	if _, err := c.w.Write(p[:n]); err != nil {
		return 0, err
	}
	return len(p), nil
}
