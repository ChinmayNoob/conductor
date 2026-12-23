// Package worker executes tasks dispatched by the coordinator and reports
// their results back.
package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var (
	errCancelled = errors.New("task cancelled")
	errShutdown  = errors.New("worker shutting down")
)

const (
	heartbeatInterval = 10 * time.Second
	// How long a worker keeps trying to report a result while no coordinator
	// can take it. Giving up means running the task again.
	reportTimeout = time.Hour
)

// Label keys a worker sets automatically to advertise the task types it can
// run. Tasks require the label for their type.
const (
	LabelShell     = "type.shell"
	LabelHTTP      = "type.http"
	LabelContainer = "type.container"
	LabelK8s       = "type.k8s"
)

type Server struct {
	grpcapi.UnimplementedWorkerServiceServer

	id          uint32
	address     string
	slots       int
	labels      map[string]string
	exclusive   []string
	maxOutput   int
	env         []string     // base environment for tasks
	docker      *docker      // nil if containers aren't available
	sandbox     *sandbox     // nil if sandboxes aren't available
	kube        *kube        // nil if Kubernetes tasks aren't enabled
	llm         llm.Provider // nil if no language model is configured
	llmPrices   llm.Prices
	execute     Executor
	program     ProgramExecutor
	coordinator grpcapi.CoordinatorServiceClient
	log         *slog.Logger

	// tasksCtx is the parent of every task's context; cancelling it kills all
	// running tasks when a graceful shutdown runs out of time.
	tasksCtx  context.Context
	killTasks context.CancelCauseFunc

	mu      sync.Mutex
	running map[string]*runningTask
	// reporting holds finished attempts whose result the coordinator hasn't
	// acknowledged yet. They take no slot, but aren't lost.
	reporting map[heldTask]bool
	draining  bool
	// lastHeartbeat is when a coordinator last acknowledged a heartbeat.
	lastHeartbeat time.Time
	wg            sync.WaitGroup
}

type Options struct {
	ID      uint32
	Address string            // host:port the coordinator dials
	Slots   int               // tasks run concurrently
	Labels  map[string]string // user labels, e.g. region=eu
	// Exclusive names labels a task must require to run here, making this a
	// dedicated worker (e.g. pool=gpu takes only tasks that ask for it).
	Exclusive []string
	MaxOutput int // bytes of output kept per task
	// PassEnv names worker environment variables that tasks may see. Nothing
	// else from the worker's environment is passed on.
	PassEnv []string
	// DockerSocket enables the container executor if the daemon answers.
	DockerSocket string
	// Sandbox is how sandbox tasks run, with the same daemon.
	Sandbox SandboxOptions
	// Kube enables Kubernetes tasks, if the worker runs in a cluster.
	Kube *KubeOptions
	// Types limits the task types the worker runs (shell, http, container,
	// k8s, sandbox, llm, mcp); empty means every type it can. A worker holding
	// Kubernetes credentials should run only k8s tasks: shell tasks run as the
	// worker's user and could read them.
	Types []string
	// LLM enables llm tasks; nil disables them. Prices turn token usage
	// into cost.
	LLM         llm.Provider
	LLMPrices   llm.Prices
	Coordinator grpcapi.CoordinatorServiceClient
	// Execute, if set, runs every task in place of the worker's own executors.
	Execute Executor
	// ExecuteProgram, if set along with it, runs the programs of sandbox tasks.
	ExecuteProgram ProgramExecutor
	// Log is where the worker logs; nil is the default logger.
	Log *slog.Logger
}

// Executor runs a task and returns its output and named outputs.
type Executor func(ctx context.Context, task *grpcapi.TaskRequest) (output string, outputs map[string]string, err error)

// ProgramExecutor runs the program of a sandbox task and returns what it did
// and the files it left. An error means that it didn't get to run.
type ProgramExecutor func(ctx context.Context, task *grpcapi.TaskRequest) (*workflow.SandboxResult, []*grpcapi.File, error)

func NewServer(opts Options) *Server {
	ctx, kill := context.WithCancelCause(context.Background())
	s := &Server{
		id:          opts.ID,
		address:     opts.Address,
		slots:       max(opts.Slots, 1),
		exclusive:   opts.Exclusive,
		maxOutput:   opts.MaxOutput,
		env:         baseEnv(opts.PassEnv),
		coordinator: opts.Coordinator,
		execute:     opts.Execute,
		program:     opts.ExecuteProgram,
		log:         cmp.Or(opts.Log, slog.Default()),
		tasksCtx:    ctx,
		killTasks:   kill,
		running:     make(map[string]*runningTask),
		reporting:   make(map[heldTask]bool),
		llm:         opts.LLM,
		llmPrices:   opts.LLMPrices,
	}

	s.labels = maps.Clone(opts.Labels)
	if s.labels == nil {
		s.labels = make(map[string]string)
	}
	runs := func(typ string) bool { return len(opts.Types) == 0 || slices.Contains(opts.Types, typ) }
	if runs("shell") {
		s.labels[LabelShell] = "true"
	}
	if runs("http") {
		s.labels[LabelHTTP] = "true"
	}
	if runs("mcp") {
		s.labels[LabelMCP] = "true"
	}
	if !runs("llm") {
		s.llm = nil
	}
	if s.llm != nil {
		s.labels[LabelLLM] = "true"
	}
	if opts.DockerSocket != "" && runs("container") {
		d := newDocker(opts.DockerSocket)
		if err := d.Ping(context.Background()); err != nil {
			s.log.Info("Container tasks disabled: Docker is not reachable", "socket", opts.DockerSocket, "error", err)
		} else {
			s.docker = d
			s.labels[LabelContainer] = "true"
		}
	}
	if opts.DockerSocket != "" && runs("sandbox") {
		d := newDocker(opts.DockerSocket)
		err := d.Ping(context.Background())
		if err != nil {
			s.log.Info("Sandbox tasks disabled: Docker is not reachable", "socket", opts.DockerSocket, "error", err)
		}
		// A worker meant for sandboxes takes them all the same, and fails them
		// with the reason. Otherwise they would wait, and nobody knew why.
		if err == nil || slices.Contains(opts.Types, "sandbox") {
			s.sandbox = &sandbox{docker: d, opts: opts.Sandbox}
			s.sandbox.opts.Image = cmp.Or(opts.Sandbox.Image, DefaultSandboxImage)
			s.labels[LabelSandbox] = "true"
		}
	}
	if opts.Kube != nil && runs("k8s") {
		if k, err := inClusterKube(*opts.Kube); err != nil {
			s.log.Warn("Kubernetes tasks disabled", "error", err)
		} else {
			s.kube = k
			s.labels[LabelK8s] = "true"
			s.log.Info("Kubernetes tasks enabled", "namespace", k.namespace, "service_account", k.opts.ServiceAccount)
		}
	}
	return s
}

// Labels returns the labels the worker advertises.
func (s *Server) Labels() map[string]string { return maps.Clone(s.labels) }

// ID derives a worker ID from the host name and advertised address, so
// replicas of the same service get distinct IDs without configuration. The
// host name matters on Kubernetes, which reuses pod IPs: a new pod must not
// inherit a dead pod's identity (and with it, the tasks it was running).
func ID(hostname, address string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(hostname + "/" + address))
	return max(h.Sum32(), 1)
}

// LocalIP returns the IP this machine uses to reach the coordinator. Replicas
// share one service name, so each advertises its own IP instead.
func LocalIP(coordinatorAddr string) string {
	// Dialing UDP sends nothing; it only picks the outgoing interface.
	conn, err := net.Dial("udp", coordinatorAddr)
	if err != nil {
		slog.Warn("Could not determine local IP, using localhost", "error", err)
		return "localhost"
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).IP.String()
}

func (s *Server) SubmitTask(rpcCtx context.Context, req *grpcapi.TaskRequest) (*grpcapi.TaskResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	reject := func(msg string) (*grpcapi.TaskResponse, error) {
		return &grpcapi.TaskResponse{TaskId: req.TaskId, Message: msg}, nil
	}
	switch {
	case s.draining:
		return reject("worker is draining")
	case len(s.running) >= s.slots:
		return reject("no free slot")
	case s.running[req.TaskId] != nil:
		return reject("task is already running here")
	case s.labels["type."+taskType(req.Type)] != "true":
		// It runs exactly the types it advertises.
		return reject(taskType(req.Type) + " tasks are not available on this worker")
	}

	ctx, cancel := context.WithCancelCause(s.tasksCtx)
	s.running[req.TaskId] = &runningTask{cancel: cancel, attempt: req.Attempt, out: newCappedBuffer(s.maxOutput)}
	s.wg.Add(1)
	// The task outlives this call; keep its trace.
	go s.run(trace.ContextWithSpanContext(ctx, trace.SpanContextFromContext(rpcCtx)), req)

	return &grpcapi.TaskResponse{TaskId: req.TaskId, Message: "accepted", Success: true}, nil
}

func (s *Server) CancelTask(_ context.Context, req *grpcapi.CancelTaskRequest) (*grpcapi.CancelTaskResponse, error) {
	s.mu.Lock()
	rt, ok := s.running[req.TaskId]
	ok = ok && (req.Attempt == 0 || req.Attempt == rt.attempt)
	s.mu.Unlock()
	if ok {
		s.log.Info("Cancelling task", "task_id", req.TaskId)
		rt.cancel(errCancelled)
	}
	return &grpcapi.CancelTaskResponse{Cancelled: ok}, nil
}

// heldTask identifies an attempt this worker runs or is reporting.
type heldTask struct {
	id      string
	attempt int32
}

// runningTask is a task this worker is running.
type runningTask struct {
	cancel  context.CancelCauseFunc
	attempt int32
	out     *cappedBuffer // readable while it runs
}

// GetTaskOutput returns a running task's output so far. Shell, sandbox and
// Kubernetes tasks produce output while running, and language models answer
// word by word; the others report their output when they finish.
func (s *Server) GetTaskOutput(_ context.Context, req *grpcapi.TaskOutputRequest) (*grpcapi.TaskOutputResponse, error) {
	s.mu.Lock()
	rt, ok := s.running[req.TaskId]
	s.mu.Unlock()
	if !ok || rt.attempt != req.Attempt {
		return &grpcapi.TaskOutputResponse{Running: false, NextOffset: req.Offset}, nil
	}
	data, next := rt.out.ReadFrom(req.Offset)
	return &grpcapi.TaskOutputResponse{Running: true, Data: data, NextOffset: next}, nil
}

func (s *Server) run(ctx context.Context, task *grpcapi.TaskRequest) {
	defer s.wg.Done()
	// Free the slot before reporting the result: the coordinator counts the
	// slot free as soon as the report arrives and may send the next task
	// right away. Heartbeats list the attempt until it has been reported.
	held := heldTask{task.TaskId, task.Attempt}
	release := func() {
		s.mu.Lock()
		delete(s.running, task.TaskId)
		s.reporting[held] = true
		s.mu.Unlock()
	}
	defer func() {
		s.mu.Lock()
		delete(s.reporting, held)
		s.mu.Unlock()
	}()

	ctx, span := tracing.Start(ctx, "run "+taskType(task.Type), trace.WithAttributes(
		attribute.String("conductor.task_id", task.TaskId), attribute.Int("conductor.attempt", int(task.Attempt))))
	defer span.End()

	log := s.log.With("task_id", task.TaskId, "type", task.Type, "attempt", task.Attempt)
	// No STARTED report: the coordinator records the start when this worker
	// accepts the task, which keeps a round trip off every task's path.
	log.Info("Task started")

	timeout := time.Duration(task.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	env := maps.Clone(task.Env)
	if env == nil {
		env = make(map[string]string)
	}
	env["CONDUCTOR_TASK_ID"] = task.TaskId
	// A unique number per dispatch. (To de-duplicate side effects, the task's
	// ID is the key: it stays the same when the task runs again.)
	env["CONDUCTOR_ATTEMPT"] = strconv.Itoa(int(task.Attempt))
	env["CONDUCTOR_RETRY"] = strconv.Itoa(int(task.RetryCount))
	// User code can continue the trace (W3C Trace Context).
	if tp := tracing.TraceParent(ctx); tp != "" {
		env["TRACEPARENT"] = tp
	}

	start := time.Now()
	var (
		res result
		err error
	)
	if s.execute != nil {
		taskCtx, cancel := context.WithTimeout(ctx, timeout)
		if s.program != nil && task.Type == workflow.TypeSandbox {
			var did *workflow.SandboxResult
			var files []*grpcapi.File
			if did, files, err = s.program(taskCtx, task); err == nil {
				res, err = programResult(task.TaskId, did, files)
				res.output = did.Stdout + did.Stderr
			}
		} else {
			res.output, res.outputs, err = s.execute(taskCtx, task)
		}
		cancel()
	} else {
		res, err = s.executeTask(ctx, task, env, timeout)
	}

	report := &grpcapi.UpdateTaskStatusRequest{
		TaskId: task.TaskId, Attempt: task.Attempt, Status: grpcapi.TaskStatus_COMPLETE,
		Output: res.output, Outputs: res.outputs, LlmUsage: res.usage,
	}
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		retryAfter, isPermanent := retryAdvice(err)
		log.Warn("Task failed", "error", err, "duration", time.Since(start), "permanent", isPermanent, "retry_after", retryAfter)
		metrics.WorkerTaskDuration.WithLabelValues(taskType(task.Type), "failed").Observe(time.Since(start).Seconds())
		span.SetStatus(codes.Error, err.Error())
		if res.sandbox != nil && context.Cause(ctx) != nil {
			res.sandbox = nil // what the program did was cut short
		}
		report.Status, report.ErrorMessage, report.Outputs = grpcapi.TaskStatus_FAILED, err.Error(), nil
		report.RetryAfterSeconds, report.Permanent = int32(retryAfter.Round(time.Second)/time.Second), isPermanent
		if retryAfter > 0 && report.RetryAfterSeconds == 0 {
			report.RetryAfterSeconds = 1
		}
	} else {
		log.Info("Task completed", "duration", time.Since(start))
		metrics.WorkerTaskDuration.WithLabelValues(taskType(task.Type), "completed").Observe(time.Since(start).Seconds())
	}
	// Tasks may print anything; the report must be text that gRPC can send
	// and Postgres can store.
	report.Output, report.ErrorMessage = text.Clean(report.Output), text.Clean(report.ErrorMessage)
	report.Outputs = text.CleanMap(report.Outputs)
	if res.sandbox != nil {
		if err := res.sandbox.addTo(report); err != nil {
			log.Error("Failed to report what a sandbox did", "error", err)
		}
	}
	release()
	s.report(ctx, report)
}

// executeTask runs a task with the executor for its type.
func (s *Server) executeTask(ctx context.Context, task *grpcapi.TaskRequest, env map[string]string, timeout time.Duration) (res result, err error) {
	switch task.Type {
	case "", "shell":
		res.output, res.outputs, err = runShell(ctx, task.Data, taskEnv(s.env, env), timeout, s.outputOf(task.TaskId))
	case "http":
		res.output, res.outputs, err = runHTTP(ctx, task.SpecJson, timeout, s.maxOutput)
	case "container":
		res.output, err = s.docker.run(ctx, task.TaskId, task.SpecJson, taskEnv(nil, env), timeout, s.maxOutput)
	case "k8s":
		res.output, res.outputs, err = s.kube.run(ctx, task.TaskId, task.Attempt, task.SpecJson, env, timeout, s.outputOf(task.TaskId))
	case "llm":
		res, err = s.runLLM(ctx, task.SpecJson, timeout, s.outputOf(task.TaskId))
	case "sandbox":
		// Not env, which has more than the program was given.
		out := s.outputOf(task.TaskId)
		res, err = s.sandbox.run(ctx, task, task.Env, timeout, out)
		res.output = out.String()
	case "mcp":
		res, err = s.runMCP(ctx, task.TaskId, task.SpecJson, taskEnv(s.env, env), timeout)
	default:
		err = fmt.Errorf("unknown task type %q", task.Type)
	}
	return res, err
}

func (s *Server) report(ctx context.Context, req *grpcapi.UpdateTaskStatusRequest) {
	taskID, status := req.TaskId, req.Status
	// Results must be reported even if the task was cancelled or the worker
	// is shutting down, so keep only ctx's trace. The call retries through
	// failovers and database outages; Drain bounds it during a shutdown.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportTimeout)
	defer cancel()

	resp, err := s.coordinator.UpdateTaskStatus(ctx, req)
	if err != nil {
		s.log.Error("Failed to report task status", "task_id", taskID, "status", status, "error", err)
		metrics.WorkerReportFailures.Inc()
		return
	}
	if resp.ShouldRetry {
		s.log.Info("Coordinator will retry task", "task_id", taskID)
	}
}

// RunHeartbeats sends heartbeats, and does other periodic housekeeping,
// until ctx is cancelled.
func (s *Server) RunHeartbeats(ctx context.Context) {
	if s.kube != nil {
		// Before the first heartbeat, nothing can have been dispatched
		// here: any pod this worker's pod started is from before a restart.
		s.kube.deleteOwnLeftovers(ctx)
		go s.kube.sweepOrphans(ctx, k8sOrphanAge)
	}
	if s.sandbox != nil {
		go s.sweepSandboxes(ctx)
	}
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	s.sendHeartbeat(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sendHeartbeat(ctx)
		}
	}
}

// sweepSandboxes removes the sandboxes of any worker on this Docker that
// outlived their task, now and then once a minute.
func (s *Server) sweepSandboxes(ctx context.Context) {
	for {
		sweepCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		n, err := s.sandbox.sweep(sweepCtx)
		cancel()
		if err != nil && ctx.Err() == nil {
			s.log.Warn("Failed to look for leftover sandboxes", "error", err)
		} else if n > 0 {
			s.log.Info("Removed leftover sandboxes", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Minute):
		}
	}
}

func taskType(t string) string {
	if t == "" {
		return "shell"
	}
	return t
}

// outputOf returns the live output buffer of a running task.
func (s *Server) outputOf(taskID string) *cappedBuffer {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rt, ok := s.running[taskID]; ok {
		return rt.out
	}
	return newCappedBuffer(s.maxOutput)
}

// Collector reports this worker's slots and running tasks when scraped.
func (s *Server) Collector() prometheus.Collector { return workerCollector{s} }

type workerCollector struct{ s *Server }

var (
	workerSlotsDesc   = prometheus.NewDesc("conductor_worker_slots", "Tasks this worker can run at once.", nil, nil)
	workerRunningDesc = prometheus.NewDesc("conductor_worker_tasks_running", "Tasks running on this worker.", nil, nil)
)

func (c workerCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- workerSlotsDesc
	ch <- workerRunningDesc
}

func (c workerCollector) Collect(ch chan<- prometheus.Metric) {
	c.s.mu.Lock()
	running := len(c.s.running)
	c.s.mu.Unlock()
	ch <- prometheus.MustNewConstMetric(workerSlotsDesc, prometheus.GaugeValue, float64(c.s.slots))
	ch <- prometheus.MustNewConstMetric(workerRunningDesc, prometheus.GaugeValue, float64(running))
}

func (s *Server) sendHeartbeat(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	s.mu.Lock()
	draining, running := s.draining, len(s.running)
	held := make([]*grpcapi.HeldTask, 0, running+len(s.reporting))
	for id, rt := range s.running {
		held = append(held, &grpcapi.HeldTask{TaskId: id, Attempt: rt.attempt})
	}
	for h := range s.reporting {
		held = append(held, &grpcapi.HeldTask{TaskId: h.id, Attempt: h.attempt})
	}
	s.mu.Unlock()

	slices.SortFunc(held, func(a, b *grpcapi.HeldTask) int {
		return cmp.Or(strings.Compare(a.TaskId, b.TaskId), cmp.Compare(a.Attempt, b.Attempt))
	})

	_, err := s.coordinator.SendHeartbeat(ctx, &grpcapi.HeartbeatRequest{
		WorkerId:        s.id,
		Address:         s.address,
		Draining:        draining,
		Slots:           int32(s.slots),
		Running:         int32(running),
		Labels:          s.labels,
		ExclusiveLabels: s.exclusive,
		Tasks:           held,
		ListsTasks:      true,
	})
	if err != nil {
		s.log.Warn("Heartbeat failed", "error", err)
		return
	}
	s.mu.Lock()
	s.lastHeartbeat = time.Now()
	s.mu.Unlock()
}

// Ready reports whether the worker can take tasks: it is not draining, and a
// coordinator acknowledged one of its last two heartbeats.
func (s *Server) Ready(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.draining:
		return errors.New("draining")
	case s.lastHeartbeat.IsZero():
		return errors.New("not registered with a coordinator yet")
	case time.Since(s.lastHeartbeat) > 2*heartbeatInterval+5*time.Second:
		return fmt.Errorf("no heartbeat acknowledged for %v", time.Since(s.lastHeartbeat).Round(time.Second))
	}
	return nil
}

// Drain stops accepting tasks and waits for running ones to finish. If ctx
// ends first, the remaining tasks are killed and reported as failed so the
// coordinator retries them elsewhere.
func (s *Server) Drain(ctx context.Context) {
	s.mu.Lock()
	s.draining = true
	n := len(s.running)
	s.mu.Unlock()

	s.log.Info("Draining", "running_tasks", n)
	// Tell the coordinator right away instead of at the next heartbeat.
	s.sendHeartbeat(context.Background())

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.log.Info("All tasks finished")
	case <-ctx.Done():
		s.log.Warn("Shutdown timeout reached, killing remaining tasks")
		s.killTasks(errShutdown)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			s.log.Error("Tasks did not exit after being killed")
		}
	}
}

func (s *Server) String() string {
	return fmt.Sprintf("worker %d (%s)", s.id, s.address)
}
