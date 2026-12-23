package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

// sandboxRun is what a worker reports about a program that ran, next to the
// task's status.
type sandboxRun struct {
	result json.RawMessage
	files  []db.File
}

// sandboxRunOf reads it from a report, or returns nil if no program ran. A
// file whose name could do harm further on never gets here from a worker of
// this version; one that does is left out.
func (s *Server) sandboxRunOf(req *grpcapi.UpdateTaskStatusRequest) *sandboxRun {
	if len(req.SandboxJson) == 0 {
		return nil
	}
	run := &sandboxRun{result: req.SandboxJson}
	seen := make(map[string]bool)
	for _, f := range req.Files {
		if err := workflow.CheckFilePath(f.Path); err != nil || seen[f.Path] {
			s.log.Warn("Dropping a file a worker reported", "task_id", req.TaskId, "error", err)
			continue
		}
		seen[f.Path] = true
		run.files = append(run.files, db.File{Path: f.Path, Content: f.Content})
	}
	return run
}

// completeSandbox stores the result of an attempt that ran a program. It
// doesn't go through the writer: the task must not count as done without the
// program's result and files, nor may those be kept for another attempt.
func (s *Server) completeSandbox(ctx context.Context, report db.CompleteReport, run *sandboxRun) (r db.TaskResult, err error) {
	err = s.fenced(ctx, func(tx *db.DB) error {
		done, err := tx.MarkTasksCompleted(ctx, []db.CompleteReport{report})
		if err != nil {
			return err
		}
		if r = done[0]; !r.Updated {
			return nil
		}
		return tx.SaveSandboxRun(ctx, report.ID, report.Attempt, run.result, run.files)
	})
	return r, err
}

// noFilesError says why the files a sandbox is to start with can't be had.
type noFilesError string

func (e noFilesError) Error() string { return string(e) }

// filesFor loads what a sandbox task's files_from refers to.
func (s *Server) filesFor(ctx context.Context, t *db.Task) ([]*grpcapi.File, error) {
	if t.Type != workflow.TypeSandbox {
		return nil, nil
	}
	var spec struct {
		FilesFrom string `json:"files_from"`
	}
	if json.Unmarshal(t.Spec, &spec) != nil || spec.FilesFrom == "" {
		return nil, nil
	}
	missing := func(why string) error {
		return noFilesError(fmt.Sprintf("files_from: task %s %s", text.Truncate(spec.FilesFrom, 80, "…"), why))
	}
	id, err := uuid.Parse(spec.FilesFrom)
	if err != nil {
		return nil, missing("is not a task's ID")
	}
	from, err := s.db.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if from == nil || from.Namespace != t.Namespace {
		return nil, missing("does not exist")
	}
	run, err := s.db.GetSandboxRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if run == nil || !from.Status.Terminal() || !readSandbox(run).Ended() {
		return nil, missing("has no files: its program has not ended by itself")
	}
	files, err := s.db.SandboxFiles(ctx, id)
	if err != nil {
		return nil, err
	}
	out := make([]*grpcapi.File, len(files))
	for i, f := range files {
		out[i] = &grpcapi.File{Path: f.Path, Content: f.Content}
	}
	return out, nil
}

// readSandbox reads a stored result. It returns nil if there is none.
func readSandbox(run *db.SandboxRun) *workflow.SandboxResult {
	if run == nil {
		return nil
	}
	r := &workflow.SandboxResult{}
	if err := json.Unmarshal(run.Result, r); err != nil {
		return nil
	}
	return r
}

// --- run_code, the tool of an agent ---

var runCodeParameters = json.RawMessage(`{"type":"object","properties":{` +
	`"code":{"type":"string","description":"The whole program."},` +
	`"language":{"type":"string","enum":["python","shell"],"description":"python unless given."}},"required":["code"]}`)

// runCodeTool describes the tool to the model.
func runCodeTool(spec *workflow.SandboxSpec) llm.Tool {
	l, _ := spec.Limits()
	return llm.Tool{Name: workflow.RunCodeTool, Parameters: runCodeParameters, Description: fmt.Sprintf(
		"Runs a program in a sandbox and returns what it printed, its exit status and the files it left. Print what you want to know. "+
			"It starts in its working directory; files left there are still there in the next call, but variables, processes and files elsewhere are not. "+
			"There is no network, and nothing can be installed. Limits: %d s, %d MB of memory, %d KB of output, %d files of %d MB together.",
		l.TimeoutSeconds, l.MemoryBytes>>20, l.OutputBytes>>10, workflow.MaxSandboxFiles, workflow.MaxSandboxFileBytes>>20)}
}

// readCode turns the arguments of a run_code call into a sandbox. The error
// is meant for the model.
func readCode(spec *workflow.SandboxSpec, arguments string) (*workflow.SandboxSpec, error) {
	var args struct {
		Code     string `json:"code"`
		Language string `json:"language"`
	}
	if err := json.Unmarshal([]byte(arguments), &args); err != nil {
		return nil, fmt.Errorf("the arguments must be a JSON object with the program as 'code'")
	}
	s := *spec
	s.Code, s.Language = args.Code, strings.ToLower(args.Language)
	if err := workflow.ValidateSandbox(&s); err != nil {
		return nil, err
	}
	return &s, nil
}

// agentRunCode creates the task for a run_code call. Its files are those the
// previous call left, wherever that ran; the first call gets those of the
// definition.
func agentRunCode(ctx context.Context, tx *db.DB, wf *db.Workflow, run *db.AgentRun, st *agentState, call llm.ToolCall, workspace string) error {
	spec, err := readCode(st.Agent.RunCode, call.Arguments)
	if err != nil {
		return err // taskTool has checked it
	}
	if workspace != "" {
		spec.Files, spec.FilesFrom = nil, workspace
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	n := agentTask(wf, run, st, workflow.TypeSandbox, db.AgentRoleTool, call.ID, st.Labels, spec.TaskTimeout())
	n.Spec, n.Data = raw, workflow.SandboxSummary(spec)
	_, _, err = tx.CreateTask(ctx, n)
	return err
}

// workspaceAfter returns the task that has the files of an agent's workspace
// once a run_code call has ended. The files of a program that was stopped may
// be half written, so the ones from before it stay.
func workspaceAfter(before string, t *db.Task, r *workflow.SandboxResult) string {
	if r.Ended() {
		return t.ID.String()
	}
	return before
}

// runCodeResult is what the model is told about a program that ran.
func runCodeResult(r *workflow.SandboxResult, output string) string {
	var b strings.Builder
	switch r.Stopped {
	case "":
		fmt.Fprintf(&b, "exit status %d\n", r.ExitCode)
	case workflow.StoppedTimeout:
		b.WriteString("the program was stopped: it ran too long\n")
	case workflow.StoppedMemory:
		b.WriteString("the program was stopped: it used too much memory\n")
	case workflow.StoppedOutput:
		b.WriteString("the program was stopped: it printed too much\n")
	}
	if !r.Ended() {
		b.WriteString("the files are as they were before it\n")
	}
	if len(r.Files) > 0 {
		names := make([]string, len(r.Files))
		for i, f := range r.Files {
			names[i] = fmt.Sprintf("%s (%d bytes)", f.Path, f.Size)
		}
		fmt.Fprintf(&b, "files: %s\n", strings.Join(names, ", "))
	}
	for _, f := range r.NotKept[:min(len(r.NotKept), 10)] {
		fmt.Fprintf(&b, "not kept: %s: %s\n", f.Path, f.Why)
	}
	if output == "" {
		b.WriteString("it printed nothing")
	} else {
		b.WriteString("output:\n" + output)
	}
	return b.String()
}
