package coordinator

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// play runs whatever there is to run until nothing is left. Every task
// succeeds, with an output "by" that names its run, but those whose command is
// "fail". It returns the commands that ran, sorted.
func play(t *testing.T, s *Server) []string {
	t.Helper()
	ctx := context.Background()
	var ran []string
	for {
		dispatch(s)
		tasks, err := s.db.ListTasks(ctx, db.TaskFilter{Namespace: "default", Status: db.StatusStarted, Limit: 100})
		check(t, err)
		if len(tasks) == 0 {
			slices.Sort(ran)
			return ran
		}
		for _, task := range tasks {
			ran = append(ran, task.Data)
			req := &grpcapi.UpdateTaskStatusRequest{TaskId: task.ID.String(), Attempt: int32(task.Attempt),
				Status: grpcapi.TaskStatus_COMPLETE, Outputs: map[string]string{"by": task.WorkflowID.String()}}
			if task.Data == "fail" {
				req.Status, req.ErrorMessage, req.Outputs = grpcapi.TaskStatus_FAILED, "exit 1", nil
			}
			_, err := s.UpdateTaskStatus(ctx, req)
			check(t, err)
		}
	}
}

func newPlayer(t *testing.T) *Server {
	t.Helper()
	s := newLeader(t)
	join(s, 1, 100)
	s.workers[2].Draining = true
	return s
}

func fork(s *Server, run uuid.UUID, from string, adjust ...func(*grpcapi.ForkWorkflowRequest)) (uuid.UUID, error) {
	req := &grpcapi.ForkWorkflowRequest{WorkflowId: run.String(), FromStep: from}
	for _, f := range adjust {
		f(req)
	}
	resp, err := s.ForkWorkflow(context.Background(), req)
	if err != nil {
		return uuid.Nil, err
	}
	return uuid.MustParse(resp.WorkflowId), nil
}

func saveVersion(t *testing.T, s *Server, yaml string) int32 {
	t.Helper()
	def, err := workflow.Parse([]byte(yaml))
	check(t, err)
	spec, err := json.Marshal(def)
	check(t, err)
	stored, _, err := s.db.SaveDefinition(context.Background(), "default", def.Name, spec)
	check(t, err)
	return int32(stored.Version)
}

func wantRan(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("ran %v, want %v", got, want)
	}
}

const delivery = `
name: delivery
inputs: {to: {default: home}}
defaults: {retries: 0}
steps:
  - {name: build, run: build}
  - {name: charge, run: charge, compensate: refund, depends_on: [build]}
  - {name: ship, run: fail, depends_on: [charge], env: {TO: "${{ inputs.to }}", CHARGED: "${{ steps.charge.outputs.by }}", BUILT: "${{ steps.build.outputs.by }}"}}
`

// The case it is for: a run failed, its step is fixed, and the run goes on
// from there. What the failure undid is done again.
func TestForkAfterAFailure(t *testing.T) {
	t.Parallel()
	s := newPlayer(t)
	first := startRun(t, s, delivery)
	wantRan(t, play(t, s), "build", "charge", "fail", "refund")
	wantRun(t, s, first, db.WorkflowFailed)

	fixed := saveVersion(t, s, strings.Replace(delivery, "run: fail", "run: ship", 1))
	second, err := fork(s, first, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.Version, r.InputJson = fixed, `{"to": "work"}` })
	check(t, err)
	wantRan(t, play(t, s), "charge", "ship")
	wantRun(t, s, second, db.WorkflowCompleted)

	steps := stepsOf(t, s, second)
	if b := steps["build"]; b.InheritedFrom == nil || *b.InheritedFrom != first || b.TaskID != nil || b.Outputs["by"] != first.String() {
		t.Errorf("build is %+v, want the first run's", b)
	}
	if c := steps["charge"]; c.InheritedFrom != nil || c.Outputs["by"] != second.String() {
		t.Errorf("charge is %+v, want it done again", c)
	}
	task, err := s.db.GetTask(context.Background(), *steps["ship"].TaskID)
	check(t, err)
	if e := task.Env; e["TO"] != "work" || e["BUILT"] != first.String() || e["CHARGED"] != second.String() {
		t.Errorf("ship got %v", e)
	}

	wf, err := s.db.GetWorkflow(context.Background(), second)
	check(t, err)
	if wf.ForkedFrom == nil || *wf.ForkedFrom != first || wf.ForkedAt != "ship" || *wf.DefinitionVersion != int(fixed) {
		t.Errorf("the fork says it is from %v at %q, version %d", wf.ForkedFrom, wf.ForkedAt, *wf.DefinitionVersion)
	}
	forks, err := s.db.ListForks(context.Background(), first, 10)
	check(t, err)
	if len(forks) != 1 || forks[0].ID != second || forks[0].Step != "ship" || forks[0].Status != db.WorkflowCompleted {
		t.Errorf("the original's forks are %+v", forks)
	}
	wantRun(t, s, first, db.WorkflowFailed) // it is as it was
}

// What a fork inherited belongs to the run that did it. When the fork fails
// or is cancelled, it undoes only its own work.
func TestFailingForkLeavesTheOriginalsWorkAlone(t *testing.T) {
	t.Parallel()
	s := newPlayer(t)
	first := startRun(t, s, strings.Replace(delivery, "run: fail", "run: ship", 1))
	play(t, s)
	wantRun(t, s, first, db.WorkflowCompleted)

	broken := saveVersion(t, s, strings.Replace(delivery, "depends_on: [charge]", "depends_on: [charge, pack]", 1)+
		"  - {name: pack, run: pack, compensate: unpack}\n")
	second, err := fork(s, first, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.Version = broken })
	check(t, err)
	wantRan(t, play(t, s), "fail", "pack", "unpack")
	wantRun(t, s, second, db.WorkflowFailed)
	if st := stepsOf(t, s, second)["charge"]; st.Status != workflow.StepCompleted || st.CompensationTaskID != nil {
		t.Errorf("charge is %s with compensation %v", st.Status, st.CompensationTaskID)
	}

	third, err := fork(s, first, "ship")
	check(t, err)
	_, err = s.CancelWorkflow(context.Background(), &grpcapi.CancelWorkflowRequest{WorkflowId: third.String()})
	check(t, err)
	wantRan(t, play(t, s))
	wantRun(t, s, third, db.WorkflowCancelled)
}

// The original may be deleted, also while the fork is going. A fork of the
// fork still says whose work it has.
func TestForkOutlivesItsOriginal(t *testing.T) {
	t.Parallel()
	s := newPlayer(t)
	ctx := context.Background()
	first := startRun(t, s, delivery+"  - {name: thanks, run: thanks, depends_on: [ship]}\n")
	play(t, s)
	fixed := saveVersion(t, s, strings.Replace(delivery, "run: fail", "run: ship", 1)+"  - {name: thanks, run: thanks, depends_on: [ship]}\n")
	second, err := fork(s, first, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.Version = fixed })
	check(t, err)

	execSQL(t, s, `UPDATE workflows SET updated_at = updated_at - interval '10 days' WHERE forked_from IS NULL`)
	n, err := s.db.DeleteOldWorkflows(ctx, 24*time.Hour, 10)
	check(t, err)
	if n != 1 {
		t.Fatalf("deleted %d runs, want the original", n)
	}
	play(t, s)
	wantRun(t, s, second, db.WorkflowCompleted)

	third, err := fork(s, second, "thanks")
	check(t, err)
	wantRan(t, play(t, s), "thanks")
	steps := stepsOf(t, s, third)
	if b, c := steps["build"], steps["charge"]; *b.InheritedFrom != first || *c.InheritedFrom != second || b.Outputs["by"] != first.String() {
		t.Errorf("build is from %v and charge from %v", b.InheritedFrom, c.InheritedFrom)
	}
}

// Steps that do something else than run one task hand on their results too:
// decisions, lists, and an agent's answer.
func TestForkInheritsEveryKindOfStep(t *testing.T) {
	t.Parallel()
	s := newPlayer(t)
	ctx := context.Background()
	first := startRun(t, s, `
name: kinds
defaults: {retries: 0}
steps:
  - {name: ask, type: approval, approval: {message: "Go?"}}
  - {name: data, type: signal, signal: {name: data}}
  - {name: each, for_each: [1, 2], run: each, compensate: undo each}
  - {name: think, type: agent, agent: {prompt: hi}}
  - name: use
    run: use
    depends_on: [ask, data, each, think]
    env: {WHO: "${{ steps.ask.outputs.decided_by }}", SIZE: "${{ steps.data.outputs.size }}", ALL: "${{ steps.each.outputs.by }}", SAID: "${{ steps.think.outputs.answer }}"}
`)
	_, err := s.DecideStep(ctx, &grpcapi.DecideStepRequest{WorkflowId: first.String(), Step: "ask", Approve: true, DecidedBy: "ada"})
	check(t, err)
	for range 2 { // the second is kept, and stays behind
		_, err = s.SignalWorkflow(ctx, &grpcapi.SignalRequest{WorkflowId: first.String(), Name: "data", PayloadJson: []byte(`{"size": 5}`)})
		check(t, err)
	}
	// The model's part: there is no worker for it here.
	execSQL(t, s, `UPDATE agent_runs SET status = 'COMPLETED', answer = 'hello'`)
	execSQL(t, s, `UPDATE tasks SET status = 'COMPLETED' WHERE agent_run_id IS NOT NULL`)
	wantRan(t, play(t, s), "each", "each", "use")
	wantRun(t, s, first, db.WorkflowCompleted)

	second, err := fork(s, first, "use")
	check(t, err)
	wantRan(t, play(t, s), "use")
	wantRun(t, s, second, db.WorkflowCompleted)
	before, after := stepsOf(t, s, first), stepsOf(t, s, second)
	envs := make([]map[string]string, 2)
	for i, st := range []*db.StepState{before["use"], after["use"]} {
		task, err := s.db.GetTask(ctx, *st.TaskID)
		check(t, err)
		envs[i] = maps.Clone(task.Env)
		delete(envs[i], "CONDUCTOR_WORKFLOW_ID")
	}
	if !maps.Equal(envs[0], envs[1]) || envs[1]["WHO"] != "ada" || envs[1]["SIZE"] != "5" || envs[1]["SAID"] != "hello" {
		t.Errorf("use got %v, and in the fork %v", envs[0], envs[1])
	}
	if a := after["ask"]; a.DecidedBy != "ada" || a.TaskStatus != "COMPLETED" {
		t.Errorf("the approval is %+v", a)
	}

	// From the waiting steps on, they wait again.
	third, err := fork(s, first, "ask")
	check(t, err)
	if a, d := stepsOf(t, s, third)["ask"], stepsOf(t, s, third)["data"]; a.Status != workflow.StepRunning || a.TaskStatus != "" || d.Status != workflow.StepCompleted {
		t.Errorf("ask is %s (%s), data %s", a.Status, a.TaskStatus, d.Status)
	}
	fourth, err := fork(s, first, "data")
	check(t, err)
	if d := stepsOf(t, s, fourth)["data"]; d.Status != workflow.StepRunning || d.TaskStatus != "" {
		t.Errorf("data is %s (%s): it took a signal sent to the original", d.Status, d.TaskStatus)
	}
}

func TestForkRefusals(t *testing.T) {
	t.Parallel()
	s := newPlayer(t)
	ctx := context.Background()
	run := startRun(t, s, delivery)
	want := func(name string, code codes.Code, text string, run uuid.UUID, from string, adjust ...func(*grpcapi.ForkWorkflowRequest)) {
		t.Helper()
		_, err := fork(s, run, from, adjust...)
		if status.Code(err) != code || !strings.Contains(status.Convert(err).Message(), text) {
			t.Errorf("%s: got %v, want %s with %q", name, err, code, text)
		}
	}
	want("while it runs", codes.FailedPrecondition, "still RUNNING", run, "ship")
	play(t, s)
	want("no such run", codes.NotFound, "not found", uuid.New(), "ship")
	want("no such step", codes.InvalidArgument, `no step "fly"`, run, "fly")
	want("no step at all", codes.InvalidArgument, `no step ""`, run, "")
	want("no such version", codes.NotFound, "no version 9", run, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.Version = 9 })
	want("no such input", codes.InvalidArgument, `unknown input "zip"`, run, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.InputJson = `{"zip": 1}` })
	_, err := s.db.CreateNamespace(ctx, db.Namespace{Name: "other"})
	check(t, err)
	want("another namespace's", codes.NotFound, "not found", run, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.Namespace = "other" })

	// The same key gives the same fork.
	key := func(r *grpcapi.ForkWorkflowRequest) { r.IdempotencyKey = "again" }
	one, err := fork(s, run, "ship", key)
	check(t, err)
	two, err := fork(s, run, "ship", key)
	check(t, err)
	if one != two {
		t.Error("the same key made two forks")
	}
}
