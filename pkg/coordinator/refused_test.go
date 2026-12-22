package coordinator

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

// startRun stores a definition and starts a run of it.
func startRun(t *testing.T, s *Server, yaml string) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	def, err := workflow.Parse([]byte(yaml))
	check(t, err)
	spec, err := json.Marshal(def)
	check(t, err)
	_, _, err = s.db.SaveDefinition(ctx, "default", def.Name, spec)
	check(t, err)
	r, err := s.SubmitWorkflow(ctx, &grpcapi.WorkflowRequest{Name: def.Name})
	check(t, err)
	return uuid.MustParse(r.WorkflowId)
}

func stepsOf(t *testing.T, s *Server, run uuid.UUID) map[string]*db.StepState {
	t.Helper()
	states, err := s.db.GetStepStates(context.Background(), run)
	check(t, err)
	m := make(map[string]*db.StepState)
	for _, st := range states {
		m[st.Name] = st
	}
	return m
}

func wantRun(t *testing.T, s *Server, run uuid.UUID, status db.WorkflowStatus) {
	t.Helper()
	wf, err := s.db.GetWorkflow(context.Background(), run)
	check(t, err)
	if wf.Status != status {
		t.Fatalf("run is %s (%s), want %s", wf.Status, wf.ErrorMessage, status)
	}
}

// Over 80 bytes, with no character boundary at 60 or 80.
const longPrompt = "- 売上データを要約し、重要な変化を三つ挙げて、それぞれの原因と対策を簡潔に説明してください。"

func TestStepsWithLongNonASCIIPromptsStart(t *testing.T) {
	for name, step := range map[string]string{
		"llm":   `{name: a, type: llm, llm: {prompt: "` + longPrompt + `"}}`,
		"agent": `{name: a, type: agent, agent: {prompt: "` + longPrompt + `", tools: [{name: x, run: "true"}]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			s := newLeader(t)
			run := startRun(t, s, "name: jp\nsteps:\n  - "+step+"\n")
			if st := stepsOf(t, s, run)["a"].Status; st != workflow.StepRunning {
				t.Fatalf("step is %s, want RUNNING", st)
			}
		})
	}
}

func TestStepThatCannotBeStoredFailsItsRun(t *testing.T) {
	s := newLeader(t)
	// The timeout is a valid duration but too large for its column.
	run := startRun(t, s, `
name: refused
steps:
  - {name: ok, run: "true", compensate: "true"}
  - {name: bad, run: "true", timeout: 1000000h}
`)
	wantRun(t, s, run, db.WorkflowFailed)
	if st := stepsOf(t, s, run)["bad"].Status; st != workflow.StepFailed {
		t.Fatalf("step is %s, want FAILED", st)
	}
}

func TestBadScheduleDoesNotStopOthers(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	execSQL(t, s, `ALTER TABLE tasks ADD CHECK (data <> 'bad')`)
	for name, target := range map[string]string{
		"bad":  `{"task": {"command": "bad"}}`,
		"good": `{"task": {"command": "true"}}`,
	} {
		_, err := s.db.CreateSchedule(ctx, db.Schedule{Namespace: "default", Name: name, Cron: "* * * * *", Timezone: "UTC",
			MisfirePolicy: "skip", Target: json.RawMessage(target), Enabled: true, NextRunAt: time.Now().Add(-5 * time.Second)})
		check(t, err)
	}
	s.fireDueSchedules(ctx)
	good, err := s.db.GetSchedule(ctx, "default", "good")
	check(t, err)
	bad, err := s.db.GetSchedule(ctx, "default", "bad")
	check(t, err)
	if good.LastRunID == nil {
		t.Error("the good schedule did not fire")
	}
	if bad.LastError == "" || !bad.NextRunAt.After(time.Now()) {
		t.Errorf("the bad schedule should record its error and move on: %+v", bad)
	}
}
