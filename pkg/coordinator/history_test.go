package coordinator

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/history"
	"github.com/google/uuid"
)

// checkHistories replays the history of every run in a server's database and
// compares the end with what the tables say. newLeader does this after each
// test, so everything the tests of this package put a run through also tests
// that nothing about it goes unrecorded.
func checkHistories(t testing.TB, s *Server) {
	t.Helper()
	conn, err := sql.Open("postgres", dsnOf(s))
	check(t, err)
	defer conn.Close()
	rows, err := conn.Query(`SELECT id FROM workflows`)
	check(t, err)
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		check(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	check(t, rows.Err())
	for _, id := range ids {
		if diff := historyDiff(t, s, id); diff != "" {
			t.Errorf("the history of run %s doesn't end where the run is:\n%s", id, diff)
		}
	}
}

func historyDiff(t testing.TB, s *Server, id uuid.UUID) string {
	t.Helper()
	ctx := context.Background()
	entries, err := s.db.HistoryUntil(ctx, id, math.MaxInt64)
	check(t, err)
	run := history.Replay(entries)
	if run == nil {
		return "it has none"
	}
	for i, e := range entries {
		if e.Event != "step.completed" {
			continue
		}
		counts := history.Replay(entries[:i+1]).Steps[e.Step].ItemCounts()
		if counts["PENDING"]+counts["RUNNING"] > 0 {
			return fmt.Sprintf("at #%d step %s is completed with items %v", e.Seq, e.Step, counts)
		}
	}
	wf, err := s.db.GetWorkflow(ctx, id)
	check(t, err)
	states, err := s.db.GetStepStates(ctx, id)
	check(t, err)
	counts, err := s.db.CountItems(ctx, id)
	check(t, err)

	replayed := []string{fmt.Sprintf("run %s cancel=%v %q", run.Status, run.CancelRequested, run.Error)}
	stored := []string{fmt.Sprintf("run %s cancel=%v %q", wf.Status, wf.CancelRequested, cut(wf.ErrorMessage))}
	for _, st := range states {
		step := run.Steps[st.Name]
		if step == nil {
			step = &history.Step{Item: history.Item{Status: "PENDING"}}
		}
		replayed = append(replayed, describeReplayed(st.Name, step))
		stored = append(stored, describeStored(st, counts[st.ID]))
	}
	var diff strings.Builder
	for i := range stored {
		if stored[i] != replayed[i] {
			fmt.Fprintf(&diff, "  stored:   %s\n  replayed: %s\n", stored[i], replayed[i])
		}
	}
	return diff.String()
}

func describeStored(st *db.StepState, items map[string]int) string {
	return fmt.Sprintf("%s %s task=%v/%s undo=%v/%s wait=%s by=%q agent=%v/%d/%s/%d items=%v error=%q", st.Name, st.Status,
		st.TaskID, st.TaskStatus, st.CompensationTaskID, st.CompensationStatus, st.WaitKind, st.DecidedBy,
		st.AgentRunID, st.AgentTurn, st.AgentPhase, st.AgentToolCalls, items, cut(st.TaskError))
}

func describeReplayed(name string, s *history.Step) string {
	st := &db.StepState{TaskStatus: s.TaskStatus(), TaskError: s.Error()}
	st.Name, st.Status = name, db.StepStatus(s.Status)
	if s.Task != nil {
		st.TaskID = &s.Task.ID
	}
	if s.Compensation != nil {
		st.CompensationTaskID, st.CompensationStatus = &s.Compensation.ID, s.Compensation.Status
	}
	if s.Wait != nil {
		st.WaitKind, st.DecidedBy = s.Wait.Kind, s.Wait.By
	}
	if a := s.Agent; a != nil {
		st.AgentRunID, st.AgentTurn, st.AgentPhase, st.AgentToolCalls = &a.ID, a.Turn, a.Phase, a.ToolCalls
	}
	return describeStored(st, s.ItemCounts())
}

// cut shortens an error as the triggers do.
func cut(s string) string {
	if r := []rune(s); len(r) > 500 {
		return string(r[:500])
	}
	return s
}
