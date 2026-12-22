package coordinator

import (
	"context"
	"fmt"
	"slices"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

// Steps with for_each.
//
// Such a step has a row per item in workflow_step_items instead of a task.
// Each pass of reconcile loads the items of its steps, asks
// workflow.PlanItems what to do with them, and reports how they stand to
// workflow.Reconcile as if they were the step's task.

// fanOut is a for_each step in one pass.
type fanOut struct {
	step  *db.StepState
	items []*db.StepItem
	plan  workflow.ItemsPlan
}

func itemName(step string, index int) string { return fmt.Sprintf("%s[%d]", step, index) }

// loadFanOut loads a started step's items and plans their next move. When
// they are all done, or too many have failed, it stores the step's result.
func loadFanOut(ctx context.Context, tx *db.DB, def *workflow.Definition, st *db.StepState) (*fanOut, error) {
	f := &fanOut{step: st}
	switch string(st.Status) {
	case workflow.StepRunning, workflow.StepCompensating, workflow.StepFailed, workflow.StepCancelled:
	default:
		return f, nil // nothing happens to them now
	}
	var err error
	if f.items, err = tx.GetStepItems(ctx, st.ID, false); err != nil {
		return nil, err
	}
	states := make([]workflow.ItemState, len(f.items))
	for i, it := range f.items {
		states[i] = workflow.ItemState{Status: it.Status, TaskStatus: it.TaskStatus,
			CompensationStatus: it.CompensationStatus, Cancelling: it.CancelRequested}
	}
	f.plan = workflow.PlanItems(string(st.Status), states, def.ParallelItems(st.Name), def.MaxItemFailures(st.Name), def.HasCompensation(st.Name))
	if string(st.Status) != workflow.StepRunning || f.plan.Outcome == "" {
		return f, nil
	}

	full, err := tx.GetStepItems(ctx, st.ID, true)
	if err != nil {
		return nil, err
	}
	results := make([]workflow.ItemResult, len(full))
	for i, it := range full {
		results[i] = workflow.ItemResult{Status: it.Status, Error: it.Error, Outputs: it.Outputs}
		if now, ok := f.plan.Set[i]; ok {
			results[i].Status = now
		}
	}
	if f.plan.Outcome == string(db.StatusCompleted) {
		outputs, err := workflow.CollectOutputs(results)
		if err == nil {
			st.Outputs = outputs
		} else {
			f.plan.Outcome, f.plan.Unsettled, st.TaskError = string(db.StatusFailed), true, err.Error()
		}
	} else {
		st.TaskError = workflow.FailedItems(results)
	}
	return f, tx.SetStepResult(ctx, st.ID, st.Outputs, st.TaskError)
}

// stepState is how the step stands, given its items.
func (f *fanOut) stepState(s workflow.StepState) workflow.StepState {
	switch s.Status {
	case workflow.StepRunning:
		s.TaskStatus, s.Error = f.plan.Outcome, f.step.TaskError
	case workflow.StepCompensating:
		s.CompensationStatus = f.plan.Outcome
	}
	s.Unsettled = f.plan.Unsettled
	return s
}

func (f *fanOut) empty() bool { return f == nil || f.plan.Empty() }

// stopping lists the tasks that were asked to stop and haven't answered.
func (f *fanOut) stopping() []uuid.UUID {
	if f == nil {
		return nil
	}
	var out []uuid.UUID
	for _, it := range f.items {
		if it.CancelRequested && it.Status == workflow.StepRunning && it.TaskID != nil {
			out = append(out, *it.TaskID)
		}
	}
	return out
}

// advanced is what advanceFanOut did.
type advanced struct {
	created       bool // tasks
	compensations int
	kill          []uuid.UUID
	spans         []tracing.Finished
}

// advanceFanOut carries out the plan for a step's items.
func (s *Server) advanceFanOut(ctx context.Context, tx *db.DB, wf *db.Workflow, def *workflow.Definition, exprCtx workflow.Context,
	f *fanOut, refused map[string]error) (advanced, error) {
	var did advanced
	step, plan := f.step, f.plan
	if err := tx.SetItemStatuses(ctx, step.ID, plan.Set); err != nil {
		return did, err
	}

	for _, i := range plan.Cancel {
		it := f.items[i]
		switch {
		case it.AgentRunID != nil:
			kill, ended, err := cancelAgent(ctx, tx, wf, *it.AgentRunID)
			if err != nil {
				return did, err
			}
			did.kill, did.spans = append(did.kill, kill...), append(did.spans, ended...)
		case it.TaskID != nil:
			// One that a worker has may still finish; the next pass sees how
			// it ended.
			if _, err := tx.RequestTaskCancel(ctx, *it.TaskID); err != nil {
				return did, err
			}
		}
	}

	start := plan.Start
	if wf.Status != db.WorkflowRunning {
		start = nil // the run started failing in this very pass
	}
	if len(start)+len(plan.Compensate) == 0 {
		return did, nil
	}
	full, err := tx.GetStepItems(ctx, step.ID, true, slices.Concat(start, plan.Compensate)...)
	if err != nil {
		return did, err
	}
	byIndex := make(map[int]*db.StepItem, len(full))
	for _, it := range full {
		byIndex[it.Index] = it
	}

	for _, i := range start {
		name := itemName(step.Name, i)
		spec, err := def.ItemTask(step.Name, exprCtx, workflow.Item{Index: i, Value: byIndex[i].Value})
		if err == nil {
			err = refused[name]
		}
		if err == nil && spec.Type == workflow.TypeLLM {
			msg, budgetErr := s.llmBudgetError(ctx, tx, wf.Namespace)
			if budgetErr != nil {
				return did, budgetErr
			}
			if msg != "" {
				err = fmt.Errorf("%s", msg)
			}
		}
		if err != nil {
			// It can't be built or stored, so it fails without running.
			s.log.Warn("Cannot start item", "workflow_id", wf.ID, "step", name, "error", err)
			if err := tx.FailItem(ctx, step.ID, i, workflow.StepFailed, err.Error()); err != nil {
				return did, err
			}
			continue
		}
		did.created = true
		if spec.Agent != nil {
			if err := s.startAgent(ctx, tx, wf, step, &i, spec); err != nil {
				return did, stepError{name, err}
			}
			continue
		}
		t, err := s.createStepTask(ctx, tx, wf, spec)
		if err != nil {
			return did, stepError{name, err}
		}
		if err := tx.StartItem(ctx, step.ID, i, t.ID); err != nil {
			return did, err
		}
	}

	for _, i := range plan.Compensate {
		name := itemName(step.Name, i)
		it := byIndex[i]
		spec, err := def.ItemCompensationTask(step.Name, exprCtx, workflow.Item{Index: i, Value: it.Value}, it.Outputs)
		if err == nil {
			err = refused[name]
		}
		if err != nil {
			s.log.Error("Cannot compensate item", "workflow_id", wf.ID, "step", name, "error", err)
			if err := tx.FailItem(ctx, step.ID, i, workflow.StepCompensationFailed, err.Error()); err != nil {
				return did, err
			}
			continue
		}
		t, err := s.createStepTask(ctx, tx, wf, spec)
		if err != nil {
			return did, stepError{name, err}
		}
		if err := tx.StartItemCompensation(ctx, step.ID, i, t.ID); err != nil {
			return did, err
		}
		did.created = true
		did.compensations++
	}
	return did, nil
}
