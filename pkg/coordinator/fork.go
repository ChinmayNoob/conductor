package coordinator

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ForkWorkflow starts a new run from a finished one, at a step. That step and
// everything after it run anew; what else had completed keeps its result (see
// workflow.PlanFork). Apart from where it starts it is a run like any other.
//
// The original has to be finished: one that is still going may yet undo the
// work the fork builds on.
func (s *Server) ForkWorkflow(ctx context.Context, req *grpcapi.ForkWorkflowRequest) (*grpcapi.WorkflowResponse, error) {
	ns := namespaceOf(req.Namespace)
	if _, err := s.checkNamespace(ctx, ns, false); err != nil {
		return nil, err
	}
	original, err := s.ownWorkflow(ctx, req.WorkflowId, ns)
	if err != nil {
		return nil, err
	}
	var id uuid.UUID
	var created bool
	err = s.fenced(ctx, func(tx *db.DB) error {
		// Locked, so that it isn't deleted while its results are copied.
		wf, err := tx.LockWorkflow(ctx, original)
		if err != nil {
			return err
		}
		if wf == nil {
			return status.Error(codes.NotFound, "workflow not found")
		}
		id, created, err = s.fork(ctx, tx, wf, req)
		return err
	})
	if err != nil {
		return nil, rpcError(err)
	}
	if created {
		s.log.Info("Workflow forked", "workflow_id", id, "from", original, "step", req.FromStep)
		s.reconcile(ctx, id)
	}
	return &grpcapi.WorkflowResponse{WorkflowId: id.String(), Created: created}, nil
}

func (s *Server) fork(ctx context.Context, tx *db.DB, wf *db.Workflow, req *grpcapi.ForkWorkflowRequest) (uuid.UUID, bool, error) {
	refuse := func(code codes.Code, format string, args ...any) (uuid.UUID, bool, error) {
		return uuid.Nil, false, status.Errorf(code, format, args...)
	}
	if !wf.Status.Terminal() {
		return refuse(codes.FailedPrecondition, "the workflow is still %s: only a finished one can be forked, as it may yet undo what it did", wf.Status)
	}
	if wf.Definition == nil || wf.DefinitionVersion == nil {
		return refuse(codes.FailedPrecondition, "the workflow predates workflow definitions and cannot be forked")
	}
	def, err := workflow.FromJSON(wf.Definition)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("invalid definition snapshot: %w", err)
	}
	original, spec, version := def, wf.Definition, *wf.DefinitionVersion
	if req.Version != 0 {
		stored, err := tx.GetDefinition(ctx, wf.Namespace, wf.Type, int(req.Version))
		if err != nil {
			return uuid.Nil, false, err
		}
		if stored == nil {
			return refuse(codes.NotFound, "workflow %q has no version %d", wf.Type, req.Version)
		}
		if def, err = workflow.FromJSON(stored.Spec); err != nil {
			return uuid.Nil, false, err
		}
		spec, version = stored.Spec, stored.Version
	}
	n := db.NewWorkflow{Namespace: wf.Namespace, Name: wf.Type, DefinitionVersion: version, Definition: spec, IdempotencyKey: req.IdempotencyKey}
	if (def.Code != nil) != (original.Code != nil) {
		return refuse(codes.InvalidArgument, "version %d is another kind of workflow: a list of steps can't go on where code was, nor the other way round", version)
	}
	if def.Code != nil {
		return s.forkCode(ctx, tx, wf, def, n, req.FromStep, json.RawMessage(req.InputJson))
	}
	src, err := forkSource(ctx, tx, wf)
	if err != nil {
		return uuid.Nil, false, err
	}
	inputs, err := def.ForkInput(src.Inputs, json.RawMessage(req.InputJson))
	if err != nil {
		return refuse(codes.InvalidArgument, "invalid workflow input: %v", err)
	}
	inherit, err := workflow.PlanFork(def, inputs, req.FromStep, src)
	if err != nil {
		return refuse(codes.InvalidArgument, "%v", err)
	}
	if n.Input, err = json.Marshal(inputs); err != nil {
		return uuid.Nil, false, err
	}
	n.Fork = &db.Fork{From: wf.ID, Step: req.FromStep, Inherit: inherit}
	return s.createRun(ctx, tx, def, n)
}

func forkSource(ctx context.Context, tx *db.DB, wf *db.Workflow) (src workflow.ForkSource, err error) {
	if src.Definition, err = workflow.FromJSON(wf.Definition); err != nil {
		return src, fmt.Errorf("invalid definition snapshot: %w", err)
	}
	if err := json.Unmarshal(wf.Input, &src.Inputs); err != nil {
		return src, fmt.Errorf("invalid workflow input: %w", err)
	}
	steps, err := tx.GetWorkflowSteps(ctx, wf.ID)
	if err != nil {
		return src, err
	}
	src.Statuses = make(map[string]string, len(steps))
	for _, st := range steps {
		src.Statuses[st.Name] = string(st.Status)
	}
	return src, nil
}
