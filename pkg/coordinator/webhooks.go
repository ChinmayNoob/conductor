package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/status"
)

const (
	webhookPoll    = 10 * time.Second // notifications come first; this is a safety net
	webhookBatch   = 50
	keepDeliveries = 100 // for each webhook
)

// webhookLoop starts the runs of webhook events the API has stored.
func (s *Server) webhookLoop(ctx context.Context) {
	poll := time.NewTicker(webhookPoll)
	defer poll.Stop()
	lastPrune := time.Now()
	for {
		drain(s.wakeHooks)
		for s.startDeliveries(ctx) == webhookBatch {
		}
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
		case <-s.wakeHooks:
		}
		if time.Since(lastPrune) >= time.Minute {
			lastPrune = time.Now()
			err := s.fenced(ctx, func(tx *db.DB) error {
				_, err := tx.PruneDeliveries(ctx, keepDeliveries)
				return err
			})
			if err != nil && ctx.Err() == nil {
				s.log.Error("Failed to delete old webhook events", "error", err)
			}
		}
	}
}

// startDeliveries starts the runs of the oldest waiting events, in one
// transaction with the record that they were started, and returns how many
// events it dealt with. An event that can't start a run is recorded as
// failed; the others still start.
func (s *Server) startDeliveries(ctx context.Context) int {
	var started []uuid.UUID
	n, failed := 0, 0
	err := s.fenced(ctx, func(tx *db.DB) error {
		waiting, err := tx.ClaimDeliveries(ctx, webhookBatch)
		if err != nil {
			return err
		}
		for _, d := range waiting {
			log := s.log.With("webhook", d.Webhook.Name, "namespace", d.Webhook.Namespace, "event", d.Event, "delivery_id", d.DeliveryID)
			var id uuid.UUID
			err := tx.Savepoint(ctx, func() error {
				var err error
				id, err = s.startDelivery(ctx, tx, d)
				return err
			})
			if db.IsTransient(err) {
				return err // nothing was wrong with the event: try them all again
			}
			var run *uuid.UUID
			reason := ""
			if err != nil {
				reason = status.Convert(err).Message()
				failed++
				log.Warn("Webhook event failed to start its run", "error", err)
			} else {
				run = &id
				started = append(started, id)
				log.Info("Webhook event started a run", "run_id", id)
			}
			if err := tx.FinishDelivery(ctx, d.ID, run, reason); err != nil {
				return err
			}
		}
		n = len(waiting)
		return nil
	})
	if err != nil {
		if ctx.Err() == nil {
			s.log.Error("Failed to start runs for webhook events", "error", err)
		}
		return 0
	}
	metrics.WebhookEvents.WithLabelValues("started").Add(float64(len(started)))
	metrics.WebhookEvents.WithLabelValues("failed").Add(float64(failed))
	for _, id := range started {
		s.reconcile(ctx, id)
	}
	return n
}

// startDelivery starts an event's run. The idempotency key ties the run to
// the event, so it starts once even if the event is delivered again after
// its record was pruned.
func (s *Server) startDelivery(ctx context.Context, tx *db.DB, d *db.PendingDelivery) (uuid.UUID, error) {
	var mapping map[string]any
	if err := json.Unmarshal(d.Webhook.Input, &mapping); err != nil {
		return uuid.Nil, fmt.Errorf("invalid input mapping: %w", err)
	}
	event, err := workflow.NewEvent(d.Event, d.DeliveryID, d.Payload)
	if err != nil {
		return uuid.Nil, err
	}
	in, err := event.Input(mapping)
	if err != nil {
		return uuid.Nil, err
	}
	input, err := json.Marshal(in)
	if err != nil {
		return uuid.Nil, err
	}
	// Each run starts its own trace.
	ctx, span := tracing.Start(ctx, "webhook "+d.Webhook.Name, trace.WithNewRoot(), trace.WithAttributes(
		attribute.String("conductor.webhook", d.Webhook.Name), attribute.String("conductor.event", d.Event)))
	defer span.End()
	id, _, err := s.startWorkflow(ctx, tx, d.Webhook.Namespace, d.Webhook.Workflow, d.Webhook.Version, input,
		"webhook:"+d.WebhookID.String()+":"+d.DeliveryID)
	return id, err
}
