package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/ChinmayNoob/conductor/pkg/schedule"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/status"
)

// scheduleLoop fires due cron schedules, sleeping until the next one is due
// (or a notification says schedules changed).
func (s *Server) scheduleLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-s.wakeSched:
		}
		drain(s.wakeSched)
		pause := 10 * time.Millisecond
		if err := s.fireDueSchedules(ctx); err != nil {
			pause = time.Second // they are still due: don't try again at once
		}

		wait := 10 * time.Second
		if next, err := s.db.NextScheduleDue(ctx); err == nil && next != nil {
			wait = min(max(*next, pause), wait)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
	}
}

// fireDueSchedules starts the task or workflow of every due schedule and
// moves it to its next run, all in one transaction: a run is never fired
// without its schedule advancing, or vice versa. A run that Postgres refuses
// is undone and recorded as that schedule's error; the others still fire.
func (s *Server) fireDueSchedules(ctx context.Context) error {
	var started []uuid.UUID // workflow runs to reconcile after commit
	fired := 0

	err := s.fenced(ctx, func(tx *db.DB) error {
		due, err := tx.ClaimDueSchedules(ctx, 50)
		if err != nil || len(due) == 0 {
			return err
		}
		// Postgres said they are due, so its clock says how late they are.
		now, err := tx.Now(ctx)
		if err != nil {
			return err
		}
		for _, sch := range due {
			log := s.log.With("schedule", sch.Name, "namespace", sch.Namespace)

			spec, err := schedule.Parse(sch.Cron, sch.Timezone)
			if err != nil {
				// Shouldn't happen (validated on create); retry in an hour.
				log.Error("Invalid schedule", "error", err)
				if err := tx.RecordScheduleRun(ctx, sch.ID, now.Add(time.Hour), true, nil, err.Error()); err != nil {
					return err
				}
				continue
			}

			d := schedule.Decide(spec, sch.MisfirePolicy, sch.NextRunAt, now)
			var runID *uuid.UUID
			var runErr string
			if d.Fire {
				var id uuid.UUID
				var isWorkflow bool
				err := tx.Savepoint(ctx, func() error {
					var err error
					id, isWorkflow, err = s.fireSchedule(ctx, tx, sch, d.FireAt)
					return err
				})
				if err != nil {
					if db.IsTransient(err) {
						return err // nothing was wrong with the schedule: try them all again
					}
					runErr = status.Convert(err).Message()
					log.Warn("Schedule failed to start its run", "error", err)
				} else {
					runID = &id
					fired++
					if isWorkflow {
						started = append(started, id)
					}
					log.Info("Schedule fired", "run_id", id, "due", d.FireAt)
				}
			} else {
				log.Warn("Skipping missed run", "due", sch.NextRunAt, "policy", sch.MisfirePolicy)
			}
			if err := tx.RecordScheduleRun(ctx, sch.ID, d.Next, d.Fire, runID, runErr); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if ctx.Err() == nil {
			s.log.Error("Failed to fire schedules", "error", err)
		}
		return err
	}

	for _, id := range started {
		s.reconcile(ctx, id)
	}
	if fired > 0 {
		metrics.SchedulesFired.Add(float64(fired))
		s.wakeDispatcher()
	}
	return nil
}

// fireSchedule starts a schedule's target. The idempotency key ties the run
// to the schedule and the run time, so a given run can never start twice.
func (s *Server) fireSchedule(ctx context.Context, tx *db.DB, sch *db.Schedule, at time.Time) (id uuid.UUID, isWorkflow bool, err error) {
	var target schedule.Target
	if err := json.Unmarshal(sch.Target, &target); err != nil {
		return uuid.Nil, false, fmt.Errorf("invalid target: %w", err)
	}
	key := fmt.Sprintf("schedule:%s:%d", sch.ID, at.Unix())
	// Each run starts its own trace.
	ctx, span := tracing.Start(ctx, "schedule "+sch.Name, trace.WithNewRoot(),
		trace.WithAttributes(attribute.String("conductor.schedule", sch.Name)))
	defer span.End()

	if target.Workflow != nil {
		w := target.Workflow
		id, _, err := s.startWorkflow(ctx, tx, sch.Namespace, w.Name, w.Version, w.Input, key)
		return id, true, err
	}
	if target.Task == nil {
		return uuid.Nil, false, fmt.Errorf("schedule has no target")
	}
	n, err := target.Task.NewTask(sch.Namespace)
	if err != nil {
		return uuid.Nil, false, err
	}
	n.IdempotencyKey = key
	n.TraceParent = tracing.TraceParent(ctx)
	t, _, err := tx.CreateTask(ctx, n)
	if err != nil {
		return uuid.Nil, false, err
	}
	return t.ID, false, nil
}
