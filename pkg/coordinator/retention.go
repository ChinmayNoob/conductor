package coordinator

import (
	"context"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
)

// How finished work is deleted: small transactions, because each holds off
// a new leader's epoch bump until it commits.
const (
	pruneTasks     = 500
	pruneWorkflows = 50
)

// pruneInterval is how often the leader looks for old work. A variable for
// tests.
var pruneInterval = time.Minute

// retentionLoop deletes tasks and workflow runs that finished longer ago
// than the retention period. Without one, everything is kept.
func (s *Server) retentionLoop(ctx context.Context) {
	if s.opts.Retention <= 0 {
		return
	}
	ticker := time.NewTicker(pruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		s.prune(ctx, "workflows", pruneWorkflows, (*db.DB).DeleteOldWorkflows)
		s.prune(ctx, "tasks", pruneTasks, (*db.DB).DeleteOldTasks)
	}
}

// prune deletes one kind of old work, batch by batch, until none is left.
func (s *Server) prune(ctx context.Context, kind string, batch int,
	del func(q *db.DB, ctx context.Context, age time.Duration, limit int) (int, error)) {
	total := 0
	for ctx.Err() == nil {
		start := time.Now()
		var n int
		err := s.fenced(ctx, func(tx *db.DB) error {
			var err error
			n, err = del(tx, ctx, s.opts.Retention, batch)
			return err
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error("Failed to delete old work", "kind", kind, "error", err)
			}
			break
		}
		total += n
		metrics.Pruned.WithLabelValues(kind).Add(float64(n))
		if n < batch {
			break
		}
		// Clearing a backlog shouldn't slow down live tasks: rest as long as
		// the batch took.
		sleep(ctx, time.Since(start))
	}
	if total > 0 {
		s.log.Info("Deleted old work", "kind", kind, "count", total, "older_than", s.opts.Retention)
	}
}
