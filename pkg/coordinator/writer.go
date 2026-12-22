package coordinator

import (
	"context"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
)

const (
	// Caps on what one statement records: transitions, and bytes of output.
	maxWriteBatch = 256
	maxWriteBytes = 4 << 20
	// How long a write may take before its callers are told to try again.
	writeTimeout = 30 * time.Second
)

// taskWriter records STARTED and COMPLETED transitions. While one write runs,
// the ones that arrive wait and then go together in a single statement and
// commit: under load the batches grow by themselves, and an idle coordinator
// writes at once, with no added delay. Callers wait until their own
// transition has committed, so an acknowledged result is as durable as if it
// had been written alone.
//
// There is one flusher, because two batches that share tasks could deadlock.
type taskWriter struct {
	s        *Server
	mu       sync.Mutex
	starts   []*startWrite
	results  []*resultWrite
	flushing bool
}

type startWrite struct {
	db.StartReport
	changed bool
	err     error
	done    chan struct{}
}

type resultWrite struct {
	db.CompleteReport
	result db.TaskResult
	err    error
	done   chan struct{}
}

// started records that a worker accepted a task, and reports whether that
// changed anything. It doesn't if the task's result has arrived meanwhile
// (which records the start too) or the task was cancelled.
func (w *taskWriter) started(r db.StartReport) (bool, error) {
	c := &startWrite{StartReport: r, done: make(chan struct{})}
	w.mu.Lock()
	w.starts = append(w.starts, c)
	w.flushLocked()
	w.mu.Unlock()
	<-c.done
	return c.changed, c.err
}

// completed stores the result of an attempt.
func (w *taskWriter) completed(r db.CompleteReport) (db.TaskResult, error) {
	c := &resultWrite{CompleteReport: r, done: make(chan struct{})}
	w.mu.Lock()
	w.results = append(w.results, c)
	w.flushLocked()
	w.mu.Unlock()
	<-c.done
	return c.result, c.err
}

func (w *taskWriter) flushLocked() {
	if !w.flushing {
		w.flushing = true
		go w.flush()
	}
}

func (w *taskWriter) flush() {
	for {
		w.mu.Lock()
		starts := take(&w.starts, func(*startWrite) int { return 0 })
		results := take(&w.results, (*resultWrite).size)
		if len(starts) == 0 && len(results) == 0 {
			w.flushing = false
			w.mu.Unlock()
			return
		}
		w.mu.Unlock()
		w.writeResults(results)
		w.writeStarts(starts)
	}
}

// size is roughly how many bytes the result adds to a statement.
func (c *resultWrite) size() int {
	n := len(c.Output)
	for k, v := range c.Outputs {
		n += len(k) + len(v)
	}
	return n
}

// take removes a batch from the front of the queue: at least one item, if
// there is one, and no more than the caps allow.
func take[T any](queue *[]T, size func(T) int) []T {
	n, bytes := 0, 0
	for n < min(len(*queue), maxWriteBatch) {
		bytes += size((*queue)[n])
		if n > 0 && bytes > maxWriteBytes {
			break
		}
		n++
	}
	batch := (*queue)[:n:n]
	*queue = (*queue)[n:]
	return batch
}

func (w *taskWriter) writeStarts(batch []*startWrite) {
	// Those whose result is in need no start.
	var pending []*startWrite
	for _, c := range batch {
		if d, ok := w.s.tracked(c.ID, c.Attempt); ok && !d.reported {
			pending = append(pending, c)
		} else {
			close(c.done)
		}
	}
	if len(pending) == 0 {
		return
	}
	reports := make([]db.StartReport, len(pending))
	for i, c := range pending {
		reports[i] = c.StartReport
	}
	changed, err := writeBatch(w.s, reports, (*db.DB).MarkTasksStarted)
	if len(pending) > 1 && worthSplitting(err) {
		for i := range pending {
			w.writeStarts(pending[i : i+1])
		}
		return
	}
	for i, c := range pending {
		if c.err = err; err == nil {
			c.changed = changed[i]
		}
		close(c.done)
	}
}

func (w *taskWriter) writeResults(batch []*resultWrite) {
	if len(batch) == 0 {
		return
	}
	reports := make([]db.CompleteReport, len(batch))
	for i, c := range batch {
		reports[i] = c.CompleteReport
	}
	results, err := writeBatch(w.s, reports, (*db.DB).MarkTasksCompleted)
	if len(batch) > 1 && worthSplitting(err) {
		for i := range batch {
			w.writeResults(batch[i : i+1])
		}
		return
	}
	for i, c := range batch {
		if c.err = err; err == nil {
			c.result = results[i]
		}
		close(c.done)
	}
}

// worthSplitting reports whether a batch failed because of one of its rows:
// Postgres refused a value, or a cancellation locked rows in another order.
// The others must not fail with it.
func worthSplitting(err error) bool { return db.IsRefused(err) || db.IsDeadlock(err) }

func writeBatch[T, R any](s *Server, reports []T, write func(*db.DB, context.Context, []T) ([]R, error)) ([]R, error) {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	var out []R
	err := s.fencedStmt(ctx, func(q *db.DB) error {
		var err error
		out, err = write(q, ctx, reports)
		return err
	})
	return out, err
}
