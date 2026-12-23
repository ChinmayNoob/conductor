package coordinator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/coordclient"
	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// Leader election.
//
// Every coordinator campaigns by trying to take a Postgres advisory lock on a
// dedicated session. The holder bumps the epoch in coordinator_leader and
// runs the dispatch, recovery, workflow and schedule loops; the others are
// hot standbys that redirect callers to it. Postgres releases the lock when
// the leader's session dies, so a standby takes over within about a second
// (about 15 if its host vanished without closing the connection).
//
// Every write the leader makes is fenced: it re-checks the epoch under a
// share lock on the leader row, in the same transaction (fenced) or the same
// statement (fencedStmt, for the hot task transitions). A new leader's epoch
// bump waits for those locks, and once it commits the old leader's writes
// fail with db.ErrFenced: a deposed leader can't change anything, even if it
// hasn't noticed yet.

const (
	campaignInterval = time.Second
	sessionCheck     = time.Second
	// A leader whose heartbeat is older than this isn't advertised to clients.
	leaderStale = 5 * time.Second
	// How long a leader stepping down waits for its last dispatches.
	handoverTimeout = 5 * time.Second
	// How far apart the leader's loops start.
	loopStagger = 7 * time.Millisecond
)

var errNotLeader = errors.New("not the leader")

// campaign runs until ctx ends, leading whenever this coordinator holds the
// lock.
func (s *Server) campaign(ctx context.Context) {
	for ctx.Err() == nil {
		sess, err := s.db.NewLeaderSession(ctx)
		if err != nil {
			s.log.Warn("Cannot campaign for leadership", "error", err)
			sleep(ctx, campaignInterval)
			continue
		}
		ok, err := sess.TryAcquire(ctx)
		if err != nil || !ok {
			sess.Release()
			sleep(ctx, campaignInterval)
			continue
		}

		epoch, err := s.db.BumpEpoch(ctx, s.opts.ID, s.opts.Address)
		if err != nil {
			s.log.Error("Won the lock but failed to record leadership", "error", err)
			sess.Release()
			sleep(ctx, campaignInterval)
			continue
		}
		s.log.Info("Became leader", "epoch", epoch)
		metrics.LeaderElections.Inc()
		s.lead(ctx, sess, epoch)
		sess.Release()
		s.log.Warn("Stepped down", "epoch", epoch)
	}
}

// lead runs the leader's loops until leadership is lost or ctx ends.
func (s *Server) lead(ctx context.Context, sess *db.LeaderSession, epoch int64) {
	leadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	s.mu.Lock()
	s.epoch, s.electedAt = epoch, time.Now()
	s.fencedOut = make(chan struct{})
	fencedOut := s.fencedOut
	s.leading = leadCtx
	s.mu.Unlock()

	// Set up in the background: the session must be pinged meanwhile, or
	// Postgres ends it.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.takeOver(leadCtx)
		for i, loop := range []func(context.Context){
			s.dispatchLoop, s.recoveryLoop, s.workflowSweepLoop, s.scheduleLoop, s.webhookLoop, s.waitTimeoutLoop, s.retentionLoop, s.listen,
		} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// A little apart, or those whose timers coincide would reach for
				// the database at the same moment every time.
				if sleep(leadCtx, time.Duration(i)*loopStagger) {
					loop(leadCtx)
				}
			}()
		}
	}()

	// Watch the lock's session: if it dies, Postgres has released the lock
	// and another coordinator may already lead.
	ticker := time.NewTicker(sessionCheck)
	deposed := true
watch:
	for {
		select {
		case <-ctx.Done():
			deposed = false
			break watch
		case <-fencedOut:
			s.log.Error("Fenced: another coordinator became leader")
			break watch
		case <-ticker.C:
			if ctx.Err() != nil {
				continue // a ping now would break the session before it can hand over the lock
			}
			// Only the session decides leadership: if it is gone, Postgres
			// has released the lock. A slow database is not a lost session,
			// so allow the ping plenty of time; fencing covers the gap.
			err := pingWithin(ctx, sess, 5*time.Second)
			if ctx.Err() != nil {
				continue
			}
			if err != nil {
				s.log.Error("Lost the leader session", "error", err)
				break watch
			}
			// The heartbeat only tells clients the leader is alive.
			beatCtx, beatCancel := context.WithTimeout(ctx, 2*time.Second)
			if err := s.db.LeaderHeartbeat(beatCtx, epoch); err != nil && ctx.Err() == nil {
				s.log.Warn("Failed to record leader heartbeat", "error", err)
			}
			beatCancel()
		}
	}
	ticker.Stop()

	cancel()
	if deposed {
		// Turn callers away at once: the loops may take a while to stop if the
		// database is out of reach.
		s.mu.Lock()
		s.epoch, s.ready = 0, false
		s.mu.Unlock()
		s.wakeCode("")
	}
	// Otherwise hand over cleanly: stop dispatching, but let the tasks on their
	// way to workers arrive, and record it, while this coordinator still leads.
	wg.Wait()
	waitTimeout(&s.sends, handoverTimeout)
	s.mu.Lock()
	s.epoch, s.ready = 0, false
	s.mu.Unlock()
	s.wakeCode("") // they are turned away now
	s.resetState()
}

// pingWithin pings the session but waits no longer than d, even if the
// connection is dead and the ping hangs.
func pingWithin(ctx context.Context, sess *db.LeaderSession, d time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- sess.Ping(ctx) }()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// takeOver prepares a new leader and then lets it take calls.
func (s *Server) takeOver(ctx context.Context) {
	if err := s.db.SetPriorityAging(ctx, s.opts.PriorityAging); err != nil {
		s.log.Error("Failed to apply priority aging", "error", err)
	}
	s.rebuild(ctx)
	if ctx.Err() != nil {
		return
	}
	// Only now take calls: a result that arrived during the rebuild would
	// leave its task tracked as running.
	s.mu.Lock()
	s.ready = true
	s.mu.Unlock()
	if err := s.registerExamples(ctx); err != nil {
		s.log.Error("Failed to register example workflows", "error", err)
	}
}

// waitTimeout waits for wg, but no longer than d.
func waitTimeout(wg *sync.WaitGroup, d time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
	}
}

// fenced runs fn in a transaction that only commits while this coordinator
// is the leader that was elected.
func (s *Server) fenced(ctx context.Context, fn func(tx *db.DB) error) error {
	return s.fencedStmt(ctx, func(q *db.DB) error { return q.WithTx(ctx, fn) })
}

// fencedStmt runs fn with a handle fenced to this leader's epoch, outside a
// transaction. Only db methods that fence their own statement may be used.
func (s *Server) fencedStmt(_ context.Context, fn func(q *db.DB) error) error {
	s.mu.RLock()
	epoch, fencedOut := s.epoch, s.fencedOut
	s.mu.RUnlock()
	if epoch == 0 {
		return errNotLeader
	}
	err := fn(s.db.Fenced(epoch))
	if errors.Is(err, db.ErrFenced) {
		s.mu.Lock()
		if s.fencedOut == fencedOut && fencedOut != nil {
			close(fencedOut)
			s.fencedOut = nil
		}
		s.mu.Unlock()
	}
	return err
}

func (s *Server) isLeader() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ready
}

// Epoch returns the current leadership epoch, or 0 when not leading.
func (s *Server) Epoch() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.epoch
}

// LeaderOnly is a gRPC interceptor that turns callers away from a standby,
// telling them where the leader is.
func (s *Server) LeaderOnly(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !s.isLeader() {
		s.mu.RLock()
		leader := s.leaderAddr
		s.mu.RUnlock()
		return nil, coordclient.NotLeaderError(leader)
	}
	return handler(ctx, req)
}

// presenceLoop records this coordinator and caches the leader's address for
// redirects, until ctx ends.
func (s *Server) presenceLoop(ctx context.Context) {
	for {
		if err := s.db.RegisterCoordinator(ctx, s.opts.ID, s.opts.Address); err != nil && ctx.Err() == nil {
			s.log.Warn("Failed to record coordinator", "error", err)
		}
		if l, err := s.db.GetLeader(ctx); err == nil {
			addr := ""
			if l.HeartbeatAt != nil && time.Since(*l.HeartbeatAt) < leaderStale {
				addr = l.Address
			}
			s.mu.Lock()
			s.leaderAddr = addr
			s.mu.Unlock()
		}
		if !sleep(ctx, 2*time.Second) {
			return
		}
	}
}

// rebuild restores the leader's in-memory view from the database: workers
// recently seen (by whichever coordinator led before) and the tasks they are
// running. Without it, a new leader would treat every worker as unknown and
// fail all running tasks.
func (s *Server) rebuild(ctx context.Context) {
	records, err := s.db.ListWorkers(ctx, workerTimeout)
	if err != nil {
		s.log.Error("Failed to load workers", "error", err)
	}
	s.mu.Lock()
	for _, r := range records {
		if r.Status == "unhealthy" {
			continue
		}
		if strings.HasPrefix(r.Address, codeAddress) {
			s.workers[uint32(r.ID)] = &Worker{
				ID: uint32(r.ID), Address: r.Address, LastSeen: r.LastSeen, IsHealthy: true, ListsTasks: true,
				Draining: r.Status == "draining", Slots: max(r.Slots, 1), Labels: r.Labels,
			}
			continue
		}
		conn, err := s.opts.Dial(r.Address)
		if err != nil {
			continue
		}
		s.workers[uint32(r.ID)] = &Worker{
			ID: uint32(r.ID), Address: r.Address, LastSeen: r.LastSeen, IsHealthy: true,
			Draining: r.Status == "draining", Slots: max(r.Slots, 1), Labels: r.Labels, Exclusive: r.Exclusive,
			client: grpcapi.NewWorkerServiceClient(conn), conn: conn,
		}
	}
	s.mu.Unlock()

	tasks, err := s.db.ListDispatchedTasks(ctx)
	if err != nil {
		s.log.Error("Failed to load dispatched tasks", "error", err)
	}
	restored := 0
	for _, t := range tasks {
		// One that isn't known to have started is either claimed by a worker
		// in its next heartbeat or requeued. (Its worker_id, if any, is from an
		// earlier attempt.) If its worker is gone, overdue detection covers it.
		if t.StartedAt != nil && t.WorkerID != nil && s.trackRunning(t) {
			restored++
		}
	}
	s.log.Info("Restored state", "workers", len(records), "running_tasks", restored)
}

// resetState forgets everything a leader keeps in memory.
func (s *Server) resetState() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.workers {
		if w.conn != nil {
			w.conn.Close()
		}
	}
	s.workers = make(map[uint32]*Worker)
	s.inFlight = make(map[uuid.UUID]dispatchedTask)
}

// listen wakes the dispatcher, the scheduler and the webhook loop on Postgres notifications, so
// work created elsewhere (the API, retries coming due) starts immediately.
func (s *Server) listen(ctx context.Context) {
	if s.opts.Listen == nil {
		return
	}
	err := s.opts.Listen(ctx, func(channel string) {
		switch channel {
		case "": // reconnected; something may have been missed
			s.wakeDispatcher()
			s.wakeScheduler()
			s.wakeWebhooks()
		case db.ChannelSchedules:
			s.wakeScheduler()
		case db.ChannelWebhooks:
			s.wakeWebhooks()
		default:
			s.wakeDispatcher()
		}
	})
	if err != nil {
		s.log.Warn("Cannot listen for notifications; falling back to polling", "error", err)
	}
}

// rouse waits for a tick or a wake-up (either may be nil) and reports whether
// ctx goes on. All may be ready at once, and then select picks any of them:
// a leader that has lost its lock must not start another round because of it,
// and a tick that is left over must not cause a second one right after.
func rouse(ctx context.Context, tick <-chan time.Time, wake <-chan struct{}) bool {
	select {
	case <-ctx.Done():
	case <-tick:
	case <-wake:
		select {
		case <-tick:
		default:
		}
	}
	return ctx.Err() == nil
}

// sleep waits for d or until ctx ends, reporting whether it slept fully.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
