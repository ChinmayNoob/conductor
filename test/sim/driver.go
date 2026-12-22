package sim

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"
)

// This file is the way to Postgres as a component sees it: a database/sql
// driver whose statements cross the simulated network. What they do there is
// up to the real Postgres.

// session is the server's end of a connection. It can outlive the client:
// Postgres only notices that one has vanished when it has been idle for too
// long.
type session struct {
	w     *World
	owner *process
	real  *realConn

	mu       sync.Mutex // never held while waiting
	tx       driver.Tx  // the open transaction, if any
	closed   bool
	left     bool // the client closed it, but couldn't say so
	idle     *time.Timer
	idleFor  time.Duration // idle_session_timeout; 0 is forever
	idleInTx time.Duration
}

// The timeout pkg/db sets on every connection (see withIdleLimit).
const idleInTransaction = 10 * time.Second

var errClosed = &pq.Error{Severity: "FATAL", Code: "57P01", Message: "terminating connection due to administrator command"}

func (w *World) openSession(p *process) (*session, error) {
	w.pg.mu.Lock()
	defer w.pg.mu.Unlock()
	c, err := w.pg.acquire()
	if err != nil {
		panic(err) // the simulation's own limit, not the world's
	}
	s := &session{w: w, owner: p, real: c, idleInTx: idleInTransaction}
	settings := `SET sim.node = '` + p.node.name + `'`
	if strings.HasPrefix(p.node.name, "coord-") {
		settings += `; SET conductor.local_wake = 'on'` // see db.WithLocalWake
	}
	w.pg.run(c, func() { _, err = c.exec(settings, nil) })
	if err != nil {
		panic(err)
	}
	w.mu.Lock()
	w.sessions = append(w.sessions, s)
	w.mu.Unlock()
	return s, nil
}

// kill ends the session: its transaction is rolled back and its locks are
// released.
func (s *session) kill() {
	s.w.pg.mu.Lock()
	defer s.w.pg.mu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	if s.idle != nil {
		s.idle.Stop()
	}
	s.mu.Unlock()
	s.w.pg.release(s.real)
	s.w.mu.Lock()
	for i, o := range s.w.sessions {
		if o == s {
			s.w.sessions = append(s.w.sessions[:i:i], s.w.sessions[i+1:]...)
			break
		}
	}
	s.w.mu.Unlock()
}

var idleSetting = regexp.MustCompile(`^\s*SET idle_session_timeout = (\d+)`)

// statement is what a client sends: a query, or an order about transactions.
type statement struct {
	kind  string // query, exec, begin, commit, rollback, ping
	text  string
	args  []driver.NamedValue
	level driver.TxOptions
}

func (st statement) key() string {
	if len(st.args) == 0 {
		return st.kind + st.text
	}
	return st.kind + st.text + fmt.Sprint(st.args)
}

func (st statement) label() string {
	if st.text == "" {
		return st.kind
	}
	words := strings.Join(strings.Fields(st.text), " ")
	if len(words) > 90 {
		words = words[:90]
	}
	return words
}

type answer struct {
	rows   *memRows
	result driver.Result
	err    error
}

// serve runs a statement on Postgres.
func (s *session) serve(st statement) (a answer) {
	w := s.w
	w.pg.mu.Lock()
	defer w.pg.mu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return answer{err: errClosed}
	}
	if s.idle != nil {
		s.idle.Stop() // it isn't idle while a statement runs
	}
	s.mu.Unlock()
	if m := idleSetting.FindStringSubmatch(st.text); m != nil {
		// Postgres would measure it in real time.
		ms, _ := strconv.Atoi(m[1])
		s.idleFor = time.Duration(ms) * time.Millisecond
		st = statement{kind: "exec", text: "SELECT 1"}
	}

	// Read here, not in the function below: that runs in the real world.
	now := time.Now().Add(w.skew).UTC().Format("2006-01-02 15:04:05.999999999") + "+00"
	setClock := func(name string) string { return `SET sim.` + name + ` = '` + now + `'` }
	c := s.real
	inTx, finished := s.tx != nil, false
	w.pg.run(c, func() {
		ctx := context.Background()
		if !inTx && needsClock(st) {
			// now() is when the transaction began, so it stays put during one.
			if _, a.err = c.exec(setClock("now"), nil); a.err != nil {
				return
			}
		}
		if strings.Contains(st.text, "clock_timestamp()") {
			if _, a.err = c.exec(setClock("clock"), nil); a.err != nil {
				return
			}
		}
		switch st.kind {
		case "begin":
			s.tx, a.err = c.raw.(driver.ConnBeginTx).BeginTx(ctx, st.level)
		case "commit":
			a.err = s.tx.Commit()
			finished = true
		case "rollback":
			a.err = s.tx.Rollback()
			finished = true
		case "query":
			a.rows, a.err = c.query(st.text, st.args)
		case "exec":
			a.result, a.err = c.exec(st.text, st.args)
		}
	})
	s.mu.Lock()
	closed := s.closed // while it waited for a lock
	s.mu.Unlock()
	if closed {
		return answer{err: errClosed}
	}

	if finished {
		s.tx = nil
	}
	if s.tx == nil {
		if a.err == nil && st.kind != "rollback" {
			w.notify(c.notices)
		}
		c.notices = nil
		w.pg.settle()
	}
	limit := s.idleFor
	if s.tx != nil {
		limit = s.idleInTx
	}
	if limit > 0 {
		s.idle = time.AfterFunc(limit, func() {
			w.debug(database, "ends an idle session of %s", s.owner.name)
			s.kill()
		})
	}
	return a
}

// needsClock reports whether a statement may look at the clock: itself, or
// through a column's default or a trigger.
func needsClock(st statement) bool {
	return st.kind == "begin" || !strings.HasPrefix(strings.TrimSpace(st.text), "SELECT") || strings.Contains(strings.ToLower(st.text), "now()")
}

// notify delivers the notifications of a transaction to everyone listening.
func (w *World) notify(channels []string) {
	sent := make(map[string]bool)
	for _, ch := range channels {
		if sent[ch] {
			continue // Postgres drops duplicates within a transaction
		}
		sent[ch] = true
		for _, n := range w.order {
			p := n.proc
			w.mu.Lock()
			notified := w.listener[p]
			w.mu.Unlock()
			if notified == nil {
				continue
			}
			go func() {
				// One that can't get through is lost; the listener hears of
				// that when it is connected again (see listen).
				if w.travel(p.ctx, p, database, n.name, "notify "+ch, silence, ordinary) == nil {
					notified(ch)
				}
			}()
		}
	}
}

// listen is db.Listen for a simulated process.
func (w *World) listen(p *process) func(ctx context.Context, notified func(string)) error {
	return func(ctx context.Context, notified func(string)) error {
		w.change(func() { w.listener[p] = notified })
		defer w.change(func() { delete(w.listener, p) })
		for wasCut := false; ; {
			cut, changed := w.blocked(database, p.node.name)
			w.mu.Lock()
			cut = cut || w.pgDown
			w.mu.Unlock()
			if wasCut && !cut {
				if w.travel(ctx, p, database, p.node.name, "listening again", silence, ordinary) == nil {
					notified("")
				}
			}
			wasCut = cut
			select {
			case <-changed:
				w.scatter(p, "listener")
			case <-ctx.Done():
				return nil
			}
		}
	}
}

// --- the client's end ---

type connector struct{ p *process }

func (c connector) Driver() driver.Driver { return simDriver{} }

type simDriver struct{}

func (simDriver) Open(string) (driver.Conn, error) { return nil, errors.New("sim: use the connector") }

func (c connector) Connect(ctx context.Context) (driver.Conn, error) {
	w, me := c.p.w, c.p.node.name
	if err := w.travel(ctx, c.p, me, database, "connect", silence, ordinary); err != nil {
		return nil, err
	}
	w.mu.Lock()
	down := w.pgDown
	w.mu.Unlock()
	if down {
		return nil, errRefused
	}
	s, err := w.openSession(c.p)
	if err != nil {
		return nil, err
	}
	if err := w.travel(ctx, c.p, database, me, "connected", silence, ordinary); err != nil {
		s.kill()
		return nil, err
	}
	return &simConn{p: c.p, s: s}, nil
}

type simConn struct {
	p    *process
	s    *session
	bad  bool
	inTx bool
}

// send runs a statement on the server and returns its answer, if both get
// through. If not, the caller can't tell whether it ran.
func (c *simConn) send(ctx context.Context, st statement) answer {
	if c.bad {
		return answer{err: driver.ErrBadConn}
	}
	w, me, key := c.p.w, c.p.node.name, st.key()
	m := stubborn
	if c.inTx && st.kind != "commit" {
		m = prompt
	}
	if err := w.travel(ctx, c.p, me, database, key, silence, m); err != nil {
		c.bad = true
		return answer{err: err}
	}
	if st.kind == "query" && len(st.args) == 0 {
		w.mu.Lock()
		w.asked[question{me, st.label(), int(w.since() / time.Second)}]++
		w.mu.Unlock()
	}
	var a answer
	if st.kind != "ping" {
		a = c.s.serve(st)
	} else if c.s.isClosed() {
		a.err = errClosed
	}
	if a.err == nil {
		w.debug(me, "db: %s", st.label())
	} else {
		w.debug(me, "db: %s: %v", st.label(), a.err)
	}
	if errors.Is(a.err, errClosed) {
		c.bad = true
	}
	if err := w.travel(ctx, c.p, database, me, key, silence, m); err != nil {
		c.bad = true
		return answer{err: err}
	}
	return a
}

func (s *session) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// endAbandoned ends the sessions whose clients gave up on them, once the
// database can hear of it.
func (w *World) endAbandoned() {
	for _, s := range w.sessionsOf(nil) {
		if s.isAbandoned() && !w.isMute(s.owner.node.name) {
			s.kill()
		}
	}
}

func (s *session) isAbandoned() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.left
}

func (c *simConn) Close() error {
	c.bad = true
	// The server hears of it, unless it is out of reach: then the session
	// stays until it has been idle for too long.
	w := c.p.w
	if w.isMute(c.p.node.name) || c.p.isDead() {
		c.s.mu.Lock()
		c.s.left = true
		c.s.mu.Unlock()
		return nil
	}
	c.s.kill()
	return nil
}

func (c *simConn) IsValid() bool                      { return !c.bad }
func (c *simConn) ResetSession(context.Context) error { return c.check() }
func (c *simConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("sim: no prepared statements")
}
func (c *simConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *simConn) Ping(ctx context.Context) error { return c.send(ctx, statement{kind: "ping"}).err }

func (c *simConn) check() error {
	if c.bad {
		return driver.ErrBadConn
	}
	return nil
}

func (c *simConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	a := c.send(ctx, statement{kind: "query", text: q, args: args})
	if a.err != nil {
		return nil, a.err
	}
	return a.rows, nil
}

func (c *simConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	a := c.send(ctx, statement{kind: "exec", text: q, args: args})
	return a.result, a.err
}

func (c *simConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if a := c.send(ctx, statement{kind: "begin", level: opts}); a.err != nil {
		return nil, a.err
	}
	c.inTx = true
	return simTx{c}, nil
}

type simTx struct{ c *simConn }

func (t simTx) Commit() error {
	defer func() { t.c.inTx = false }()
	return t.c.send(context.Background(), statement{kind: "commit"}).err
}

func (t simTx) Rollback() error {
	defer func() { t.c.inTx = false }()
	return t.c.send(context.Background(), statement{kind: "rollback"}).err
}
