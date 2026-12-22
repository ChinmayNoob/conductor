package sim

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/security"
	"github.com/lib/pq"
)

// This file is the part of the simulation outside the virtual world: real
// connections to a real Postgres. A call to it takes no virtual time, because
// the virtual clock (testing/synctest) stands still while a goroutine waits
// for a socket.
//
// Two things need care:
//
//   - A statement that waits for a lock would wait forever: the clock stands
//     still for it, and whoever holds the lock may be waiting for the clock.
//     So once Postgres says a statement is blocked by another session, it is
//     parked: the world goes on, and looks at it again whenever a lock may
//     have been released.
//   - Postgres has a clock, random numbers and notifications of its own. A
//     schema that comes before pg_catalog in the search path replaces them.

// simSchema replaces the functions that would let the real world in, and
// checks every change as it is made (see check.go for the rest).
const simSchema = `
CREATE EXTENSION IF NOT EXISTS "uuid-ossp" SCHEMA public;
CREATE SCHEMA sim;

CREATE FUNCTION sim.now() RETURNS timestamptz LANGUAGE sql STABLE PARALLEL SAFE AS
$$ SELECT current_setting('sim.now')::timestamptz $$;
CREATE FUNCTION sim.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS
$$ SELECT current_setting('sim.clock')::timestamptz $$;

CREATE SEQUENCE sim.uuids;
CREATE FUNCTION sim.gen_random_uuid() RETURNS uuid LANGUAGE sql VOLATILE AS
$$ SELECT md5(current_setting('sim.seed') || '/' || nextval('sim.uuids'))::uuid $$;
CREATE FUNCTION sim.uuid_generate_v4() RETURNS uuid LANGUAGE sql VOLATILE AS
$$ SELECT sim.gen_random_uuid() $$;

-- Notices come back with the statement's answer, so they arrive in step with
-- the world. The world delivers them (or not) once the transaction commits.
CREATE FUNCTION sim.pg_notify(channel text, payload text) RETURNS void LANGUAGE plpgsql AS
$$ BEGIN RAISE NOTICE 'sim.notify %', channel; END $$;
`

const simChecks = `
CREATE TABLE sim.violations (id bigserial PRIMARY KEY, at timestamptz NOT NULL, subject text NOT NULL, message text NOT NULL);

CREATE FUNCTION sim.violated(subject text, message text) RETURNS void LANGUAGE sql AS
$$ INSERT INTO sim.violations (at, subject, message) VALUES (sim.now(), subject, message) $$;

-- Who writes. A coordinator may only move tasks and runs while it leads.
CREATE FUNCTION sim.check_leader(subject text, change text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE me text := current_setting('sim.node', true); leader text;
BEGIN
    IF me LIKE 'coord-%' THEN
        SELECT coordinator_id INTO leader FROM coordinator_leader WHERE id = 1;
        IF leader IS DISTINCT FROM me THEN
            PERFORM sim.violated(subject, format('%s wrote %s while %s was the leader', me, change, leader));
        END IF;
    END IF;
END $$;

CREATE FUNCTION sim.check_task() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status IN ('COMPLETED', 'FAILED', 'CANCELLED') AND NEW.status IS DISTINCT FROM OLD.status THEN
        PERFORM sim.violated(NEW.id::text, format('task went from %s to %s', OLD.status, NEW.status));
    END IF;
    IF NEW.attempt NOT IN (OLD.attempt, OLD.attempt + 1) THEN
        PERFORM sim.violated(NEW.id::text, format('attempt went from %s to %s', OLD.attempt, NEW.attempt));
    END IF;
    IF NEW.attempt = OLD.attempt + 1 AND (OLD.status <> 'QUEUED' OR OLD.picked_at IS NOT NULL) THEN
        PERFORM sim.violated(NEW.id::text, format('attempt %s was handed out while attempt %s was %s', NEW.attempt, OLD.attempt, OLD.status));
    END IF;
    IF NEW.status IS DISTINCT FROM OLD.status OR NEW.picked_at IS DISTINCT FROM OLD.picked_at THEN
        PERFORM sim.check_leader(NEW.id::text, format('task %s (attempt %s)', NEW.status, NEW.attempt));
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER sim_check_task AFTER UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION sim.check_task();

-- A run of code is one process's at a time.
CREATE FUNCTION sim.check_turn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM tasks WHERE workflow_id = NEW.workflow_id AND type = 'code' AND id <> NEW.id AND status IN ('QUEUED', 'STARTED')) THEN
        PERFORM sim.violated(NEW.workflow_id::text, 'a turn began while there was another');
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER sim_check_turn AFTER INSERT ON tasks FOR EACH ROW WHEN (NEW.type = 'code') EXECUTE FUNCTION sim.check_turn();

CREATE FUNCTION sim.check_limits() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE over record;
BEGIN
    FOR over IN
        SELECT q.name, q.concurrency_limit AS most, count(*) AS n
        FROM queues q JOIN tasks t ON t.namespace = q.namespace AND t.queue = q.name
        WHERE q.concurrency_limit IS NOT NULL
          AND (t.status = 'STARTED' OR (t.status = 'QUEUED' AND t.picked_at IS NOT NULL))
        GROUP BY q.name, q.concurrency_limit HAVING count(*) > q.concurrency_limit
    LOOP
        PERFORM sim.violated('queue ' || over.name, format('%s tasks run at once, the limit is %s', over.n, over.most));
    END LOOP;
    RETURN NULL;
END $$;
CREATE TRIGGER sim_check_limits AFTER UPDATE OF picked_at ON tasks FOR EACH STATEMENT EXECUTE FUNCTION sim.check_limits();

CREATE FUNCTION sim.check_step() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        PERFORM sim.check_leader(NEW.workflow_id::text, format('step %s %s', NEW.name, NEW.status));
        IF OLD.status::text IN ('FAILED', 'SKIPPED', 'CANCELLED', 'COMPENSATED', 'COMPENSATION_FAILED')
           OR (OLD.status = 'COMPLETED' AND NEW.status::text NOT IN ('COMPENSATING', 'COMPENSATED', 'COMPENSATION_FAILED')) THEN
            PERFORM sim.violated(NEW.workflow_id::text, format('step %s went from %s to %s', NEW.name, OLD.status, NEW.status));
        END IF;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER sim_check_step AFTER UPDATE ON workflow_steps FOR EACH ROW EXECUTE FUNCTION sim.check_step();

CREATE FUNCTION sim.check_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        PERFORM sim.check_leader(NEW.id::text, format('run %s', NEW.status));
        IF OLD.status::text IN ('COMPLETED', 'FAILED', 'CANCELLED') THEN
            PERFORM sim.violated(NEW.id::text, format('run went from %s to %s', OLD.status, NEW.status));
        END IF;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER sim_check_run AFTER UPDATE ON workflows FOR EACH ROW EXECUTE FUNCTION sim.check_run();
`

// simStill keeps autovacuum away. It works in real time, and it moves rows and
// changes plans, so queries without an order would answer differently each time.
const simStill = `
DO $$ DECLARE t regclass; BEGIN
    FOR t IN SELECT c.oid FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r' LOOP
        EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled = false)', t);
    END LOOP;
END $$;
`

const (
	templatePrefix = "conductor_sim_template_"
	apiKey         = "sim-key"
	// The virtual clock starts here (see testing/synctest).
	epochStart = "2000-01-01 00:00:00+00"
)

// withDatabase returns the DSN for another database on the same server, with
// extra session parameters.
func withDatabase(dsn, name string, params map[string]string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}
	if name != "" {
		u.Path = "/" + name
	}
	q := u.Query()
	for k, v := range params {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func simParams(seed uint64) map[string]string {
	return map[string]string{
		"search_path": "sim, pg_catalog, public", "timezone": "UTC", "jit": "off",
		"sim.now": epochStart, "sim.seed": strconv.FormatUint(seed, 10),
		// Nothing here has to survive a crash of the real Postgres.
		"synchronous_commit": "off",
		// Real time: how soon Postgres looks for a deadlock.
		"deadlock_timeout": "5ms",
	}
}

// createTemplate makes the migrated database that every world starts from.
func createTemplate(ctx context.Context, dsn, name string) error {
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		return err
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, `CREATE DATABASE `+name); err != nil {
		return err
	}
	conn, err := sql.Open("postgres", withDatabase(dsn, name, simParams(0)))
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetMaxOpenConns(2)
	if _, err := conn.ExecContext(ctx, simSchema); err != nil {
		return fmt.Errorf("sim schema: %w", err)
	}
	connector, err := pq.NewConnector(withDatabase(dsn, name, simParams(0)))
	if err != nil {
		return err
	}
	d, err := db.OpenConnector(ctx, connector)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := d.Migrate(ctx); err != nil {
		return err
	}
	if err := d.EnsureAPIKey(ctx, "sim", security.HashAPIKey(apiKey), security.KeyPrefix(apiKey), true); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, simChecks+simStill); err != nil {
		return fmt.Errorf("sim checks: %w", err)
	}
	return nil
}

func dropDatabase(ctx context.Context, dsn, name string) error {
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		return err
	}
	defer admin.Close()
	_, err = admin.ExecContext(ctx, `DROP DATABASE IF EXISTS `+name+` WITH (FORCE)`)
	return err
}

// postgres is one world's database, and its real connections. Its goroutines
// are started outside the virtual world and never touch its clock.
type postgres struct {
	dsn    string
	open   chan struct{} // asks for a connection
	opened chan opened
	admin  *realConn // for the simulation itself, never seen by the world

	// Used only inside the world. mu is held while something runs on Postgres,
	// which takes no virtual time, and never while waiting for the clock.
	mu     sync.Mutex
	free   []*realConn
	all    []*realConn
	parked []*parked
}

type opened struct {
	conn *realConn
	err  error
}

// realConn is a connection with its own goroutine outside the world.
type realConn struct {
	raw     driver.Conn
	pid     int64
	work    chan func()
	status  chan bool // true when the work is done, false when it is blocked
	resume  chan struct{}
	notices []string // channels notified by the current transaction
}

// openPostgres connects to a world's database. Call it outside the world.
func openPostgres(dsn string) (*postgres, error) {
	p := &postgres{dsn: dsn, open: make(chan struct{}), opened: make(chan opened)}
	admin, err := p.connect(nil)
	if err != nil {
		return nil, err
	}
	p.admin = admin
	blocking, err := p.connect(nil)
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	isBlocked := func(pid int64) bool {
		mu.Lock()
		defer mu.Unlock()
		done := make(chan struct{})
		blocked := false
		blocking.work <- func() {
			rows, err := blocking.query(`SELECT cardinality(pg_blocking_pids($1::int)) > 0`, []driver.NamedValue{{Ordinal: 1, Value: pid}})
			blocked = err == nil && len(rows.rows) == 1 && rows.rows[0][0] == true
			close(done)
		}
		<-done
		<-blocking.status
		return blocked
	}
	go func() {
		for range p.open {
			c, err := p.connect(isBlocked)
			p.opened <- opened{c, err}
		}
		blocking.close()
	}()
	return p, nil
}

func (p *postgres) connect(isBlocked func(pid int64) bool) (*realConn, error) {
	connector, err := pq.NewConnector(p.dsn)
	if err != nil {
		return nil, err
	}
	raw, err := connector.Connect(context.Background())
	if err != nil {
		return nil, err
	}
	c := &realConn{raw: raw, work: make(chan func()), status: make(chan bool), resume: make(chan struct{})}
	pq.SetNoticeHandler(raw, func(n *pq.Error) {
		if ch, ok := strings.CutPrefix(n.Message, "sim.notify "); ok {
			c.notices = append(c.notices, ch)
		}
	})
	rows, err := c.query(`SELECT pg_backend_pid()`, nil)
	if err != nil {
		raw.Close()
		return nil, err
	}
	c.pid = rows.rows[0][0].(int64)
	go c.loop(isBlocked)
	return c, nil
}

// loop runs the connection's work, and reports when it is done or blocked by
// another session.
func (c *realConn) loop(isBlocked func(pid int64) bool) {
	for f := range c.work {
		done := make(chan struct{})
		go func() {
			f()
			close(done)
		}()
		if isBlocked == nil {
			<-done
			c.status <- true
			continue
		}
		for started := time.Now(); ; {
			select {
			case <-done:
				c.status <- true
			case <-time.After(3 * time.Millisecond):
				// Postgres gets time to notice a deadlock first: that ends the
				// statement by itself.
				if time.Since(started) < 15*time.Millisecond || !isBlocked(c.pid) {
					continue
				}
				c.status <- false
				<-c.resume
				started = time.Now().Add(-time.Hour)
				continue
			}
			break
		}
	}
	c.raw.Close()
}

func (c *realConn) close() { close(c.work) }

// memRows is a query's whole answer.
type memRows struct {
	cols []string
	rows [][]driver.Value
}

func (r *memRows) Columns() []string { return r.cols }
func (r *memRows) Close() error      { return nil }
func (r *memRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func (c *realConn) query(q string, args []driver.NamedValue) (*memRows, error) {
	rows, err := c.raw.(driver.QueryerContext).QueryContext(context.Background(), q, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &memRows{cols: rows.Columns()}
	for {
		row := make([]driver.Value, len(out.cols))
		if err := rows.Next(row); errors.Is(err, io.EOF) {
			return out, nil
		} else if err != nil {
			return nil, err
		}
		for i, v := range row {
			if b, ok := v.([]byte); ok {
				row[i] = append([]byte{}, b...) // the driver reuses its buffer
			}
		}
		out.rows = append(out.rows, row)
	}
}

func (c *realConn) exec(q string, args []driver.NamedValue) (driver.Result, error) {
	return c.raw.(driver.ExecerContext).ExecContext(context.Background(), q, args)
}

// parked is a statement that waits for a lock another session holds.
type parked struct {
	conn *realConn
	done chan struct{} // of the world, unlike the channels of realConn
}

// run does something on a connection, waiting for locks in virtual time.
// The caller holds p.mu, and holds it again when run returns.
func (p *postgres) run(c *realConn, f func()) {
	c.work <- f
	if <-c.status {
		return
	}
	w := &parked{conn: c, done: make(chan struct{})}
	p.parked = append(p.parked, w)
	p.mu.Unlock()
	<-w.done
	p.mu.Lock()
}

// settle looks at the parked statements again, after something that may have
// released locks. The caller holds p.mu.
func (p *postgres) settle() {
	for again := true; again; {
		again = false
		for i, w := range p.parked {
			w.conn.resume <- struct{}{}
			if <-w.conn.status {
				p.parked = append(p.parked[:i:i], p.parked[i+1:]...)
				close(w.done)
				again = true
				break
			}
		}
	}
}

// interrupt ends the statement a connection is parked on, if any. The caller
// holds p.mu.
func (p *postgres) interrupt(c *realConn) {
	for i, w := range p.parked {
		if w.conn == c {
			p.direct(`SELECT pg_cancel_backend($1::int)`, c.pid)
			for {
				c.resume <- struct{}{}
				if <-c.status {
					break
				}
			}
			p.parked = append(p.parked[:i:i], p.parked[i+1:]...)
			close(w.done)
			return
		}
	}
}

// acquire returns a connection as good as new. The caller holds p.mu.
func (p *postgres) acquire() (*realConn, error) {
	if n := len(p.free); n > 0 {
		c := p.free[n-1]
		p.free = p.free[:n-1]
		return c, nil
	}
	p.open <- struct{}{}
	r := <-p.opened
	if r.err != nil {
		return nil, fmt.Errorf("sim: no more real connections: %w", r.err)
	}
	p.all = append(p.all, r.conn)
	return r.conn, nil
}

// release ends whatever the connection was doing: its transaction is rolled
// back and its locks are gone when release returns. The caller holds p.mu.
func (p *postgres) release(c *realConn) {
	p.interrupt(c)
	c.work <- func() {
		_, _ = c.exec(`ROLLBACK`, nil)
		_, _ = c.exec(`SELECT pg_advisory_unlock_all()`, nil)
		_, _ = c.exec(`RESET ALL`, nil)
		c.notices = nil
	}
	<-c.status
	p.free = append(p.free, c)
	p.settle()
}

// direct runs a query for the simulation itself. It fails loudly: a mistake
// here is a bug in the simulation.
func (p *postgres) direct(q string, args ...any) [][]driver.Value {
	named := make([]driver.NamedValue, len(args))
	for i, a := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	var rows *memRows
	var err error
	p.admin.work <- func() { rows, err = p.admin.query(q, named) }
	<-p.admin.status
	if err != nil {
		panic(fmt.Sprintf("sim: %v in %s", err, q))
	}
	return rows.rows
}

// close ends every connection. Call it outside the world, once it has ended.
func (p *postgres) close() {
	close(p.open)
	for _, c := range p.all {
		c.close()
	}
	p.admin.close()
}
