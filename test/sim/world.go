package sim

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
)

// World is one simulated cluster and everything around it. Except for pg,
// all of it lives inside a testing/synctest bubble.
//
// For a run to repeat, whatever happens must not depend on the order in which
// goroutines that are ready at the same moment get to run. So no two messages
// arrive at the same moment, and how long a message takes depends on what it
// says, not on when it was sent.
type World struct {
	seed  uint64
	start time.Time
	skew  time.Duration // how far Postgres' clock is ahead of everyone else's
	pg    *postgres
	plan  Plan

	mu       sync.Mutex
	taken    map[int64]bool    // moments something already happens at
	seen     map[uint64]int    // how often a message was sent
	nodes    map[string]*node  // by name
	byAddr   map[string]*node  // by address
	order    []*node           // as they were created
	cut      map[[2]string]int // from, to: how many faults cut it
	slow     map[string]int    // node: how many faults slow it down
	frozen   map[string]int    // node: how many faults freeze it
	flaky    map[string]int    // node: how many faults drop its connections
	pgDown   bool              // Postgres refuses connections
	changed  chan struct{}     // closed when any of these change
	sessions []*session        // open sessions of the database
	listener map[*process]func(channel string)

	trace trace
	runs  []*execution // what the tasks did
	calls []*codeCall  // what the functions of code did
	late  int          // what they said about turns they had lost
	asked map[question]int
}

// question is something a node asks the database within one second.
type question struct {
	node, text string
	second     int
}

func newWorld(seed uint64, pg *postgres, plan Plan) *World {
	return &World{
		seed: seed, start: time.Now(), skew: plan.Skew, pg: pg, plan: plan,
		taken: make(map[int64]bool), seen: make(map[uint64]int),
		nodes: make(map[string]*node), byAddr: make(map[string]*node),
		cut: make(map[[2]string]int), slow: make(map[string]int), frozen: make(map[string]int), flaky: make(map[string]int),
		changed: make(chan struct{}), listener: make(map[*process]func(string)), asked: make(map[question]int),
	}
}

// --- chance ---

// chance returns random numbers that depend only on the seed and the key.
func chance(seed uint64, key ...any) *rand.Rand {
	h := fnv.New64a()
	fmt.Fprint(h, key...)
	return rand.New(rand.NewPCG(seed, h.Sum64()))
}

// next is chance for something that happens more than once: the first time,
// the second time and so on differ.
func (w *World) next(key ...any) *rand.Rand {
	h := fnv.New64a()
	fmt.Fprint(h, key...)
	callers(h)
	k := h.Sum64()
	w.mu.Lock()
	n := w.seen[k]
	w.seen[k]++
	w.mu.Unlock()
	return rand.New(rand.NewPCG(w.seed^uint64(n)<<32, k))
}

// callers adds the functions that led here to a hash. Loops of a component
// that started together also wake together, in no particular order, and then
// say the same things ("BEGIN"): this tells them apart.
func callers(h io.Writer) {
	var pcs [48]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs[:])])
	for {
		f, more := frames.Next()
		_, _ = io.WriteString(h, f.Function)
		if !more {
			return
		}
	}
}

// --- time ---

func (w *World) since() time.Duration { return time.Since(w.start) }

// alarm returns a timer that goes off in d, or a moment later if something
// else already happens then.
func (w *World) alarm(d time.Duration) *time.Timer {
	w.mu.Lock()
	at := time.Now().Add(d).UnixNano()
	if at%1000 == 0 {
		at++ // the components' own timers are on whole microseconds
	}
	for w.taken[at] {
		at++
	}
	w.taken[at] = true
	w.mu.Unlock()
	return time.NewTimer(time.Until(time.Unix(0, at)))
}

// pause waits for d, unless the process dies or ctx ends first.
func (w *World) pause(ctx context.Context, p *process, d time.Duration) error {
	t := w.alarm(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-p.dead:
	case <-ctx.Done():
	}
	if p.isDead() {
		return errDead
	}
	return ctx.Err()
}

// --- the network ---

var (
	errDead    = errors.New("this process no longer exists")
	errTimeout = errors.New("connection timed out")
	errReset   = errors.New("connection reset by peer")
	errRefused = errors.New("connection refused")
)

const (
	database = "postgres" // its name on the network
	// A connection that hears nothing for this long is given up (see
	// peerTimeout in pkg/db/dial.go).
	silence = 10 * time.Second
)

// change changes the state of the network and lets everyone waiting for it
// look again.
func (w *World) change(f func()) {
	w.mu.Lock()
	f()
	close(w.changed)
	w.changed = make(chan struct{})
	w.mu.Unlock()
}

// blocked reports whether nothing gets from one node to another now, and
// returns a channel that is closed when that may have changed.
func (w *World) blocked(from, to string) (bool, <-chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	b := w.cut[[2]string{from, to}] > 0 || w.frozen[from] > 0 || w.frozen[to] > 0
	return b, w.changed
}

func (w *World) isCut(from, to string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.cut[[2]string{from, to}] > 0
}

// isMute reports whether the database hears nothing from a node now, not even
// that it closes a connection.
func (w *World) isMute(name string) bool { return w.isCut(name, database) || w.isFrozen(name) }

func (w *World) isFrozen(name string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.frozen[name] > 0
}

// latency is how long a message takes. Most are quick, a few aren't, and a
// slow node's take much longer.
func (w *World) latency(from, to, message string) time.Duration {
	r := w.next("latency", from, to, message)
	d := 150*time.Microsecond + time.Duration(r.ExpFloat64()*float64(700*time.Microsecond))
	if r.IntN(60) == 0 {
		d += time.Duration(r.Int64N(int64(60 * time.Millisecond)))
	}
	w.mu.Lock()
	slow := w.slow[from] + w.slow[to]
	w.mu.Unlock()
	if slow > 0 {
		d += time.Duration(r.Int64N(int64(2500 * time.Millisecond)))
	}
	return d
}

// manner is what a message does when its context ends.
type manner int

const (
	// ordinary gives up, unless its process is frozen: then nobody noticed.
	ordinary manner = iota
	// stubborn looks at the context only while the way is open: lib/pq waits
	// for the answer to a query even after its context has ended.
	stubborn
	// prompt gives up at once. Statements in a transaction have to: when its
	// context ends, database/sql waits for them on a mutex, and that would
	// stop the virtual clock. Nothing is lost by it, since a statement that
	// goes out late does nothing unless a commit follows.
	prompt
)

// travel takes a message from one node to another on behalf of p. It returns
// nil once it has arrived, errDead if p died, errTimeout if the way was
// blocked for longer than patience (0 is forever), or ctx's error.
func (w *World) travel(ctx context.Context, p *process, from, to, message string, patience time.Duration, m manner) error {
	message += onBehalfOf(ctx)
	var giveUp <-chan time.Time
	ctxDone := ctx.Done()
	if m == stubborn {
		ctxDone = nil
	}
	timedOut := false
	for {
		blocked, changed := w.blocked(from, to)
		if w.isFrozen(from) && from == p.node.name && !p.isDead() {
			// The whole process stands still, and so do its timers. What it was
			// about to send goes out when it wakes up, however late that is.
			var hurry <-chan struct{}
			if m == prompt {
				hurry = ctxDone
			}
			select {
			case <-changed:
			case <-p.dead:
			case <-hurry:
				return ctx.Err()
			}
			w.scatter(p, from, to, message)
			if !w.isFrozen(from) && m != prompt {
				ctx, ctxDone, giveUp, timedOut = context.WithoutCancel(ctx), nil, nil, false
			}
			continue
		}
		switch {
		case p.isDead():
			return errDead
		case ctx.Err() != nil && (m != stubborn || !blocked):
			return ctx.Err()
		case blocked && timedOut:
			return errTimeout
		}
		if !blocked {
			if err := w.pause(ctx, p, w.latency(from, to, message)); err != nil {
				if m == stubborn && !errors.Is(err, errDead) {
					continue // the way may have been blocked meanwhile
				}
				return err
			}
			if blocked, _ := w.blocked(from, to); !blocked {
				return nil
			}
			continue
		}
		if patience > 0 && giveUp == nil {
			t := w.alarm(patience + w.jitter(from, to, message))
			defer t.Stop()
			giveUp = t.C
		}
		select {
		case <-changed:
			w.scatter(p, from, to, message)
		case <-p.dead:
		case <-ctxDone:
		case <-giveUp:
			timedOut = true
		}
	}
}

type callKey struct{}

// callFor returns the context for answering a call. Requests that wait for
// the same thing go on at the same moment, and then ask the database the same
// question. Whose call it is for tells them apart.
func callFor(ctx, caller context.Context, from, message string) context.Context {
	h := fnv.New64a()
	fmt.Fprint(h, onBehalfOf(caller), from, message)
	return context.WithValue(ctx, callKey{}, fmt.Sprintf(" for %x", h.Sum64()))
}

func onBehalfOf(ctx context.Context) string {
	s, _ := ctx.Value(callKey{}).(string)
	return s
}

// scatter keeps messages that were held up by the same trouble from all going
// on at the same moment, in whatever order: each gets a moment of its own.
func (w *World) scatter(p *process, key ...any) {
	t := w.alarm(w.jitter(key...))
	defer t.Stop()
	select {
	case <-t.C:
	case <-p.dead:
	}
}

func (w *World) jitter(key ...any) time.Duration {
	return time.Duration(1 + w.next(append(key, "jitter")...).Int64N(int64(3*time.Millisecond)))
}

// --- nodes ---

// node is a machine (or pod) with a name and an address. A process runs on
// it, or doesn't.
type node struct {
	name, address string
	boot          func(p *process)
	proc          *process // the current one, dead or alive
	incarnation   int
	gone          bool  // the machine itself is off
	lost          bool  // for good: it never starts again
	heir          *node // has its place now
}

// process is one life of a component.
type process struct {
	w    *World
	node *node
	name string // node name and which life this is, e.g. coord-1#2
	ctx  context.Context
	end  context.CancelFunc
	dead chan struct{} // closed when it dies

	service   func(method string) (rpcHandler, any) // set if it answers RPCs
	intercept grpc.UnaryServerInterceptor
	http      http.Handler   // set if it serves HTTP
	stop      func()         // shuts it down in an orderly way
	closing   bool           // it takes no more calls
	stopping  bool           // it was asked to stop
	calls     sync.WaitGroup // calls it is answering
	cleanup   []func()       // after its death
}

func (p *process) isDead() bool {
	select {
	case <-p.dead:
		return true
	default:
		return false
	}
}

func (w *World) addNode(name, address string, boot func(p *process)) *node {
	n := &node{name: name, address: address, boot: boot}
	w.mu.Lock()
	w.nodes[name], w.byAddr[address] = n, n
	w.order = append(w.order, n)
	w.mu.Unlock()
	return n
}

// replace starts a new machine for one that won't come back. It has another
// name and no memory of what the old one was doing, but it may be given the
// old one's address, as happens to pods.
func (w *World) replace(n *node) {
	if n.heir == nil {
		address := n.address
		if chance(w.seed, "address", n.name).IntN(2) == 0 {
			address = strings.Replace(n.address, ".3.", fmt.Sprintf(".3%d.", len(w.order)), 1)
		}
		n.heir = w.addNode(n.name+"b", address, n.boot)
	}
	w.up(n)
}

// heir returns the name of the node that has the given one's place now.
func (w *World) heir(name string) string {
	n := w.nodes[name]
	for n != nil && n.heir != nil {
		n = n.heir
	}
	if n == nil {
		return name
	}
	return n.name
}

// up starts the node's component, unless it runs.
func (w *World) up(n *node) {
	for n.heir != nil {
		n = n.heir
	}
	if n.lost || n.proc != nil && !n.proc.isDead() {
		return
	}
	n.incarnation++
	for _, s := range w.sessionsOf(nil) {
		if s.owner.node == n && s.owner.isDead() {
			s.kill() // the machine answers again: it knows nothing of these
		}
	}
	n.gone = false
	ctx, end := context.WithCancel(context.Background())
	p := &process{w: w, node: n, name: fmt.Sprintf("%s#%d", n.name, n.incarnation), ctx: ctx, end: end, dead: make(chan struct{})}
	n.proc = p
	w.say(n.name, "starts")
	n.boot(p)
}

// kill ends a process at once. Its goroutines can't be stopped, but from now
// on nothing they do leaves the process, so nobody can tell. If the whole
// machine vanished, Postgres isn't told that the connections are gone.
func (w *World) kill(p *process, vanished bool) {
	if p == nil || p.isDead() {
		return
	}
	w.mu.Lock()
	p.node.gone = vanished
	w.mu.Unlock()
	close(p.dead)
	p.end()
	w.change(func() { delete(w.listener, p) })
	for _, s := range w.sessionsOf(p) {
		if !vanished && !w.isCut(p.node.name, database) {
			s.kill()
		}
	}
	for _, f := range p.cleanup {
		f()
	}
}

func (w *World) sessionsOf(p *process) []*session {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []*session
	for _, s := range w.sessions {
		if p == nil || s.owner == p {
			out = append(out, s)
		}
	}
	return out
}

// --- the story ---

// trace is everything that happened, in order.
// progress counts what has happened in this process, for the watchdog.
var progress atomic.Int64

type trace struct {
	mu    sync.Mutex
	lines []traceLine
}

type traceLine struct {
	at    time.Duration
	who   string
	what  string
	minor bool // left out of the story
}

func clock(d time.Duration) string {
	return fmt.Sprintf("%02d:%06.3f", int(d.Minutes()), (d % time.Minute).Seconds())
}

func (l traceLine) String() string { return fmt.Sprintf("%s  %-9s %s", clock(l.at), l.who, l.what) }

func (w *World) note(who, what string, minor bool) {
	at := w.since()
	w.trace.mu.Lock()
	defer w.trace.mu.Unlock()
	w.trace.lines = append(w.trace.lines, traceLine{at, who, what, minor})
	progress.Add(1)
}

func (w *World) say(who, format string, args ...any) {
	w.note(who, fmt.Sprintf(format, args...), false)
}
func (w *World) debug(who, format string, args ...any) {
	w.note(who, fmt.Sprintf(format, args...), true)
}

// tell writes down what p notices, unless it is dead: nobody hears it then,
// and what its goroutines still try, and in which order, is chance.
func (p *process) tell(format string, args ...any) {
	if !p.isDead() {
		p.w.debug(p.node.name, format, args...)
	}
}

// sorted returns the lines with those of one moment in a fixed order: which
// of them came first says nothing.
func (t *trace) sorted() []traceLine {
	t.mu.Lock()
	defer t.mu.Unlock()
	lines := slices.Clone(t.lines)
	slices.SortStableFunc(lines, func(a, b traceLine) int {
		return cmp.Or(cmp.Compare(a.at, b.at), strings.Compare(a.who, b.who), strings.Compare(a.what, b.what))
	})
	return lines
}

func (t *trace) digest() string {
	h := sha256.New()
	for _, l := range t.sorted() {
		fmt.Fprintf(h, "%d %s %s\n", l.at, l.who, l.what)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// logger returns a logger that writes to the world's trace.
func (w *World) logger(p *process) *slog.Logger { return slog.New(&logHandler{w: w, p: p}) }

type logHandler struct {
	w     *World
	p     *process
	attrs string
}

func (h *logHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *logHandler) WithGroup(string) slog.Handler            { return h }
func (h *logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	c := *h
	for _, a := range attrs {
		c.attrs += fmt.Sprintf(" %s=%v", a.Key, a.Value)
	}
	return &c
}

func (h *logHandler) Handle(_ context.Context, r slog.Record) error {
	if h.p.isDead() {
		return nil // see tell
	}
	var b strings.Builder
	b.WriteString(r.Message)
	b.WriteString(h.attrs)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
		return true
	})
	// What a dead process still says, nobody hears.
	h.w.note(h.p.node.name, b.String(), r.Level < slog.LevelInfo)
	return nil
}
