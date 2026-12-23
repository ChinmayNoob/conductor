package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// Plan is a run's storm: every fault, decided before the run starts.
type Plan struct {
	Faults []Fault
	Until  time.Duration // when the last one has passed
	Skew   time.Duration // how far Postgres' clock is off, all the time
}

// Fault is one thing that goes wrong for a while.
type Fault struct {
	N      int           // its number in the seed's plan
	At     time.Duration // when it begins
	For    time.Duration // how long it lasts
	Kind   string
	Target string // a node, "leader" (whoever leads then) or "postgres"
	Other  string // for cuts, the other side; a cut goes both ways unless
	OneWay bool   // only what Target sends to Other is lost
}

func (f Fault) String() string {
	what := map[string]string{
		"crash":    "%s crashes",
		"vanish":   "the machine of %s loses power",
		"restart":  "%s is shut down",
		"replace":  "%s is lost for good; another takes its place",
		"freeze":   "%s freezes",
		"stall":    "%s freezes in the middle of a step",
		"slow":     "%s is very slow",
		"flaky":    "%s keeps losing connections",
		"postgres": "%s restarts",
		"lock":     "%s loses the connection that makes it the leader",
		"cut":      "%s is cut off from " + f.Other,
	}[f.Kind]
	if f.OneWay {
		what = "nothing %s sends reaches " + f.Other
	}
	lasts := " for %v"
	if f.Kind == "replace" {
		lasts = " after %v"
	}
	return fmt.Sprintf("[%d] %s  "+what+lasts, f.N, clock(f.At), f.Target, f.For.Round(100*time.Millisecond))
}

const (
	stormBegins = 8 * time.Second
	stormEnds   = 150 * time.Second
)

// makePlan decides what goes wrong. Each seed leaves out some kinds of
// faults: trouble of one kind hides behind trouble of another when every run
// has all of them.
func makePlan(seed uint64, shape shape) Plan {
	r := chance(seed, "storm")
	if r.IntN(15) == 0 {
		return Plan{} // a calm day: then nothing may run twice
	}
	var p Plan
	if r.IntN(3) == 0 {
		p.Skew = time.Duration(r.Int64N(int64(8*time.Second)) - int64(4*time.Second)).Round(time.Millisecond)
	}
	var kinds []string
	for _, k := range []string{"crash", "crash", "vanish", "replace", "restart", "freeze", "slow", "flaky", "postgres", "lock", "lock", "cut", "cut", "cut"} {
		if r.IntN(3) > 0 {
			kinds = append(kinds, k)
		}
	}
	if len(kinds) == 0 {
		kinds = []string{"crash"}
	}
	for range 2 + r.IntN(9) {
		f := Fault{
			At:   stormBegins + time.Duration(r.Int64N(int64(stormEnds-stormBegins-20*time.Second))),
			For:  time.Second + time.Duration(r.ExpFloat64()*float64(12*time.Second)),
			Kind: kinds[r.IntN(len(kinds))],
		}
		if (f.Kind == "cut" || f.Kind == "freeze") && r.IntN(4) == 0 {
			f.For += 30 * time.Second // long enough to be taken for dead
		}
		f.At, f.For = f.At.Round(time.Millisecond), min(f.For, stormEnds-f.At).Round(time.Millisecond)
		f.Target = pickTarget(r, shape)
		switch f.Kind {
		case "postgres":
			f.Target = database
			f.For = min(f.For, 15*time.Second)
		case "lock":
			f.Target, f.For = "leader", time.Second
		case "replace":
			f.Target = fmt.Sprintf("worker-%d", 1+r.IntN(len(shape.slots)))
		case "slow":
			if r.IntN(3) == 0 {
				f.Target = database
			}
		case "cut":
			f.Other = database
			if r.IntN(2) == 0 {
				f.Other = pickTarget(r, shape)
				if f.Other == f.Target {
					f.Other = database
				}
			}
			f.OneWay = r.IntN(3) == 0
		}
		p.Faults = append(p.Faults, f)
	}
	// Chance hardly ever freezes a process with code just while it does a step,
	// and for so long that another one gets the run. But that is what fencing
	// is for, so it is arranged.
	if r.IntN(2) == 0 {
		p.Faults = append(p.Faults, Fault{Kind: "stall", Target: "whoever is busy with code",
			At:  stormBegins + time.Duration(r.Int64N(int64(stormEnds-stormBegins-80*time.Second))).Round(time.Millisecond),
			For: 32*time.Second + time.Duration(r.Int64N(int64(15*time.Second))).Round(time.Millisecond)})
	}
	slices.SortStableFunc(p.Faults, func(a, b Fault) int { return int(a.At - b.At) })
	for i := range p.Faults {
		p.Faults[i].N = i + 1
		p.Until = max(p.Until, p.Faults[i].At+p.Faults[i].For)
	}
	return p
}

func pickTarget(r *rand.Rand, s shape) string {
	switch n := r.IntN(12); {
	case n < 4:
		return "leader"
	case n < 5:
		return fmt.Sprintf("coord-%d", 1+r.IntN(s.coordinators))
	case n < 9:
		return fmt.Sprintf("worker-%d", 1+r.IntN(len(s.slots)))
	case n < 11:
		return fmt.Sprintf("code-%d", 1+r.IntN(s.code))
	}
	return fmt.Sprintf("api-%d", 1+r.IntN(s.apis))
}

// only keeps the faults with these numbers.
func (p Plan) only(numbers []int) Plan {
	p.Faults = slices.DeleteFunc(slices.Clone(p.Faults), func(f Fault) bool { return !slices.Contains(numbers, f.N) })
	return p
}

func (p Plan) String() string {
	if len(p.Faults) == 0 && p.Skew == 0 {
		return "  nothing goes wrong"
	}
	var b strings.Builder
	if p.Skew != 0 {
		fmt.Fprintf(&b, "  [clock] postgres' clock is off by %v\n", p.Skew)
	}
	for _, f := range p.Faults {
		fmt.Fprintf(&b, "  %v\n", f)
	}
	return strings.TrimRight(b.String(), "\n")
}

// strike makes a fault happen, and undoes it when its time is over.
func (w *World) strike(f Fault) {
	resolve := func(name string) string {
		if name != "leader" {
			return name
		}
		rows := w.query(`SELECT COALESCE(coordinator_id, '') FROM coordinator_leader`)
		if rows[0][0] == "" {
			return "coord-1"
		}
		return rows[0][0]
	}
	if f.Kind == "stall" {
		if f.Target = w.busyWithCode(20 * time.Second); f.Target == "" {
			return
		}
	}
	target, other := w.heir(resolve(f.Target)), w.heir(resolve(f.Other))
	f.Target, f.Other = target, other
	if target == other {
		return
	}
	w.say("STORM", "%v", f)
	n := w.nodes[target]
	calm := func() {}
	count := func(m map[string]int) {
		w.change(func() { m[target]++ })
		calm = func() { w.change(func() { m[target]-- }) }
	}

	switch f.Kind {
	case "crash", "vanish":
		w.kill(n.proc, f.Kind == "vanish")
		calm = func() { w.up(n) }
	case "replace":
		w.kill(n.proc, true)
		n.lost = true
		calm = func() { w.replace(n) }
	case "restart":
		p := n.proc
		if p == nil || p.isDead() || p.stopping {
			return
		}
		p.stopping = true
		p.stop()
		w.kill(p, false)
		calm = func() { w.up(n) }
	case "freeze", "stall":
		count(w.frozen)
		thaw := calm
		calm = func() { thaw(); w.endAbandoned() }
	case "slow":
		count(w.slow)
	case "flaky":
		count(w.flaky)
	case "postgres":
		w.change(func() { w.pgDown = true })
		for _, s := range w.sessionsOf(nil) {
			s.kill()
		}
		calm = func() { w.change(func() { w.pgDown = false }) }
	case "lock":
		for _, s := range w.sessionsOf(n.proc) {
			if s.idleFor > 0 { // see LeaderSession.TryAcquire
				s.kill()
			}
		}
	case "cut":
		w.change(func() {
			w.cut[[2]string{target, other}]++
			if !f.OneWay {
				w.cut[[2]string{other, target}]++
			}
		})
		calm = func() {
			w.change(func() {
				w.cut[[2]string{target, other}]--
				if !f.OneWay {
					w.cut[[2]string{other, target}]--
				}
			})
			w.endAbandoned()
		}
	}
	<-w.alarm(f.For).C
	calm()
	w.say("STORM", "[%d] is over: %s", f.N, target)
}
