// Command failover starts a workflow, kills the leading coordinator while two
// of its steps are running, and shows what happens to the run.
//
// It needs the Docker Compose stack, which starts two coordinators:
//
//	make up
//	go run ./examples/failover
//
// The killed container is started again before the program ends.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

//go:embed ship_order.yaml
var definition []byte

const (
	refresh = 150 * time.Millisecond
	// killAfter is how long both parallel steps have been running when the
	// leader is killed. The shorter one ends before a new leader is elected.
	killAfter = 1500 * time.Millisecond
	giveUp    = 2 * time.Minute
)

func main() {
	url := flag.String("url", env("CONDUCTOR_URL", "http://localhost:8081"), "API URL")
	key := flag.String("api-key", env("CONDUCTOR_API_KEY", "insecure-dev-api-key"), "admin API key")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, giveUp)
	defer cancel()

	d := &demo{c: client.New(*url, *key), steps: map[string]*timing{}}
	err := d.run(ctx)
	if d.killed != "" {
		// Not ctx: the container has to come back after Ctrl+C as well.
		if startErr := docker(context.Background(), "start", d.killed); startErr != nil {
			err = errors.Join(err, startErr)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

type timing struct{ started, finished time.Time }

type demo struct {
	c     *client.Client
	wf    *client.Workflow
	steps map[string]*timing // as seen from here, for the progress bars

	coordinators []string // names, in a fixed order
	leader       string
	epoch        int64

	killed    string // container of the killed leader
	oldLeader string
	oldEpoch  int64
	killedAt  time.Time
	tookOver  time.Time
}

func (d *demo) run(ctx context.Context) error {
	if err := d.findLeader(ctx); err != nil {
		return err
	}
	if len(d.coordinators) < 2 {
		return errors.New("this needs a second coordinator to take over; start the stack with: make up")
	}
	def, err := d.c.ApplyDefinition(ctx, definition)
	if err != nil {
		return err
	}
	d.wf, err = d.c.StartWorkflow(ctx, client.WorkflowRequest{Workflow: def.Name, Input: json.RawMessage(`{"order_id":"1001"}`)})
	if err != nil {
		return err
	}

	fmt.Print("\x1b[2J\x1b[?25l")
	defer fmt.Print("\x1b[?25h")
	for {
		wf, err := d.c.GetWorkflow(ctx, d.wf.ID)
		if err != nil {
			return err
		}
		d.wf = wf
		d.note(time.Now())
		if err := d.findLeader(ctx); err != nil {
			return err
		}
		if d.killed == "" && d.readyToKill() {
			if err := d.killLeader(ctx); err != nil {
				return err
			}
		}
		d.draw()
		// A run can finish only through a leader, so by then there is one.
		if wf.Done() && d.killed != "" && !d.tookOver.IsZero() {
			return d.verdict(ctx)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(refresh):
		}
	}
}

// findLeader reads who leads. After the kill, the dead leader's row stays in
// place until another coordinator replaces it with a higher epoch.
func (d *demo) findLeader(ctx context.Context) error {
	cl, err := d.c.Cluster(ctx)
	if err != nil {
		return err
	}
	if cl.Leader == nil {
		return errors.New("the cluster has no leader yet; try again in a few seconds")
	}
	if d.coordinators == nil {
		for _, co := range cl.Coordinators {
			d.coordinators = append(d.coordinators, co.ID)
		}
	}
	d.leader, d.epoch = cl.Leader.ID, cl.Leader.Epoch
	if d.killed != "" && d.tookOver.IsZero() && d.epoch > d.oldEpoch {
		d.tookOver = time.Now()
	}
	return nil
}

func (d *demo) readyToKill() bool {
	for _, name := range []string{"reserve_stock", "charge_card"} {
		s := d.wf.Step(name)
		if s == nil || s.Status != "RUNNING" || time.Since(d.steps[name].started) < killAfter {
			return false
		}
	}
	return true
}

var containerID = regexp.MustCompile(`^[0-9a-f]{12}$`)

// killLeader sends SIGKILL, so the leader gets no chance to hand over. A
// coordinator's ID starts with its host name, which is its container's ID.
func (d *demo) killLeader(ctx context.Context) error {
	id := short(d.leader)
	if !containerID.MatchString(id) {
		return fmt.Errorf("the leader %q isn't running in a Docker container", d.leader)
	}
	// From before the command, so the time without a leader is never understated.
	killedAt := time.Now()
	if err := docker(ctx, "kill", id); err != nil {
		return err
	}
	d.killed, d.oldLeader, d.oldEpoch, d.killedAt = id, d.leader, d.epoch, killedAt
	return nil
}

func (d *demo) note(now time.Time) {
	for _, s := range d.wf.Steps {
		t := d.steps[s.Name]
		if t == nil {
			t = &timing{}
			d.steps[s.Name] = t
		}
		if t.started.IsZero() && s.Status != "PENDING" {
			t.started = now
		}
		if t.finished.IsZero() && s.Status == "COMPLETED" {
			t.finished = now
		}
	}
}

const (
	reset  = "\x1b[0m"
	bold   = "\x1b[1m"
	dim    = "\x1b[90m"
	red    = "\x1b[31m"
	green  = "\x1b[32m"
	yellow = "\x1b[33m"
)

// draw repaints the whole screen from the top left.
func (d *demo) draw() {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, "  "+format+"\x1b[K\n", args...) }
	b.WriteString("\x1b[H")
	line("")
	line(bold + "COORDINATORS" + reset)
	for _, co := range d.coordinators {
		switch co {
		case d.oldLeader:
			line(red+"✗ %s  killed"+reset, short(co))
		case d.leader:
			line(green+"● %s  leader"+reset+dim+"   epoch %d"+reset, short(co), d.epoch)
		default:
			line(dim+"○ %s  standby"+reset, short(co))
		}
	}
	line("")
	line(bold+"WORKFLOW"+reset+"  %s "+dim+"order 1001"+reset, d.wf.Workflow)
	for _, s := range d.wf.Steps {
		t := d.steps[s.Name]
		switch s.Status {
		case "PENDING":
			line(dim+"· %-14s waiting"+reset, s.Name)
		case "COMPLETED":
			line(green+"✓"+reset+" %-14s "+green+"%s"+reset+dim+" %.1fs"+reset, s.Name, bar(t.finished.Sub(t.started)), t.finished.Sub(t.started).Seconds())
		case "RUNNING":
			line(yellow+"▸"+reset+" %-14s "+yellow+"%s"+reset+dim+" %.1fs"+reset, s.Name, bar(time.Since(t.started)), time.Since(t.started).Seconds())
		default:
			line(red+"✗ %-14s %s"+reset, s.Name, s.Status)
		}
	}
	line("")
	if d.killed != "" {
		line(red+"$ docker kill %s"+reset, d.killed)
		if d.tookOver.IsZero() {
			line("No leader for %.1fs. The workers carry on with their steps.", time.Since(d.killedAt).Seconds())
		} else {
			line(green+"%s took over after %.1fs"+reset+" and picked the run up from Postgres.", short(d.leader), d.tookOver.Sub(d.killedAt).Seconds())
		}
	}
	b.WriteString("\x1b[J")
	fmt.Print(b.String())
}

// verdict counts the attempts of every step: more than one would mean that a
// step was lost and had to run again.
func (d *demo) verdict(ctx context.Context) error {
	done, attempts := 0, 0
	for _, s := range d.wf.Steps {
		if s.Status == "COMPLETED" {
			done++
		}
		list, err := d.c.TaskAttempts(ctx, s.TaskID)
		if err != nil {
			return err
		}
		attempts += len(list)
	}
	total := len(d.wf.Steps)
	fmt.Printf("\n  %s%s%s: %d of %d steps done in %d attempts.", bold, d.wf.Status, reset, done, total, attempts)
	if done == total && attempts == total {
		fmt.Printf(" %sNothing lost, nothing run twice.%s", green, reset)
	}
	fmt.Print("\n\n")
	if d.wf.Status != "COMPLETED" {
		return fmt.Errorf("the workflow ended as %s: %s", d.wf.Status, d.wf.ErrorMessage)
	}
	return nil
}

// bar is four characters long for each second.
func bar(took time.Duration) string { return strings.Repeat("━", 1+int(took.Seconds()*4)) }

// short is the host name in a coordinator's ID, HOST/ADDRESS.
func short(id string) string { return strings.SplitN(id, "/", 2)[0] }

func docker(ctx context.Context, args ...string) error {
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
