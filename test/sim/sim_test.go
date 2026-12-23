package sim

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
)

var (
	seedFlag   = flag.Uint64("seed", 0, "run only this seed, and tell its story with -v")
	seedsFlag  = flag.Int("seeds", 12, "how many seeds to run")
	fromFlag   = flag.Uint64("from", 1, "the first of them")
	keepFlag   = flag.String("keep", "", "with -seed: keep only these faults of its storm, e.g. 3,5 (or none)")
	shrinkFlag = flag.Bool("shrink", true, "leave out the faults a failure doesn't need")
	recordFlag = flag.String("record", "", "with -seed: write everything that happens to this file")
)

// jobEnv tells a child process what to run. Every world gets a process with a
// single thread, so that goroutines which are ready at the same moment run in
// the same order each time, and random IDs (which are global) repeat.
const jobEnv = "CONDUCTOR_SIM_JOB"

type childJob struct {
	DSN, Template string
	Seed          uint64
	Keep          []int // nil is all of them
	Story         bool
	Trace         string
}

// TestSimulation runs the seeds and reports every promise they break.
func TestSimulation(t *testing.T) {
	dsn, template := simDatabase(t)
	if *seedFlag != 0 {
		r, err := runChild(childJob{DSN: dsn, Template: template, Seed: *seedFlag, Keep: parseKeep(t, *keepFlag), Story: true, Trace: *recordFlag})
		if err != nil {
			t.Fatal(err)
		}
		if testing.Verbose() {
			fmt.Println(strings.Join(r.Story, "\n"))
		}
		t.Logf("seed %d: %s", r.Seed, summary(r))
		if len(r.Violations) > 0 {
			t.Error(failure(r))
		}
		return
	}

	seeds := make(chan uint64)
	go func() {
		defer close(seeds)
		for i := range *seedsFlag {
			seeds <- *fromFlag + uint64(i)
		}
	}()
	began := time.Now()
	var mu sync.Mutex
	var failed []*Report
	var lasted time.Duration
	ran, faults, attempts, calls, late, leaders, conns := 0, 0, 0, 0, 0, 0, 0
	var wg sync.WaitGroup
	for range parallel(dsn) {
		wg.Go(func() {
			for seed := range seeds {
				r, err := runChild(childJob{DSN: dsn, Template: template, Seed: seed})
				mu.Lock()
				if err != nil {
					t.Error(err)
				} else {
					conns = max(conns, r.Conns)
					if testing.Verbose() {
						t.Logf("seed %d: %d broken; %s", r.Seed, len(r.Violations), summary(r))
						if len(r.Violations) > 0 {
							t.Logf("seed %d: the first is %v", r.Seed, r.Violations[0])
						}
					}
					ran++
					lasted += r.Lasted
					faults += len(r.Plan.Faults)
					attempts += r.Attempts
					calls += r.Calls
					late += r.Late
					leaders += r.Leaders
					if len(r.Violations) > 0 {
						failed = append(failed, r)
					}
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	t.Logf("%d seeds: %v of virtual time in %v, %d faults, %d leaders, %d attempts at tasks, %d calls of steps (%d late writes refused), %d connections at most, %d seeds failed",
		ran, lasted.Round(time.Minute), time.Since(began).Round(time.Second), faults, leaders, attempts, calls, late, conns, len(failed))

	slices.SortFunc(failed, func(a, b *Report) int { return int(a.Seed) - int(b.Seed) })
	for i, r := range failed {
		if i < 3 && *shrinkFlag {
			r = shrink(childJob{DSN: dsn, Template: template}, r)
		}
		t.Error(failure(r))
	}
}

// TestSameSeedSameRun: a seed is only worth something if it gives the same run
// again, down to the last message.
func TestSameSeedSameRun(t *testing.T) {
	if *seedFlag != 0 {
		t.Skip("only for all seeds")
	}
	if raceDetector {
		t.Skip("with the race detector, Go shuffles goroutines on purpose")
	}
	dsn, template := simDatabase(t)
	var wg sync.WaitGroup
	turns := make(chan struct{}, parallel(dsn))
	for _, seed := range []uint64{*fromFlag, *fromFlag + 1, *fromFlag + 2} {
		wg.Go(func() {
			turns <- struct{}{}
			defer func() { <-turns }()
			var files []string
			var digests []string
			for i := range 2 {
				file := filepath.Join(t.TempDir(), strconv.Itoa(i))
				r, err := runChild(childJob{DSN: dsn, Template: template, Seed: seed, Trace: file})
				if err != nil {
					t.Error(err)
					return
				}
				files, digests = append(files, file), append(digests, r.Digest)
			}
			if digests[0] != digests[1] {
				t.Errorf("seed %d gave two different runs:\n%s", seed, firstDifference(files[0], files[1]))
			}
		})
	}
	wg.Wait()
}

func firstDifference(a, b string) string {
	x, _ := os.ReadFile(a)
	y, _ := os.ReadFile(b)
	xs, ys := strings.Split(string(x), "\n"), strings.Split(string(y), "\n")
	for i := range min(len(xs), len(ys)) {
		if xs[i] != ys[i] {
			return strings.Join(xs[max(0, i-8):i], "\n") + "\n- " + strings.Join(xs[i:min(i+4, len(xs))], "\n- ") +
				"\n+ " + strings.Join(ys[i:min(i+4, len(ys))], "\n+ ")
		}
	}
	return fmt.Sprintf("one has %d lines, the other %d", len(xs), len(ys))
}

func summary(r *Report) string {
	return fmt.Sprintf("%s; %v in %v; %d faults, %d leaders, %d tasks, %d runs, %d attempts, %d programs, %d calls (%d late), %d events; digest %s",
		r.Shape, r.Lasted.Round(time.Second), r.Real.Round(100*time.Millisecond), len(r.Plan.Faults), r.Leaders, r.Tasks, r.Runs, r.Attempts, r.Programs, r.Calls, r.Late, r.Events, r.Digest)
}

// failure explains what broke, and how to see it again.
func failure(r *Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed %d broke a promise:\n", r.Seed)
	for i, v := range r.Violations {
		if i == 8 {
			fmt.Fprintf(&b, "  ... and %d more\n", len(r.Violations)-i)
			break
		}
		fmt.Fprintf(&b, "  %v\n", v)
	}
	fmt.Fprintf(&b, "the storm (%s):\n%v\n", r.Shape, r.Plan)
	again := fmt.Sprintf("go test ./test/sim -v -run TestSimulation -seed %d", r.Seed)
	if full := makePlan(r.Seed, makeShape(r.Seed)); len(full.Faults) != len(r.Plan.Faults) {
		numbers := "none"
		for i, f := range r.Plan.Faults {
			if i == 0 {
				numbers = ""
			} else {
				numbers += ","
			}
			numbers += strconv.Itoa(f.N)
		}
		again += " -keep " + numbers
	}
	fmt.Fprintf(&b, "again: %s", again)
	return b.String()
}

// shrink leaves out one fault after another for as long as the run still
// breaks the same rule, so that what is left is what it takes.
func shrink(job childJob, r *Report) *Report {
	rule := r.Violations[0].Rule
	for again := true; again && len(r.Plan.Faults) > 0; {
		again = false
		results := make([]*Report, len(r.Plan.Faults))
		limit := make(chan struct{}, parallel(job.DSN))
		var wg sync.WaitGroup
		for i := range r.Plan.Faults {
			wg.Go(func() {
				limit <- struct{}{}
				defer func() { <-limit }()
				j := job
				j.Seed, j.Keep = r.Seed, []int{}
				for k, f := range r.Plan.Faults {
					if k != i {
						j.Keep = append(j.Keep, f.N)
					}
				}
				results[i], _ = runChild(j)
			})
		}
		wg.Wait()
		for _, s := range results {
			if s != nil && slices.ContainsFunc(s.Violations, func(v Violation) bool { return v.Rule == rule }) {
				r, again = s, true
				break
			}
		}
	}
	return r
}

func parseKeep(t *testing.T, s string) []int {
	if s == "" {
		return nil
	}
	keep := []int{}
	if s == "none" {
		return keep
	}
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(f)
		if err != nil {
			t.Fatalf("-keep %s: %v", s, err)
		}
		keep = append(keep, n)
	}
	return keep
}

// --- processes ---

// parallel is how many worlds to run at once: one per two processors, and no
// more than Postgres has connections for.
func parallel(dsn string) int {
	n := max(1, runtime.NumCPU()/2)
	conn, err := sql.Open("postgres", dsn)
	if err != nil {
		return n
	}
	defer conn.Close()
	most := 100
	_ = conn.QueryRow(`SELECT current_setting('max_connections')::int`).Scan(&most)
	return max(1, min(n, 8, most/45)) // a world has been seen to open 44
}

// simDatabase returns the test server and the name of a migrated database to
// copy, which is dropped with the test.
func simDatabase(t *testing.T) (dsn, template string) {
	t.Helper()
	dsn = os.Getenv("CONDUCTOR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("CONDUCTOR_TEST_DATABASE_URL is not set")
	}
	template = templatePrefix + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := createTemplate(t.Context(), dsn, template); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dropDatabase(context.Background(), dsn, template); err != nil {
			t.Log(err)
		}
	})
	return dsn, template
}

// runChild runs one world in a process of its own.
func runChild(job childJob) (*Report, error) {
	b, err := json.Marshal(job)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), jobEnv+"="+string(b), "GOMAXPROCS=1", "GODEBUG=asyncpreemptoff=1")
	var other strings.Builder
	cmd.Stderr = &other
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	var report *Report
	in := bufio.NewReader(out)
	for {
		line, readErr := in.ReadString('\n')
		if text, ok := strings.CutPrefix(line, "REPORT "); ok {
			report = &Report{}
			if err := json.Unmarshal([]byte(text), report); err != nil {
				return nil, err
			}
		} else {
			other.WriteString(line)
		}
		if readErr != nil {
			break
		}
	}
	if err := cmd.Wait(); err != nil || report == nil {
		text := other.String()
		if len(text) > 400000 {
			text = text[:400000] + "\n..."
		}
		return nil, fmt.Errorf("the simulation itself failed at seed %d: %w\n%s", job.Seed, err, text)
	}
	return report, nil
}

// TestChild is the inside of those processes.
func TestChild(t *testing.T) {
	text := os.Getenv(jobEnv)
	if text == "" {
		t.Skip("only for the other tests")
	}
	var job childJob
	if err := json.Unmarshal([]byte(text), &job); err != nil {
		t.Fatal(err)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	b, err := json.Marshal(simulate(t, job))
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("REPORT %s\n", b)
}

// simulate runs one world.
func simulate(t *testing.T, job childJob) *Report {
	began, seed := time.Now(), job.Seed
	name := fmt.Sprintf("%s_%d_%d", strings.Replace(job.Template, "template_", "", 1), seed, os.Getpid())
	admin, err := sql.Open("postgres", job.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	// Two copies of a template can't start at the same moment.
	if _, err := admin.Exec(`SELECT pg_advisory_lock(20000101)`); err != nil {
		t.Fatal(err)
	}
	admin.SetMaxOpenConns(1)
	_, err = admin.Exec(`CREATE DATABASE ` + name + ` TEMPLATE ` + job.Template)
	_, _ = admin.Exec(`SELECT pg_advisory_unlock(20000101)`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := dropDatabase(context.Background(), job.DSN, name); err != nil {
			t.Error(err)
		}
	}()

	pg, err := openPostgres(withDatabase(job.DSN, name, simParams(seed)))
	if err != nil {
		t.Fatal(err)
	}
	defer pg.close()
	uuid.SetRand(rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), byte(seed >> 16), byte(seed >> 24), 1}))
	defer uuid.SetRand(nil)

	plan := makePlan(seed, makeShape(seed))
	if job.Keep != nil {
		plan = plan.only(job.Keep)
	}
	stop := watchdog(seed)
	defer stop()
	var r *Report
	synctest.Test(t, func(*testing.T) {
		w := newWorld(seed, pg, plan)
		r = w.run()
		if job.Story {
			r.Story = w.story(false)
		}
		if job.Trace != "" {
			if err := os.WriteFile(job.Trace, []byte(strings.Join(w.story(true), "\n")+"\n"), 0o644); err != nil {
				panic(err)
			}
		}
	})
	r.Real, r.Conns = time.Since(began), len(pg.all)
	return r
}

// watchdog ends the process with every goroutine's stack if nothing happens in
// a world for long: then something waits in a way that stops the virtual clock.
func watchdog(seed uint64) (stop func()) {
	done := make(chan struct{})
	go func() {
		last := progress.Load()
		for {
			select {
			case <-done:
				return
			case <-time.After(30 * time.Second):
			}
			now := progress.Load()
			if now == last {
				buf := make([]byte, 4<<20)
				fmt.Fprintf(os.Stderr, "seed %d hangs\n%s\n", seed, buf[:runtime.Stack(buf, true)])
				os.Exit(3)
			}
			last = now
		}
	}()
	return func() { close(done) }
}
