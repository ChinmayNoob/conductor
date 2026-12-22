//go:build e2e

package e2e

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// watched is what a watcher of a run saw, in order.
type watched struct {
	log  []string          // "step=STATUS" and "step> text"
	text map[string]string // by step (and "undo step"): all it wrote
	n    map[string]int    // by step: in how many pieces
	at   map[string]time.Time
}

func watch(t *testing.T, c *client.Client, id string) (*client.Workflow, watched) {
	t.Helper()
	w := watched{text: map[string]string{}, n: map[string]int{}, at: map[string]time.Time{}}
	status := map[string]string{}
	wf, err := c.WatchWorkflow(ctxTimeout(t, time.Minute), id, client.WatchOptions{
		Run: func(wf *client.Workflow) {
			for _, st := range wf.Steps {
				if s := st.Progress(); s != status[st.Name] {
					status[st.Name] = s
					w.log = append(w.log, st.Name+"="+s)
					w.at[st.Name+"="+s] = time.Now()
				}
			}
		},
		Output: func(o client.TaskOutput) {
			who := o.Step
			if o.Undo {
				who = "undo " + who
			}
			w.text[who] += o.Text
			w.n[who]++
			w.log = append(w.log, who+"> "+o.Text)
			if _, said := w.at[who+">"]; !said {
				w.at[who+">"] = time.Now()
			}
		},
	})
	if err != nil {
		t.Fatalf("watching: %v (saw %v)", err, w.log)
	}
	return wf, w
}

func (w watched) before(t *testing.T, first, then string) {
	t.Helper()
	a, b := -1, -1
	for i, l := range w.log {
		if a < 0 && strings.HasPrefix(l, first) {
			a = i
		}
		if b < 0 && strings.HasPrefix(l, then) {
			b = i
		}
	}
	if a < 0 || b < 0 || a > b {
		t.Errorf("want %q before %q, saw %v", first, then, w.log)
	}
}

// A run's watcher sees the output of its steps while they run, the end of
// each, and the undoing.
func TestWatchedRunShowsStepsAndOutputLive(t *testing.T) {
	c := newClient(t)
	name := uniqueName("watched")
	applyDefinition(t, c, fmt.Sprintf(`
name: %s
steps:
  - name: slow
    run: echo "erste Zeile ü"; sleep 2; echo last
    compensate: echo undoing; sleep 1
  - name: quick
    depends_on: [slow]
    run: echo blink; sleep 1
  - name: bad
    depends_on: [quick]
    retries: 0
    run: echo no; sleep 1; exit 1
`, name))
	wf, saw := watch(t, c, startWorkflow(t, c, name, nil).ID)
	if wf.Status != "FAILED" {
		t.Fatalf("status %s", wf.Status)
	}
	for who, want := range map[string]string{
		"slow": "erste Zeile ü\nlast\n", "quick": "blink\n", "bad": "no\n", "undo slow": "undoing\n",
	} {
		if saw.text[who] != want {
			t.Errorf("%s wrote %q, want %q", who, saw.text[who], want)
		}
	}
	saw.before(t, "slow> erste", "slow=COMPLETED")
	saw.before(t, "quick> blink", "quick=COMPLETED")
	saw.before(t, "bad=FAILED", "slow=COMPENSATED")
	if early := saw.at["slow=COMPLETED"].Sub(saw.at["slow>"]); early < time.Second {
		t.Errorf("the first line came %v before the end of a step that sleeps for two seconds after it", early)
	}

	// Later there is only its state to tell.
	time.Sleep(16 * time.Second)
	again, late := watch(t, c, wf.ID)
	if again.Status != "FAILED" || len(late.text) != 0 {
		t.Errorf("watching a finished run: %s, output %v", again.Status, late.text)
	}
}

// What a model writes can be read while it writes.
func TestWatchedAgentWritesWordByWord(t *testing.T) {
	needMockLLM(t)
	c := newClient(t)
	name := uniqueName("writing")
	applyDefinition(t, c, fmt.Sprintf(`
name: %s
steps:
  - name: think
    agent:
      prompt: '[[mock: {"tool_calls": [[{"name": "look"}]], "answer": "one two three four five six seven eight nine ten", "word_ms": 150}]] go'
      tools:
        - name: look
          description: Look
          run: echo looking
`, name))
	wf, saw := watch(t, c, startWorkflow(t, c, name, nil).ID)
	if wf.Status != "COMPLETED" {
		t.Fatalf("status %s: %s", wf.Status, wf.ErrorMessage)
	}
	if got, want := saw.text["think"], "calling looklooking\none two three four five six seven eight nine ten"; got != want {
		t.Errorf("the agent wrote %q, want %q", got, want)
	}
	if saw.n["think"] < 5 {
		t.Errorf("its answer of a second and a half came in %d pieces", saw.n["think"])
	}
	if a := wf.Step("think").Agent; a == nil || a.Turn != 2 || a.ToolCalls != 1 {
		t.Errorf("agent state %+v, want turn 2 after one tool call", a)
	}
}

func TestWatchedListCountsItsItems(t *testing.T) {
	c := newClient(t)
	name := uniqueName("list")
	applyDefinition(t, c, fmt.Sprintf(`
name: %s
steps:
  - name: each
    for_each: [a, b, c]
    env: {ITEM: "${{ item }}"}
    run: echo "got $ITEM"
`, name))
	_, saw := watch(t, c, startWorkflow(t, c, name, nil).ID)
	for _, item := range []string{"a", "b", "c"} {
		if strings.Count(saw.text["each"], "got "+item+"\n") != 1 {
			t.Errorf("output %q, want each item once", saw.text["each"])
		}
	}
	saw.before(t, "each>", "each=COMPLETED 3/3")
}

// Output that isn't text arrives as it is stored, and none of it gets lost.
func TestWatchedOutputThatIsNotText(t *testing.T) {
	c := newClient(t)
	name := uniqueName("bytes")
	applyDefinition(t, c, fmt.Sprintf(`
name: %s
steps:
  - name: a
    run: printf '\377\377\377abc'; sleep 1; printf 'defghi'; sleep 1; echo .
`, name))
	wf, saw := watch(t, c, startWorkflow(t, c, name, nil).ID)
	task, err := c.GetTask(ctxTimeout(t, 10*time.Second), wf.Step("a").TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if saw.text["a"] != "???abcdefghi.\n" || task.Output != saw.text["a"] {
		t.Errorf("watched %q, stored %q", saw.text["a"], task.Output)
	}
}

func TestWatchNeedsTheRunsNamespace(t *testing.T) {
	c := newClient(t)
	name := uniqueName("private")
	applyDefinition(t, c, fmt.Sprintf("name: %s\nsteps:\n  - name: a\n    run: 'true'\n", name))
	run := startWorkflow(t, c, name, nil)
	get := func(path, key string) (int, string) {
		req, _ := http.NewRequest(http.MethodGet, apiURL+path, nil)
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, _ := get("/v1/workflows/"+run.ID+"/events", "wrong"); code != http.StatusUnauthorized {
		t.Errorf("with a wrong key: %d", code)
	}
	if code, _ := get("/v1/workflows/00000000-0000-0000-0000-000000000000/events", apiKey); code != http.StatusNotFound {
		t.Errorf("a run that doesn't exist: %d", code)
	}
	if _, err := c.WithNamespace("kube-elsewhere").WatchWorkflow(ctxTimeout(t, 10*time.Second), run.ID, client.WatchOptions{}); err == nil {
		t.Error("another namespace could watch the run")
	}
	waitWorkflow(t, c, run.ID, 20*time.Second)
	code, body := get("/v1/workflows/"+run.ID+"/events", apiKey)
	if code != http.StatusOK || !strings.HasPrefix(body, "event: run\ndata: {") || !strings.HasSuffix(body, "\n\n") {
		t.Errorf("a finished run's stream: %d %q", code, body)
	}
}
