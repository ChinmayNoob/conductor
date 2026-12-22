//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

func items(t *testing.T, c *client.Client, run, step string) []client.StepItem {
	t.Helper()
	got, err := c.StepItems(ctxTimeout(t, 10*time.Second), run, step)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func itemStatuses(items []client.StepItem) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.Status
	}
	return out
}

// A list made by one step is worked through by the next, a few items at a
// time, and a third gets every result in order.
func TestForEach(t *testing.T) {
	c := newClient(t)
	name := uniqueName("fan-out")
	applyDefinition(t, c, `
name: `+name+`
steps:
  - name: find
    run: |
      echo 'files=[{"path": "a b.txt", "size": 3}, {"path": "$(id).txt", "size": 40}, {"path": "c.txt", "size": 5}, {"path": "d.txt", "size": 6}, {"path": "e.txt", "size": 7}]' >> "$CONDUCTOR_OUTPUT"
  - name: measure
    depends_on: [find]
    for_each: ${{ steps.find.outputs.files }}
    max_parallel: 2
    env: {TWICE: "${{ item.size }}${{ item.size }}"}
    run: |
      sleep 0.3
      echo "path=$ITEM_PATH" >> "$CONDUCTOR_OUTPUT"
      echo "at=$ITEM_INDEX:$TWICE" >> "$CONDUCTOR_OUTPUT"
  - name: nothing
    for_each: []
    run: exit 1
  - name: report
    depends_on: [measure, nothing]
    env: {PATHS: "${{ steps.measure.outputs.path }}", AT: "${{ steps.measure.outputs.at }}", N: "${{ steps.measure.outputs.item_count }}", NONE: "${{ steps.nothing.outputs.path }}"}
    run: |
      echo "got=$PATHS $AT $N $NONE" >> "$CONDUCTOR_OUTPUT"
`)
	run := startWorkflow(t, c, name, nil).ID
	busiest := 0
	ctx := ctxTimeout(t, time.Minute)
	for {
		wf, err := c.GetWorkflow(ctx, run)
		if err != nil {
			t.Fatal(err)
		}
		busiest = max(busiest, wf.Step("measure").Items["RUNNING"])
		if wf.Done() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	wf := waitWorkflow(t, c, run, time.Minute)
	want := `["a b.txt","$(id).txt","c.txt","d.txt","e.txt"] ["0:33","1:4040","2:55","3:66","4:77"] 5 []`
	if wf.Status != "COMPLETED" || wf.Step("report").Outputs["got"] != want {
		t.Fatalf("workflow %s (%s): report got %s\nwant %s", wf.Status, wf.ErrorMessage, wf.Step("report").Outputs["got"], want)
	}
	if busiest != 2 {
		t.Errorf("at most %d items ran at once, want 2", busiest)
	}
	if got := items(t, c, run, "measure"); len(got) != 5 || got[3].Outputs["path"] != "d.txt" || got[3].TaskID == "" {
		t.Errorf("items %+v", got)
	}
}

// When an item fails for good, those that run are stopped, those that are
// done are undone with their own outputs, and only then the step before.
func TestForEachUndoesWhatItDid(t *testing.T) {
	c := newClient(t)
	name := uniqueName("fan-out-undo")
	applyDefinition(t, c, `
name: `+name+`
defaults: {retries: 0}
steps:
  - {name: before, run: "true", compensate: "true"}
  - name: charge
    depends_on: [before]
    for_each: [ada, bob, bad, slow, late]
    max_parallel: 4
    run: |
      case "$ITEM" in
        bad) sleep 1.5; exit 3;;
        slow) sleep 60;;
      esac
      echo "receipt=r-$ITEM" >> "$CONDUCTOR_OUTPUT"
    compensate: |
      echo "refunding $OUTPUT_RECEIPT of $ITEM"
      sleep 0.5
`)
	run := startWorkflow(t, c, name, nil).ID
	wf := waitWorkflow(t, c, run, 90*time.Second)
	if wf.Status != "FAILED" || wf.Step("charge").Status != "FAILED" || wf.Step("before").Status != "COMPENSATED" {
		t.Fatalf("workflow %s (%s), steps %+v", wf.Status, wf.ErrorMessage, wf.Steps)
	}
	got := items(t, c, run, "charge")
	statuses := itemStatuses(got)
	// "late" may have started when ada or bob made room.
	if want := []string{"COMPENSATED", "COMPENSATED", "FAILED", "CANCELLED"}; !slices.Equal(statuses[:4], want) || statuses[4] != "COMPENSATED" && statuses[4] != "SKIPPED" {
		t.Fatalf("items %v, want %v and COMPENSATED or SKIPPED", statuses, want)
	}
	ctx := ctxTimeout(t, 20*time.Second)
	undo, err := c.GetTask(ctx, got[1].CompensationTaskID)
	if err != nil {
		t.Fatal(err)
	}
	if undo.Output != "refunding r-bob of bob\n" {
		t.Errorf("bob's compensation printed %q", undo.Output)
	}
	before, err := c.GetTask(ctx, wf.Step("before").CompensationTaskID)
	if err != nil {
		t.Fatal(err)
	}
	if before.StartedAt.Before(*undo.CompletedAt) {
		t.Errorf("the step before was undone at %s, while an item was until %s", before.StartedAt, undo.CompletedAt)
	}
}

// Some failures can be lived with, and a run can be cancelled halfway.
func TestForEachToleratesAndCancels(t *testing.T) {
	c := newClient(t)
	tolerant, long := uniqueName("tolerant"), uniqueName("long")
	applyDefinition(t, c, `
name: `+tolerant+`
steps:
  - name: visit
    for_each: [1, 2, 3]
    max_failures: 1
    retries: 0
    run: |
      [ "$ITEM" != 2 ] || exit 1
      echo "page=$ITEM" >> "$CONDUCTOR_OUTPUT"
`)
	applyDefinition(t, c, `
name: `+long+`
steps:
  - {name: wait, for_each: [0, 60, 60, 60, 60], max_parallel: 3, run: sleep $ITEM, compensate: "true"}
`)
	first, second := startWorkflow(t, c, tolerant, nil).ID, startWorkflow(t, c, long, nil).ID
	wf := waitWorkflow(t, c, first, time.Minute)
	out := wf.Step("visit").Outputs
	if wf.Status != "COMPLETED" || out["page"] != `["1",null,"3"]` || out["failed_items"] != "[1]" {
		t.Errorf("workflow %s (%s), outputs %v", wf.Status, wf.ErrorMessage, out)
	}

	ctx := ctxTimeout(t, 30*time.Second)
	for {
		wf, err := c.GetWorkflow(ctx, second)
		if err != nil {
			t.Fatal(err)
		}
		if wf.Step("wait").Items["COMPLETED"] == 1 && wf.Step("wait").Items["RUNNING"] == 3 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, err := c.CancelWorkflow(ctx, second); err != nil {
		t.Fatal(err)
	}
	wf = waitWorkflow(t, c, second, 30*time.Second)
	got := itemStatuses(items(t, c, second, "wait"))
	if want := []string{"COMPENSATED", "CANCELLED", "CANCELLED", "CANCELLED", "SKIPPED"}; wf.Status != "CANCELLED" || !slices.Equal(got, want) {
		t.Errorf("workflow %s, items %v, want CANCELLED and %v", wf.Status, got, want)
	}
}

// Every item can be an agent of its own.
func TestForEachAgent(t *testing.T) {
	needMockLLM(t)
	c := newClient(t)
	name := uniqueName("agents")
	applyDefinition(t, c, `
name: `+name+`
steps:
  - name: research
    for_each: [ada, bob]
    type: agent
    agent:
      prompt: |
        Look up ${{ item }}. [[mock: {"tool_calls": [[{"name": "look", "arguments": {}}]], "answer": "${{ item }} is fine"}]]
      tools: [{name: look, run: 'echo "looking up $ITEM"'}]
`)
	run := startWorkflow(t, c, name, nil).ID
	wf := waitWorkflow(t, c, run, time.Minute)
	if wf.Status != "COMPLETED" || wf.Step("research").Outputs["answer"] != `["ada is fine","bob is fine"]` {
		t.Fatalf("workflow %s (%s), outputs %v", wf.Status, wf.ErrorMessage, wf.Step("research").Outputs)
	}
	for _, it := range items(t, c, run, "research") {
		agent, err := c.GetAgentRun(ctxTimeout(t, 10*time.Second), it.AgentRunID)
		if err != nil || agent.Status != "COMPLETED" || len(agent.Tasks) != 3 {
			t.Errorf("item %d: agent %+v, %v", it.Index, agent, err)
		}
	}
}

// Hundreds of items don't slow the engine down much, and none is lost.
func TestForEachManyItems(t *testing.T) {
	c := newClient(t)
	name := uniqueName("many")
	applyDefinition(t, c, `
name: `+name+`
inputs: {list: {required: true}}
steps:
  - {name: work, for_each: "${{ inputs.list }}", max_parallel: 100, run: 'echo "v=$ITEM" >> "$CONDUCTOR_OUTPUT"'}
`)
	list, want := make([]int, 400), "["
	for i := range list {
		list[i] = i * 7
		want += fmt.Sprintf(`"%d",`, i*7)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	began := time.Now()
	wf, err := c.StartWorkflow(ctx, client.WorkflowRequest{Workflow: name, Input: map[string]any{"list": list}})
	if err != nil {
		t.Fatal(err)
	}
	wf = waitWorkflow(t, c, wf.ID, 2*time.Minute)
	t.Logf("400 items took %s", time.Since(began).Round(time.Millisecond))
	if got := wf.Step("work").Outputs["v"]; wf.Status != "COMPLETED" || got != want[:len(want)-1]+"]" {
		t.Fatalf("workflow %s (%s): %.200s", wf.Status, wf.ErrorMessage, got)
	}
}
