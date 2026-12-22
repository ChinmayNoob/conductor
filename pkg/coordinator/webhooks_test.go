package coordinator

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

const greetFlow = `
name: greet
inputs:
  who: {required: true}
  tone: {default: friendly}
steps:
  - {name: hello, run: 'echo "$INPUT_WHO"'}
`

func hook(t *testing.T, s *Server, name, target, input string) *db.Webhook {
	t.Helper()
	w, err := s.db.CreateWebhook(context.Background(), db.Webhook{Namespace: "default", Name: name, Provider: "github", Secret: "s",
		Workflow: target, Input: json.RawMessage(input), Events: json.RawMessage(`[]`), Enabled: true})
	check(t, err)
	return w
}

func deliver(t *testing.T, s *Server, w *db.Webhook, id, payload string) {
	t.Helper()
	_, _, err := s.db.SaveDelivery(context.Background(), db.Delivery{WebhookID: w.ID, DeliveryID: id, Event: "push",
		Status: db.DeliveryPending, Payload: []byte(payload)})
	check(t, err)
}

func saveFlow(t *testing.T, s *Server, yaml string) {
	t.Helper()
	def, err := workflow.Parse([]byte(yaml))
	check(t, err)
	spec, err := json.Marshal(def)
	check(t, err)
	_, _, err = s.db.SaveDefinition(context.Background(), "default", def.Name, spec)
	check(t, err)
}

func deliveriesOf(t *testing.T, s *Server, w *db.Webhook) map[string]*db.Delivery {
	t.Helper()
	list, err := s.db.ListDeliveries(context.Background(), w.ID, 100)
	check(t, err)
	out := make(map[string]*db.Delivery)
	for _, d := range list {
		out[d.DeliveryID] = d
	}
	return out
}

func TestWebhookEventsStartRuns(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	saveFlow(t, s, greetFlow)
	// A run whose input Postgres refuses, whatever the reason.
	execSQL(t, s, `ALTER TABLE workflows ADD CHECK (context::text NOT LIKE '%refused%')`)

	good := hook(t, s, "good", "greet", `{"who": "${{ event.user.name }}", "tone": "${{ event.tone }}"}`)
	gone := hook(t, s, "gone", "deleted_flow", `{}`)
	deliver(t, s, good, "ok", `{"user":{"name":"Ada; echo $(id)"}}`)
	deliver(t, s, good, "refused", `{"user":{"name":"refused"}}`)
	deliver(t, s, good, "no-name", `{"user":{}}`)
	deliver(t, s, gone, "x", `{}`)
	deliver(t, s, good, "ok-2", `{"user":{"name":"Grace"},"tone":"formal"}`)
	if n := s.startDeliveries(ctx); n != 5 {
		t.Fatalf("dealt with %d events, want 5", n)
	}

	got := deliveriesOf(t, s, good)
	for id, want := range map[string]map[string]string{
		"ok":   {"who": "Ada; echo $(id)", "tone": "friendly"}, // tone isn't in the event: the default
		"ok-2": {"who": "Grace", "tone": "formal"},
	} {
		d := got[id]
		if d.Status != db.DeliveryStarted || d.WorkflowID == nil {
			t.Fatalf("%s: %+v", id, d)
		}
		run, err := s.db.GetWorkflow(ctx, *d.WorkflowID)
		check(t, err)
		var in map[string]string
		check(t, json.Unmarshal(run.Input, &in))
		if in["who"] != want["who"] || in["tone"] != want["tone"] {
			t.Errorf("%s: input %v, want %v", id, in, want)
		}
		if st := stepsOf(t, s, *d.WorkflowID)["hello"]; st.TaskID == nil {
			t.Errorf("%s: the run's first step didn't start", id)
		}
	}
	if d := got["refused"]; d.Status != db.DeliveryFailed || d.Reason == "" {
		t.Errorf("refused: %+v", d)
	}
	if d := got["no-name"]; d.Status != db.DeliveryFailed || d.Reason != `invalid workflow input: missing required input "who"` {
		t.Errorf("no-name: %+v", d)
	}
	if d := deliveriesOf(t, s, gone)["x"]; d.Status != db.DeliveryFailed || !strings.Contains(d.Reason, "deleted_flow") {
		t.Errorf("gone: %+v", d)
	}
	if n := s.startDeliveries(ctx); n != 0 {
		t.Errorf("dealt with %d events again", n)
	}
}

// An event delivered again after its record was pruned finds its run by the
// idempotency key.
func TestWebhookEventStartsOneRun(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	saveFlow(t, s, greetFlow)
	w := hook(t, s, "h", "greet", `{"who": "x"}`)
	deliver(t, s, w, "d1", `{}`)
	s.startDeliveries(ctx)
	first := deliveriesOf(t, s, w)["d1"].WorkflowID
	execSQL(t, s, `DELETE FROM webhook_deliveries`)
	deliver(t, s, w, "d1", `{}`)
	s.startDeliveries(ctx)
	if again := deliveriesOf(t, s, w)["d1"].WorkflowID; first == nil || again == nil || *again != *first {
		t.Errorf("runs %v and %v, want one", first, again)
	}
}

// A coordinator that has lost its leadership starts nothing; the next one does.
func TestDeposedLeaderStartsNoWebhookRuns(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	saveFlow(t, s, greetFlow)
	w := hook(t, s, "h", "greet", `{"who": "x"}`)
	deliver(t, s, w, "d1", `{}`)
	epoch, err := s.db.BumpEpoch(ctx, "other", "other:1")
	check(t, err)
	if n := s.startDeliveries(ctx); n != 0 {
		t.Fatalf("a deposed leader dealt with %d events", n)
	}
	if d := deliveriesOf(t, s, w)["d1"]; d.Status != db.DeliveryPending {
		t.Fatalf("%+v", d)
	}
	s.epoch, s.fencedOut = epoch, make(chan struct{})
	if n := s.startDeliveries(ctx); n != 1 {
		t.Fatalf("the new leader dealt with %d events", n)
	}
}
