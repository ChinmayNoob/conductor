//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/webhook"
)

// Webhooks: signed events from other services start runs.

const pullRequest = `{"action":"opened","number":7,
 "pull_request":{"title":"Fix it\"; echo pwned; $(id)","base":{"ref":"main"}},"repository":{"full_name":"octo/shop"}}`

// post sends an event signed with secret and returns the answer.
func post(t *testing.T, w *client.Webhook, secret, id, event, body string) (int, client.WebhookEvent) {
	t.Helper()
	h, err := webhook.Sign(w.Provider, secret, id, event, []byte(body), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, apiURL+w.Path, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header = h
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var e client.WebhookEvent
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, e
}

// settled waits until the leader has dealt with an event.
func settled(t *testing.T, c *client.Client, name, id string) *client.WebhookEvent {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		e, err := c.GetWebhookEvent(ctxTimeout(t, 10*time.Second), name, id)
		if err != nil {
			t.Fatal(err)
		}
		if e.Status != "PENDING" {
			return e
		}
		if time.Now().After(deadline) {
			t.Fatalf("event %s is still pending", id)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestWebhookStartsARunOncePerEvent(t *testing.T) {
	c := newClient(t)
	ctx := ctxTimeout(t, 2*time.Minute)
	name := uniqueName("hook")
	applyDefinition(t, c, fmt.Sprintf(`
name: %s
inputs:
  title: {required: true}
  about: {required: true}
  size: {default: unknown}
steps:
  - {name: show, run: 'printf "%%s|%%s|%%s" "$INPUT_TITLE" "$INPUT_ABOUT" "$INPUT_SIZE"'}
`, name))
	w, err := c.CreateWebhook(ctx, client.WebhookRequest{
		Name: name, Provider: "github", Workflow: name,
		Events: []string{"pull_request.opened"}, Match: map[string]string{"pull_request.base.ref": "main"},
		Input: map[string]any{
			"title": "${{ event.pull_request.title }}", "about": "${{ event.repository.full_name }}#${{ event.number }}",
			"size": "${{ event.pull_request.size }}",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DeleteWebhook(ctxTimeout(t, 10*time.Second), name) })
	if w.Secret == "" {
		t.Fatal("no secret came back")
	}
	if again, err := c.GetWebhook(ctx, name); err != nil || again.Secret != "" {
		t.Fatalf("the secret can be read later: %+v, %v", again, err)
	}

	code, e := post(t, w, w.Secret, "d-1", "pull_request", pullRequest)
	if code != http.StatusAccepted {
		t.Fatalf("the event got %d", code)
	}
	first := settled(t, c, name, e.ID)
	if first.Status != "STARTED" {
		t.Fatalf("event: %+v", first)
	}
	run := waitWorkflow(t, c, first.WorkflowID, time.Minute)
	task := waitTask(t, c, run.Step("show").TaskID, time.Minute)
	if want := `Fix it"; echo pwned; $(id)|octo/shop#7|unknown`; run.Status != "COMPLETED" || task.Output != want {
		t.Fatalf("run %s printed %q, want %q", run.Status, task.Output, want)
	}

	// The same delivery again is the same run.
	if code, e := post(t, w, w.Secret, "d-1", "pull_request", pullRequest); code != http.StatusOK || e.WorkflowID != run.ID {
		t.Errorf("delivered again: %d %+v", code, e)
	}
	// A wrong secret is turned away, and the owner can see it.
	if code, _ := post(t, w, "another secret, long enough", "d-2", "pull_request", pullRequest); code != http.StatusUnauthorized {
		t.Errorf("a wrong secret got %d", code)
	}
	if w, err := c.GetWebhook(ctx, name); err != nil || w.LastRejectedAt == nil {
		t.Errorf("the rejection isn't recorded: %+v, %v", w, err)
	}
	// Other events are noted, not run.
	for id, body := range map[string]string{
		"d-3": strings.Replace(pullRequest, "opened", "closed", 1),
		"d-4": strings.Replace(pullRequest, `"main"`, `"dev"`, 1),
	} {
		if code, e := post(t, w, w.Secret, id, "pull_request", body); code != http.StatusOK || e.Status != "IGNORED" || e.Reason == "" {
			t.Errorf("%s: %d %+v", id, code, e)
		}
	}
	if _, err := c.WebhookAction(ctx, name, "pause"); err != nil {
		t.Fatal(err)
	}
	_, paused := post(t, w, w.Secret, "d-5", "pull_request", pullRequest)
	if paused.Status != "IGNORED" {
		t.Errorf("while paused: %+v", paused)
	}
	// A person can start its run anyway.
	replay, err := c.ReplayWebhookEvent(ctx, name, paused.ID)
	if err != nil {
		t.Fatal(err)
	}
	if e := settled(t, c, name, replay.ID); e.Status != "STARTED" || e.WorkflowID == run.ID {
		t.Errorf("replayed: %+v", e)
	}
	events, err := c.ListWebhookEvents(ctx, name, 0)
	if err != nil || len(events) != 5 {
		t.Errorf("%d events (%v), want 5", len(events), err)
	}
}

func TestWebhookSettingsAreChecked(t *testing.T) {
	c := newClient(t)
	ctx := ctxTimeout(t, time.Minute)
	name := uniqueName("hook")
	applyDefinition(t, c, fmt.Sprintf("name: %s\ninputs:\n  a: {required: true}\nsteps:\n  - {name: s, run: \"true\"}\n", name))
	good := client.WebhookRequest{Name: name, Provider: "stripe", Secret: "whsec_0123456789abcdef", Workflow: name, Input: map[string]any{"a": "${{ event.id }}"}}
	for want, change := range map[string]func(*client.WebhookRequest){
		"provider must be":       func(r *client.WebhookRequest) { r.Provider = "gitlab" },
		"secret is required":     func(r *client.WebhookRequest) { r.Secret = "" },
		"too short":              func(r *client.WebhookRequest) { r.Secret = "short" },
		"no workflow definition": func(r *client.WebhookRequest) { r.Workflow = "nope" },
		`needs the input "a"`:    func(r *client.WebhookRequest) { r.Input = map[string]any{} },
		"unknown expression":     func(r *client.WebhookRequest) { r.Input = map[string]any{"a": "${{ inputs.b }}"} },
		"name must be lowercase": func(r *client.WebhookRequest) { r.Name = "A b" },
		`has no input "event"`:   func(r *client.WebhookRequest) { r.Input = nil },
		"has no version 99":      func(r *client.WebhookRequest) { r.Version = 99 },
	} {
		req := good
		change(&req)
		if _, err := c.CreateWebhook(ctx, req); client.StatusCode(err) != http.StatusBadRequest || !strings.Contains(err.Error(), want) {
			t.Errorf("want a 400 saying %q, got %v", want, err)
		}
	}
	w, err := c.CreateWebhook(ctx, good)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DeleteWebhook(ctxTimeout(t, 10*time.Second), name) })
	if _, err := c.CreateWebhook(ctx, good); client.StatusCode(err) != http.StatusConflict {
		t.Errorf("the same name again: %v", err)
	}
	// Changing the settings without naming the secret keeps it.
	req := good
	req.Secret, req.Events = "", []string{"invoice.paid"}
	if _, err := c.UpdateWebhook(ctx, req); err != nil {
		t.Fatal(err)
	}
	if code, e := post(t, w, good.Secret, "", "", `{"id":"evt_9","type":"invoice.paid"}`); code != http.StatusAccepted || e.DeliveryID != "evt_9" {
		t.Errorf("after the update: %d %+v", code, e)
	}
	if code, _ := post(t, &client.Webhook{Provider: "github", Path: w.Path + "-none"}, "x", "1", "push", "{}"); code != http.StatusNotFound {
		t.Errorf("a webhook that doesn't exist: %d", code)
	}
}
