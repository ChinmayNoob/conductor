package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/webhook"
)

// secretEnv keeps a webhook's secret out of the shell's history.
const secretEnv = "CONDUCTOR_WEBHOOK_SECRET"

// list is a repeatable flag.
type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(s string) error { *l = append(*l, s); return nil }

func (a *cli) webhookSave(ctx context.Context, sub string, args []string) error {
	pos, rest, err := positional(args, 1, "webhook "+sub+" <name> -provider github|stripe|standard -workflow NAME")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("webhook "+sub, flag.ExitOnError)
	req := client.WebhookRequest{Name: pos[0], Match: kv{}}
	fs.StringVar(&req.Provider, "provider", "", "how the sender signs: github, stripe or standard")
	fs.StringVar(&req.Workflow, "workflow", "", "start this workflow")
	fs.IntVar(&req.Version, "version", 0, "its version (default: the latest)")
	fs.StringVar(&req.Secret, "secret", os.Getenv(secretEnv), "the secret shared with the sender (env "+secretEnv+")")
	fs.Var((*list)(&req.Events), "event", "only events of this type (repeatable)")
	fs.Var(kv(req.Match), "match", "only events with this value: payload.field=value (repeatable)")
	input := fs.String("input", "", `the run's input as JSON, e.g. '{"pr": "${{ event.number }}"}'`)
	_ = fs.Parse(rest)
	if *input != "" {
		if err := json.Unmarshal([]byte(*input), &req.Input); err != nil {
			return fmt.Errorf("-input must be a JSON object: %w", err)
		}
	}
	if sub == "update" {
		return a.printWebhook(a.c.UpdateWebhook(ctx, req))
	}
	return a.printWebhook(a.c.CreateWebhook(ctx, req))
}

func (a *cli) printWebhook(w *client.Webhook, err error) error {
	if err != nil {
		return err
	}
	if a.output == "json" {
		return printJSON(w)
	}
	events := "all"
	if len(w.Events) > 0 {
		events = strings.Join(w.Events, ", ")
	}
	for path, v := range w.Match {
		events += fmt.Sprintf(", with %s = %s", path, v)
	}
	fmt.Printf("Name:     %s\nURL:      %s\nProvider: %s\nEvents:   %s\nWorkflow: %s\nInput:    %s\nEnabled:  %v\n",
		w.Name, a.url+w.Path, w.Provider, events, w.Workflow, w.Input, w.Enabled)
	if e := w.LastEvent; e != nil {
		fmt.Printf("Last:     %s %s at %s\n", e.Event, e.Status, e.ReceivedAt.Local().Format(time.DateTime))
	}
	if w.LastRejectedAt != nil {
		fmt.Printf("Rejected: %s at %s\n", w.LastRejection, w.LastRejectedAt.Local().Format(time.DateTime))
	}
	if w.Secret != "" {
		fmt.Printf("Secret:   %s\n\nGive the URL and the secret to the sender. The secret is not shown again.\n", w.Secret)
	}
	return nil
}

func (a *cli) webhookList(ctx context.Context) error {
	list, err := a.c.ListWebhooks(ctx)
	if err != nil {
		return err
	}
	if a.output == "json" {
		return printJSON(list)
	}
	tw := table("NAME", "PROVIDER", "WORKFLOW", "ENABLED", "LAST EVENT", "STATUS", "PATH")
	for _, w := range list {
		event, status := "-", "-"
		if w.LastEvent != nil {
			event, status = w.LastEvent.Event, w.LastEvent.Status
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%v\t%s\t%s\t%s\n", w.Name, w.Provider, w.Workflow, w.Enabled, event, status, w.Path)
	}
	return tw.Flush()
}

func (a *cli) webhookEvents(ctx context.Context, args []string) error {
	pos, rest, err := positional(args, 1, "webhook events <name> [-limit N]")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("webhook events", flag.ExitOnError)
	limit := fs.Int("limit", 20, "at most this many")
	_ = fs.Parse(rest)
	list, err := a.c.ListWebhookEvents(ctx, pos[0], *limit)
	if err != nil {
		return err
	}
	if a.output == "json" {
		return printJSON(list)
	}
	tw := table("ID", "RECEIVED", "EVENT", "STATUS", "RUN", "REASON")
	for _, e := range list {
		run := e.WorkflowID
		if run == "" {
			run = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", e.ID, e.ReceivedAt.Local().Format(time.DateTime), e.Event, e.Status, run, truncate(e.Reason, 80))
	}
	return tw.Flush()
}

func (a *cli) printWebhookEvent(e *client.WebhookEvent, err error) error {
	if err != nil {
		return err
	}
	return printJSON(e)
}

// webhookSend posts a signed event the way the provider would, to try a
// webhook without the provider.
func (a *cli) webhookSend(ctx context.Context, args []string) error {
	pos, rest, err := positional(args, 1, "webhook send <name> -event TYPE [-f payload.json] [-secret S]")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("webhook send", flag.ExitOnError)
	event := fs.String("event", "", "the event's type, e.g. pull_request.opened")
	file := fs.String("f", "", "the payload, a JSON file (default {})")
	id := fs.String("id", "test-"+rand.Text(), "the delivery's ID; send one twice to see it start one run")
	secret := fs.String("secret", os.Getenv(secretEnv), "the webhook's secret (env "+secretEnv+")")
	_ = fs.Parse(rest)
	if *secret == "" {
		return errors.New("the secret is needed to sign the event: -secret or " + secretEnv)
	}
	w, err := a.c.GetWebhook(ctx, pos[0])
	if err != nil {
		return err
	}
	body := []byte("{}")
	if *file != "" {
		if body, err = os.ReadFile(*file); err != nil {
			return err
		}
	}
	// What the headers don't say is in the payload.
	fields := map[string]string{}
	switch _, action, _ := strings.Cut(*event, "."); {
	case w.Provider == webhook.GitHub && action != "":
		fields["action"] = action
	case w.Provider == webhook.Stripe:
		fields["id"], fields["type"] = *id, *event
	case w.Provider == webhook.Standard && *event != "":
		fields["type"] = *event
	}
	for k, v := range fields {
		if body, err = webhook.SetField(body, k, v); err != nil {
			return fmt.Errorf("the payload must be a JSON object: %w", err)
		}
	}
	header, err := webhook.Sign(w.Provider, *secret, *id, *event, body, time.Now())
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.url+w.Path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header = header
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	fmt.Printf("%s\n%s", resp.Status, out)
	if resp.StatusCode >= 300 {
		return errors.New("the event was not accepted")
	}
	return nil
}
