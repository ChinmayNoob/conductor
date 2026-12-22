package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
)

func newWebhook(t *testing.T, db *DB, name string) *Webhook {
	t.Helper()
	w, err := db.CreateWebhook(context.Background(), Webhook{Namespace: "default", Name: name, Provider: "github", Secret: "s",
		Workflow: "w", Input: json.RawMessage(`{}`), Events: json.RawMessage(`["push"]`), Match: StringMap{"ref": "main"}, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestWebhookSettings(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	w := newWebhook(t, db, "a")
	if w.Match["ref"] != "main" || string(w.Events) != `["push"]` {
		t.Fatalf("stored %+v", w)
	}
	if _, err := db.CreateWebhook(ctx, *w); !errors.Is(err, ErrExists) {
		t.Errorf("the same name again: %v", err)
	}
	w.Workflow, w.Enabled = "other", false
	if got, err := db.UpdateWebhook(ctx, *w); err != nil || got.Workflow != "other" || got.Enabled || got.ID != w.ID {
		t.Errorf("update: %+v, %v", got, err)
	}
	if got, err := db.UpdateWebhook(ctx, Webhook{Namespace: "default", Name: "none", Input: w.Input, Events: w.Events}); got != nil || err != nil {
		t.Errorf("update of none: %+v, %v", got, err)
	}
	for _, reason := range []string{"first", "second"} { // the second within ten seconds
		if err := db.RecordRejection(ctx, w.ID, reason); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := db.GetWebhook(ctx, "default", "a"); err != nil || got.LastRejection != "first" || got.LastRejectedAt == nil {
		t.Errorf("rejection: %+v, %v", got, err)
	}
	if got, err := db.GetWebhook(ctx, "other", "a"); got != nil || err != nil {
		t.Errorf("another namespace's webhook: %+v, %v", got, err)
	}
}

func TestDeliveryIsStoredOnce(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	w := newWebhook(t, db, "a")
	save := func(status string) (*Delivery, bool) {
		t.Helper()
		d, repeated, err := db.SaveDelivery(ctx, Delivery{WebhookID: w.ID, DeliveryID: "d1", Event: "push", Status: status, Payload: []byte("{}")})
		if err != nil {
			t.Fatal(err)
		}
		return d, repeated
	}
	first, repeated := save(DeliveryIgnored)
	if repeated {
		t.Fatal("the first delivery counts as repeated")
	}
	// Nothing came of it: the next try counts, also after it failed.
	if d, repeated := save(DeliveryPending); repeated || d.Status != DeliveryPending || d.ID != first.ID {
		t.Fatalf("after ignored: %+v, %v", d, repeated)
	}
	if err := db.FinishDelivery(ctx, first.ID, nil, "no such workflow"); err != nil {
		t.Fatal(err)
	}
	if d, repeated := save(DeliveryPending); repeated || d.Status != DeliveryPending || d.Reason != "" {
		t.Fatalf("after failed: %+v, %v", d, repeated)
	}
	if _, repeated := save(DeliveryPending); !repeated {
		t.Fatal("stored again while it waits")
	}
	run := uuid.New()
	if err := db.FinishDelivery(ctx, first.ID, &run, ""); err != nil {
		t.Fatal(err)
	}
	if d, repeated := save(DeliveryPending); !repeated || d.Status != DeliveryStarted || d.WorkflowID == nil || *d.WorkflowID != run {
		t.Fatalf("after started: %+v, %v", d, repeated)
	}
}

func TestClaimAndPruneDeliveries(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	a, b := newWebhook(t, db, "a"), newWebhook(t, db, "b")
	for i, status := range []string{DeliveryPending, DeliveryStarted, DeliveryFailed, DeliveryStarted, DeliveryIgnored, DeliveryIgnored, DeliveryIgnored} {
		for _, w := range []*Webhook{a, b} {
			if _, _, err := db.SaveDelivery(ctx, Delivery{WebhookID: w.ID, DeliveryID: fmt.Sprint(i), Status: status, Payload: []byte("{}")}); err != nil {
				t.Fatal(err)
			}
		}
	}
	err := db.WithTx(ctx, func(tx *DB) error {
		got, err := tx.ClaimDeliveries(ctx, 10)
		if err != nil || len(got) != 2 || got[0].Webhook.Name != "a" || got[0].DeliveryID != "0" || string(got[0].Payload) != "{}" {
			t.Errorf("claimed %+v, %v", got, err)
		}
		others, err := db.ClaimDeliveries(ctx, 10) // outside the transaction
		if err != nil || len(others) != 0 {
			t.Errorf("claimed twice: %+v, %v", others, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Two of the three finished, two of the three ignored, and the pending
	// one though it is the oldest.
	n, err := db.PruneDeliveries(ctx, 2)
	if err != nil || n != 4 {
		t.Errorf("pruned %d, %v; want 4", n, err)
	}
	left, err := db.ListDeliveries(ctx, a.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	var ids string
	for _, d := range left {
		ids += d.DeliveryID
	}
	if ids != "65320" {
		t.Errorf("left %s, want 65320", ids)
	}
	last, err := db.LastDeliveries(ctx, "default")
	if err != nil || len(last) != 2 || last[b.ID].DeliveryID != "6" {
		t.Errorf("last: %+v, %v", last, err)
	}
	if ok, err := db.DeleteWebhook(ctx, "default", "a"); !ok || err != nil {
		t.Errorf("delete: %v, %v", ok, err)
	}
	if left, err := db.ListDeliveries(ctx, a.ID, 10); err != nil || len(left) != 0 {
		t.Errorf("deliveries left after deleting the webhook: %+v, %v", left, err)
	}
}
