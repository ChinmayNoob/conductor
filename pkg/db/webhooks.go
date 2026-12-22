package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Webhook starts a workflow for events another service sends.
type Webhook struct {
	ID              uuid.UUID
	Namespace, Name string
	Provider        string // github, stripe or standard
	Secret          string
	Workflow        string
	Version         int // 0 = the latest
	Input           json.RawMessage
	Events          json.RawMessage // a list of types
	Match           StringMap
	Enabled         bool
	LastRejectedAt  *time.Time
	LastRejection   string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// What became of a delivery.
const (
	DeliveryPending = "PENDING" // the leader hasn't started its run yet
	DeliveryStarted = "STARTED"
	DeliveryFailed  = "FAILED"
	DeliveryIgnored = "IGNORED" // the webhook doesn't wait for such events
)

// Delivery is an event a webhook received.
type Delivery struct {
	ID         uuid.UUID
	WebhookID  uuid.UUID
	DeliveryID string // the sender's ID
	Event      string
	Status     string
	Reason     string
	Payload    []byte // empty in lists
	WorkflowID *uuid.UUID
	ReceivedAt time.Time
}

const webhookColumns = `id, namespace, name, provider, secret, workflow, version, input, events, match, enabled,
	last_rejected_at, COALESCE(last_rejection, ''), created_at, updated_at`

func webhookFields(w *Webhook) []any {
	return []any{&w.ID, &w.Namespace, &w.Name, &w.Provider, &w.Secret, &w.Workflow, &w.Version, &w.Input, &w.Events,
		&w.Match, &w.Enabled, &w.LastRejectedAt, &w.LastRejection, &w.CreatedAt, &w.UpdatedAt}
}

const deliveryColumns = `id, webhook_id, delivery_id, event, status, COALESCE(reason, ''), workflow_id, received_at`

func deliveryFields(d *Delivery) []any {
	return []any{&d.ID, &d.WebhookID, &d.DeliveryID, &d.Event, &d.Status, &d.Reason, &d.WorkflowID, &d.ReceivedAt}
}

// oneRow runs a query for at most one row; none is nil, not an error.
func oneRow[T any](ctx context.Context, db *DB, what string, fields func(*T) []any, query string, args ...any) (*T, error) {
	v := new(T)
	err := db.q.QueryRowContext(ctx, query, args...).Scan(fields(v)...)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to %s: %w", what, err)
	}
	return v, nil
}

func allRows[T any](ctx context.Context, db *DB, what string, fields func(*T) []any, query string, args ...any) ([]*T, error) {
	rows, err := db.q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to %s: %w", what, err)
	}
	defer rows.Close()
	var out []*T
	for rows.Next() {
		v := new(T)
		if err := rows.Scan(fields(v)...); err != nil {
			return nil, fmt.Errorf("failed to %s: %w", what, err)
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// CreateWebhook stores a new webhook, or returns ErrExists.
func (db *DB) CreateWebhook(ctx context.Context, w Webhook) (*Webhook, error) {
	out, err := oneRow(ctx, db, "create webhook", webhookFields,
		`INSERT INTO webhooks (namespace, name, provider, secret, workflow, version, input, events, match, enabled)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		 RETURNING `+webhookColumns,
		w.Namespace, w.Name, w.Provider, w.Secret, w.Workflow, w.Version, []byte(w.Input), []byte(w.Events), w.Match, w.Enabled)
	if isUniqueViolation(err) {
		return nil, ErrExists
	}
	return out, err
}

// UpdateWebhook replaces a webhook's settings and keeps its deliveries. It
// returns nil if there is no such webhook.
func (db *DB) UpdateWebhook(ctx context.Context, w Webhook) (*Webhook, error) {
	return oneRow(ctx, db, "update webhook", webhookFields,
		`UPDATE webhooks SET provider = $3, secret = $4, workflow = $5, version = $6, input = $7, events = $8,
		        match = $9, enabled = $10, updated_at = NOW()
		 WHERE namespace = $1 AND name = $2
		 RETURNING `+webhookColumns,
		w.Namespace, w.Name, w.Provider, w.Secret, w.Workflow, w.Version, []byte(w.Input), []byte(w.Events), w.Match, w.Enabled)
}

// SetWebhookEnabled pauses or resumes a webhook, or returns nil if there is
// no such webhook.
func (db *DB) SetWebhookEnabled(ctx context.Context, namespace, name string, enabled bool) (*Webhook, error) {
	return oneRow(ctx, db, "update webhook", webhookFields,
		`UPDATE webhooks SET enabled = $3, updated_at = NOW() WHERE namespace = $1 AND name = $2
		 RETURNING `+webhookColumns, namespace, name, enabled)
}

// GetWebhook returns a webhook by name, or nil if it doesn't exist.
func (db *DB) GetWebhook(ctx context.Context, namespace, name string) (*Webhook, error) {
	return oneRow(ctx, db, "get webhook", webhookFields,
		`SELECT `+webhookColumns+` FROM webhooks WHERE namespace = $1 AND name = $2`, namespace, name)
}

func (db *DB) ListWebhooks(ctx context.Context, namespace string) ([]*Webhook, error) {
	return allRows(ctx, db, "list webhooks", webhookFields,
		`SELECT `+webhookColumns+` FROM webhooks WHERE namespace = $1 ORDER BY name`, namespace)
}

// DeleteWebhook deletes a webhook with its deliveries. Runs it started stay.
func (db *DB) DeleteWebhook(ctx context.Context, namespace, name string) (bool, error) {
	result, err := db.q.ExecContext(ctx, `DELETE FROM webhooks WHERE namespace = $1 AND name = $2`, namespace, name)
	if err != nil {
		return false, fmt.Errorf("failed to delete webhook: %w", err)
	}
	return rowsChanged(result)
}

// RecordRejection notes that a request failed the signature check, for the
// webhook's owner to see. Anyone can send such requests, so this writes at
// most once in ten seconds.
func (db *DB) RecordRejection(ctx context.Context, id uuid.UUID, reason string) error {
	_, err := db.q.ExecContext(ctx,
		`UPDATE webhooks SET last_rejected_at = NOW(), last_rejection = $2
		 WHERE id = $1 AND (last_rejected_at IS NULL OR last_rejected_at < NOW() - interval '10 seconds')`, id, reason)
	if err != nil {
		return fmt.Errorf("failed to record rejected webhook request: %w", err)
	}
	return nil
}

// SaveDelivery stores an event as PENDING, for the leader to start its run,
// or as IGNORED. An event that was delivered before is not stored again, and
// repeated is true, unless nothing came of it the first time: sending a
// failed or ignored event again, after fixing the cause, tries it again.
func (db *DB) SaveDelivery(ctx context.Context, d Delivery) (out *Delivery, repeated bool, err error) {
	out, err = oneRow(ctx, db, "store webhook event", deliveryFields,
		`INSERT INTO webhook_deliveries AS cur (webhook_id, delivery_id, event, status, reason, payload)
		 VALUES ($1, $2, $3, $4, NULLIF($5, ''), $6)
		 ON CONFLICT (webhook_id, delivery_id) DO UPDATE SET
		     event = EXCLUDED.event, status = EXCLUDED.status, reason = EXCLUDED.reason,
		     payload = EXCLUDED.payload, received_at = NOW()
		 WHERE cur.status IN ('FAILED', 'IGNORED')
		 RETURNING `+deliveryColumns,
		d.WebhookID, d.DeliveryID, d.Event, d.Status, d.Reason, d.Payload)
	if err != nil || out != nil {
		return out, false, err
	}
	out, err = oneRow(ctx, db, "find webhook event", deliveryFields,
		`SELECT `+deliveryColumns+` FROM webhook_deliveries WHERE webhook_id = $1 AND delivery_id = $2`, d.WebhookID, d.DeliveryID)
	if err == nil && out == nil {
		err = errors.New("failed to store webhook event: its webhook was just deleted")
	}
	return out, true, err
}

// ListDeliveries returns a webhook's latest deliveries, newest first,
// without their payloads.
func (db *DB) ListDeliveries(ctx context.Context, webhookID uuid.UUID, limit int) ([]*Delivery, error) {
	return allRows(ctx, db, "list webhook events", deliveryFields,
		`SELECT `+deliveryColumns+` FROM webhook_deliveries WHERE webhook_id = $1
		 ORDER BY received_at DESC, id LIMIT $2`, webhookID, limit)
}

// LastDeliveries returns the latest delivery of each of a namespace's
// webhooks.
func (db *DB) LastDeliveries(ctx context.Context, namespace string) (map[uuid.UUID]*Delivery, error) {
	list, err := allRows(ctx, db, "list last webhook events", deliveryFields,
		`SELECT d.id, d.webhook_id, d.delivery_id, d.event, d.status, COALESCE(d.reason, ''), d.workflow_id, d.received_at
		 FROM webhooks w CROSS JOIN LATERAL (
		     SELECT * FROM webhook_deliveries WHERE webhook_id = w.id ORDER BY received_at DESC, id LIMIT 1
		 ) d
		 WHERE w.namespace = $1`, namespace)
	if err != nil {
		return nil, err
	}
	out := make(map[uuid.UUID]*Delivery, len(list))
	for _, d := range list {
		out[d.WebhookID] = d
	}
	return out, nil
}

// GetDelivery returns a webhook's delivery with its payload, or nil.
func (db *DB) GetDelivery(ctx context.Context, webhookID, id uuid.UUID) (*Delivery, error) {
	return oneRow(ctx, db, "get webhook event", func(d *Delivery) []any { return append(deliveryFields(d), &d.Payload) },
		`SELECT `+deliveryColumns+`, payload FROM webhook_deliveries WHERE webhook_id = $1 AND id = $2`, webhookID, id)
}

// PendingDelivery is a delivery with the webhook that got it.
type PendingDelivery struct {
	Delivery
	Webhook Webhook
}

// ClaimDeliveries locks the oldest deliveries whose runs haven't started.
// Use it inside WithTx.
func (db *DB) ClaimDeliveries(ctx context.Context, limit int) ([]*PendingDelivery, error) {
	return allRows(ctx, db, "claim webhook events", func(p *PendingDelivery) []any {
		return append(append(deliveryFields(&p.Delivery), &p.Payload),
			&p.Webhook.Namespace, &p.Webhook.Name, &p.Webhook.Workflow, &p.Webhook.Version, &p.Webhook.Input)
	},
		`SELECT d.id, d.webhook_id, d.delivery_id, d.event, d.status, COALESCE(d.reason, ''), d.workflow_id, d.received_at, d.payload,
		        w.namespace, w.name, w.workflow, w.version, w.input
		 FROM webhook_deliveries d JOIN webhooks w ON w.id = d.webhook_id
		 WHERE d.status = 'PENDING'
		 ORDER BY d.received_at
		 LIMIT $1
		 FOR UPDATE OF d SKIP LOCKED`, limit)
}

// FinishDelivery records the run a delivery started, or why it couldn't.
func (db *DB) FinishDelivery(ctx context.Context, id uuid.UUID, run *uuid.UUID, reason string) error {
	status := DeliveryStarted
	if run == nil {
		status = DeliveryFailed
	}
	_, err := db.q.ExecContext(ctx,
		`UPDATE webhook_deliveries SET status = $2, workflow_id = $3, reason = NULLIF($4, '') WHERE id = $1`,
		id, status, run, reason)
	if err != nil {
		return fmt.Errorf("failed to record webhook event: %w", err)
	}
	return nil
}

// PruneDeliveries deletes all but the latest keep deliveries of each
// webhook, counting ignored ones apart so that they don't push out those
// that mattered. Pending ones stay.
func (db *DB) PruneDeliveries(ctx context.Context, keep int) (int, error) {
	result, err := db.q.ExecContext(ctx,
		`DELETE FROM webhook_deliveries WHERE id IN (
		     SELECT id FROM (
		         SELECT id, status, row_number() OVER (
		             PARTITION BY webhook_id, status = 'IGNORED' ORDER BY received_at DESC) AS n
		         FROM webhook_deliveries
		     ) ranked WHERE n > $1 AND status <> 'PENDING')`, keep)
	if err != nil {
		return 0, fmt.Errorf("failed to delete old webhook events: %w", err)
	}
	n, err := result.RowsAffected()
	return int(n), err
}
