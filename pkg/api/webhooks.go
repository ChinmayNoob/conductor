package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/ChinmayNoob/conductor/pkg/webhook"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

type webhookJSON struct {
	ID             uuid.UUID         `json:"id"`
	Name           string            `json:"name"`
	Provider       string            `json:"provider"`
	Path           string            `json:"path" doc:"Where the sender posts its events: this path on the API's address."`
	Workflow       string            `json:"workflow"`
	Version        int               `json:"version,omitempty"`
	Input          json.RawMessage   `json:"input"`
	Events         []string          `json:"events"`
	Match          map[string]string `json:"match,omitempty"`
	Enabled        bool              `json:"enabled"`
	Secret         string            `json:"secret,omitempty" doc:"Only returned once, when the server made it."`
	LastEvent      *webhookEventJSON `json:"last_event,omitempty"`
	LastRejectedAt *time.Time        `json:"last_rejected_at,omitempty" doc:"When a request last failed the signature check."`
	LastRejection  string            `json:"last_rejection,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

type webhookEventJSON struct {
	ID         uuid.UUID       `json:"id"`
	DeliveryID string          `json:"delivery_id" doc:"The sender's ID for it."`
	Event      string          `json:"event"`
	Status     string          `json:"status" doc:"PENDING, STARTED, FAILED or IGNORED."`
	Reason     string          `json:"reason,omitempty" doc:"Why it failed or was ignored."`
	WorkflowID *uuid.UUID      `json:"workflow_id,omitempty"`
	ReceivedAt time.Time       `json:"received_at"`
	Payload    json.RawMessage `json:"payload,omitempty" doc:"Left out of lists."`
}

type webhookRequest struct {
	Name     string            `json:"name,omitempty" doc:"Required for POST; for PUT it is in the URL."`
	Provider string            `json:"provider" doc:"How the sender signs: github, stripe or standard (standardwebhooks.com)."`
	Secret   string            `json:"secret,omitempty" doc:"Shared with the sender. If omitted, POST makes one and returns it (not for stripe), and PUT keeps the one there is."`
	Workflow string            `json:"workflow" doc:"The definition's name."`
	Version  int               `json:"version,omitempty" doc:"The latest if omitted."`
	Input    map[string]any    `json:"input,omitempty" doc:"The run's input, with expressions such as ${{ event.pull_request.title }}. If omitted, the input event gets the whole payload."`
	Events   []string          `json:"events,omitempty" doc:"Types that start a run, such as pull_request.opened or invoice; all if omitted."`
	Match    map[string]string `json:"match,omitempty" doc:"Fields of the payload and the values they must have, such as pull_request.base.ref: main."`
	Enabled  *bool             `json:"enabled,omitempty" doc:"True if omitted. Events for a paused webhook are ignored."`
}

func toWebhookJSON(h *db.Webhook) webhookJSON {
	out := webhookJSON{
		ID: h.ID, Name: h.Name, Provider: h.Provider, Workflow: h.Workflow, Version: h.Version, Input: h.Input,
		Path:   "/hooks/" + url.PathEscape(h.Namespace) + "/" + url.PathEscape(h.Name),
		Events: []string{}, Match: h.Match, Enabled: h.Enabled,
		LastRejectedAt: h.LastRejectedAt, LastRejection: h.LastRejection, CreatedAt: h.CreatedAt, UpdatedAt: h.UpdatedAt,
	}
	_ = json.Unmarshal(h.Events, &out.Events)
	return out
}

func toWebhookEventJSON(d *db.Delivery) *webhookEventJSON {
	return &webhookEventJSON{ID: d.ID, DeliveryID: d.DeliveryID, Event: d.Event, Status: d.Status, Reason: d.Reason,
		WorkflowID: d.WorkflowID, ReceivedAt: d.ReceivedAt, Payload: d.Payload}
}

// --- receiving events ---

// handleHook takes an event from another service. There is no API key: the
// signature says who sent it. The event is stored before it is answered, and
// the leader starts its run, so it isn't lost if that takes a while.
func (s *Server) handleHook(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	hook, err := s.db.GetWebhook(ctx, r.PathValue("namespace"), r.PathValue("name"))
	if err != nil {
		s.internalError(w, "Failed to get webhook", err)
		return
	}
	if hook == nil {
		writeError(w, http.StatusNotFound, "webhook not found")
		return
	}
	body, ok := s.readBody(w, r)
	if !ok {
		return
	}
	if err := webhook.Verify(hook.Provider, hook.Secret, r.Header, body, time.Now()); err != nil {
		metrics.WebhookEvents.WithLabelValues("rejected").Inc()
		if dbErr := s.db.RecordRejection(ctx, hook.ID, err.Error()); dbErr != nil {
			s.log.Warn("Failed to record rejected webhook request", "error", dbErr)
		}
		writeError(w, http.StatusUnauthorized, err.Error())
		return
	}
	event, err := webhook.Read(hook.Provider, r.Header, body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	d := db.Delivery{WebhookID: hook.ID, DeliveryID: event.ID, Event: event.Type, Status: db.DeliveryPending, Payload: body}
	filter := webhook.Filter{Match: hook.Match}
	if err := json.Unmarshal(hook.Events, &filter.Events); err != nil {
		s.internalError(w, "Failed to read webhook", err)
		return
	}
	if d.Reason = filter.Ignore(hook.Provider, event); d.Reason == "" && !hook.Enabled {
		d.Reason = "the webhook was paused"
	}
	if d.Reason != "" {
		d.Status = db.DeliveryIgnored
	}
	saved, repeated, err := s.db.SaveDelivery(ctx, d)
	if err != nil {
		s.internalError(w, "Failed to store webhook event", err)
		return
	}
	result, code := "accepted", http.StatusAccepted
	switch {
	case repeated:
		result, code = "repeated", http.StatusOK
	case saved.Status == db.DeliveryIgnored:
		result, code = "ignored", http.StatusOK
	}
	metrics.WebhookEvents.WithLabelValues(result).Inc()
	writeJSON(w, code, toWebhookEventJSON(saved))
}

// --- managing webhooks ---

func (s *Server) handleCreateWebhook(w http.ResponseWriter, r *http.Request) {
	hook, ok := s.decodeWebhook(w, r, "", nil)
	if !ok {
		return
	}
	made := ""
	if hook.Secret == "" {
		var err error
		if made, err = webhook.GenerateSecret(hook.Provider); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		hook.Secret = made
	}
	created, err := s.db.CreateWebhook(r.Context(), hook)
	if errors.Is(err, db.ErrExists) {
		writeError(w, http.StatusConflict, "a webhook named "+hook.Name+" already exists")
		return
	}
	if err != nil {
		s.internalError(w, "Failed to create webhook", err)
		return
	}
	out := toWebhookJSON(created)
	out.Secret = made
	writeJSON(w, http.StatusCreated, out)
}

func (s *Server) handleUpdateWebhook(w http.ResponseWriter, r *http.Request) {
	current := s.loadWebhook(w, r)
	if current == nil {
		return
	}
	hook, ok := s.decodeWebhook(w, r, current.Name, current)
	if !ok {
		return
	}
	saved, err := s.db.UpdateWebhook(r.Context(), hook)
	s.respondWithWebhook(w, saved, err)
}

// decodeWebhook reads and validates a webhook from the request body. current
// is the one it replaces, if any.
func (s *Server) decodeWebhook(w http.ResponseWriter, r *http.Request, pathName string, current *db.Webhook) (hook db.Webhook, ok bool) {
	var req webhookRequest
	if !s.decode(w, r, &req) {
		return hook, false
	}
	bad := func(msg string) (db.Webhook, bool) {
		writeError(w, http.StatusBadRequest, msg)
		return db.Webhook{}, false
	}
	if pathName != "" {
		if req.Name != "" && req.Name != pathName {
			return bad("the name in the body must match the URL")
		}
		req.Name = pathName
	}
	if !nameRe.MatchString(req.Name) {
		return bad("name must be lowercase letters, digits, '-' or '_'")
	}
	if !webhook.ValidProvider(req.Provider) {
		return bad("provider must be github, stripe or standard")
	}
	if req.Secret == "" && current != nil {
		if req.Provider != current.Provider {
			return bad("another provider needs its own secret")
		}
		req.Secret = current.Secret
	}
	if req.Secret != "" {
		if err := webhook.CheckSecret(req.Provider, req.Secret); err != nil {
			return bad(err.Error())
		}
	}
	if req.Input == nil {
		req.Input = map[string]any{"event": "${{ event }}"}
	}

	stored, err := s.db.GetDefinition(r.Context(), namespace(r), req.Workflow, req.Version)
	if err != nil {
		s.internalError(w, "Failed to look up workflow definition", err)
		return hook, false
	}
	if stored == nil {
		if req.Version > 0 {
			return bad(fmt.Sprintf("workflow %q has no version %d", req.Workflow, req.Version))
		}
		return bad(fmt.Sprintf("no workflow definition named %q", req.Workflow))
	}
	def, err := workflow.FromJSON(stored.Spec)
	if err != nil {
		s.internalError(w, "Stored workflow definition is invalid", err)
		return hook, false
	}
	if err := def.CheckEventInput(req.Input); err != nil {
		return bad(err.Error())
	}

	input, err := json.Marshal(req.Input)
	if err != nil {
		return bad(err.Error())
	}
	if req.Events == nil {
		req.Events = []string{}
	}
	events, err := json.Marshal(req.Events)
	if err != nil {
		return bad(err.Error())
	}
	return db.Webhook{
		Namespace: namespace(r), Name: req.Name, Provider: req.Provider, Secret: req.Secret,
		Workflow: req.Workflow, Version: req.Version, Input: input, Events: events, Match: req.Match,
		Enabled: req.Enabled == nil || *req.Enabled,
	}, true
}

// loadWebhook gets the webhook named in the URL. It writes the error
// response itself and returns nil on failure.
func (s *Server) loadWebhook(w http.ResponseWriter, r *http.Request) *db.Webhook {
	hook, err := s.db.GetWebhook(r.Context(), namespace(r), r.PathValue("name"))
	if err != nil {
		s.internalError(w, "Failed to get webhook", err)
		return nil
	}
	if hook == nil {
		writeError(w, http.StatusNotFound, "webhook not found")
	}
	return hook
}

func (s *Server) respondWithWebhook(w http.ResponseWriter, hook *db.Webhook, err error) {
	switch {
	case err != nil:
		s.internalError(w, "Failed to save webhook", err)
	case hook == nil:
		writeError(w, http.StatusNotFound, "webhook not found")
	default:
		writeJSON(w, http.StatusOK, toWebhookJSON(hook))
	}
}

func (s *Server) handleListWebhooks(w http.ResponseWriter, r *http.Request) {
	list, err := s.db.ListWebhooks(r.Context(), namespace(r))
	if err != nil {
		s.internalError(w, "Failed to list webhooks", err)
		return
	}
	last, err := s.db.LastDeliveries(r.Context(), namespace(r))
	if err != nil {
		s.internalError(w, "Failed to list webhook events", err)
		return
	}
	out := make([]webhookJSON, 0, len(list))
	for _, hook := range list {
		j := toWebhookJSON(hook)
		if d := last[hook.ID]; d != nil {
			j.LastEvent = toWebhookEventJSON(d)
		}
		out = append(out, j)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleGetWebhook(w http.ResponseWriter, r *http.Request) {
	hook := s.loadWebhook(w, r)
	if hook == nil {
		return
	}
	last, err := s.db.ListDeliveries(r.Context(), hook.ID, 1)
	if err != nil {
		s.internalError(w, "Failed to list webhook events", err)
		return
	}
	out := toWebhookJSON(hook)
	if len(last) > 0 {
		out.LastEvent = toWebhookEventJSON(last[0])
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleDeleteWebhook(w http.ResponseWriter, r *http.Request) {
	ok, err := s.db.DeleteWebhook(r.Context(), namespace(r), r.PathValue("name"))
	if err != nil {
		s.internalError(w, "Failed to delete webhook", err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "webhook not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePauseWebhook(w http.ResponseWriter, r *http.Request) {
	hook, err := s.db.SetWebhookEnabled(r.Context(), namespace(r), r.PathValue("name"), false)
	s.respondWithWebhook(w, hook, err)
}

func (s *Server) handleResumeWebhook(w http.ResponseWriter, r *http.Request) {
	hook, err := s.db.SetWebhookEnabled(r.Context(), namespace(r), r.PathValue("name"), true)
	s.respondWithWebhook(w, hook, err)
}

func (s *Server) handleListWebhookEvents(w http.ResponseWriter, r *http.Request) {
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	hook := s.loadWebhook(w, r)
	if hook == nil {
		return
	}
	list, err := s.db.ListDeliveries(r.Context(), hook.ID, limit)
	if err != nil {
		s.internalError(w, "Failed to list webhook events", err)
		return
	}
	out := make([]*webhookEventJSON, 0, len(list))
	for _, d := range list {
		out = append(out, toWebhookEventJSON(d))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) loadWebhookEvent(w http.ResponseWriter, r *http.Request) *db.Delivery {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid event ID")
		return nil
	}
	hook := s.loadWebhook(w, r)
	if hook == nil {
		return nil
	}
	d, err := s.db.GetDelivery(r.Context(), hook.ID, id)
	if err != nil {
		s.internalError(w, "Failed to get webhook event", err)
		return nil
	}
	if d == nil {
		writeError(w, http.StatusNotFound, "event not found")
	}
	return d
}

func (s *Server) handleGetWebhookEvent(w http.ResponseWriter, r *http.Request) {
	if d := s.loadWebhookEvent(w, r); d != nil {
		writeJSON(w, http.StatusOK, toWebhookEventJSON(d))
	}
}

// handleReplayWebhookEvent starts a run for a stored event whatever became
// of it before, and whatever the webhook waits for: a person asked for it.
// It is a new event with the old one's content, so the history stays.
func (s *Server) handleReplayWebhookEvent(w http.ResponseWriter, r *http.Request) {
	d := s.loadWebhookEvent(w, r)
	if d == nil {
		return
	}
	saved, _, err := s.db.SaveDelivery(r.Context(), db.Delivery{
		WebhookID: d.WebhookID, DeliveryID: "replay:" + uuid.NewString(), Event: d.Event, Status: db.DeliveryPending, Payload: d.Payload,
	})
	if err != nil {
		s.internalError(w, "Failed to store webhook event", err)
		return
	}
	writeJSON(w, http.StatusAccepted, toWebhookEventJSON(saved))
}
