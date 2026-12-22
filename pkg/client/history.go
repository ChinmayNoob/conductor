package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// History is what happened to a run, in order.
type History struct {
	// Recording is "full", or "partial" for a run that was already going when
	// Conductor began to record history, or "none" for one that had finished.
	Recording string         `json:"recording"`
	Total     int            `json:"total"` // entries in the whole history so far
	Entries   []HistoryEntry `json:"entries"`
}

// HistoryEntry is one change of a run.
type HistoryEntry struct {
	Seq       int64     `json:"seq"` // names this moment, see GetWorkflowAt
	At        time.Time `json:"at"`
	Event     string    `json:"event"` // like step.completed or task.retrying
	Text      string    `json:"text"`  // the same in words
	Status    string    `json:"status,omitempty"`
	Step      string    `json:"step,omitempty"`
	Item      *int      `json:"item,omitempty"`
	Undo      bool      `json:"undo,omitempty"` // the task compensates the step
	TaskID    string    `json:"task_id,omitempty"`
	Attempt   int       `json:"attempt,omitempty"`
	WorkerID  int64     `json:"worker_id,omitempty"`
	Error     string    `json:"error,omitempty"`
	DecidedBy string    `json:"decided_by,omitempty"`
}

// Moment is a point in a run's history.
type Moment struct {
	Seq int64     `json:"seq"`
	At  time.Time `json:"at"`
}

// StepAttempt is one attempt of a step's task.
type StepAttempt struct {
	Attempt   int        `json:"attempt"`
	Status    string     `json:"status"`
	WorkerID  int64      `json:"worker_id,omitempty"`
	Error     string     `json:"error,omitempty"`
	PickedAt  time.Time  `json:"picked_at"`
	StartedAt *time.Time `json:"started_at,omitempty"`
	EndedAt   *time.Time `json:"ended_at,omitempty"`
}

// historyPage is the most entries the API returns at once.
const historyPage = 1000

// WorkflowHistory returns the whole history of a run.
func (c *Client) WorkflowHistory(ctx context.Context, id string) (*History, error) {
	for try := 1; ; try++ {
		h, err := c.readHistory(ctx, id)
		// Changes made at the same time may be committed out of order, so one
		// can appear behind the page that should have had it. The total tells.
		if err != nil || len(h.Entries) >= h.Total || try == 3 {
			return h, err
		}
	}
}

func (c *Client) readHistory(ctx context.Context, id string) (*History, error) {
	all, after := &History{}, int64(0)
	for {
		page, err := c.WorkflowHistoryAfter(ctx, id, after, historyPage)
		if err != nil {
			return nil, err
		}
		all.Recording, all.Total = page.Recording, page.Total
		all.Entries = append(all.Entries, page.Entries...)
		if len(page.Entries) < historyPage {
			return all, nil
		}
		after = page.Entries[len(page.Entries)-1].Seq
	}
}

// WorkflowHistoryAfter returns a page of a run's history: the entries that
// follow the one with this number (0 = from the start). A limit of 0 is the
// API's default.
func (c *Client) WorkflowHistoryAfter(ctx context.Context, id string, after int64, limit int) (*History, error) {
	q := url.Values{"after": {strconv.FormatInt(after, 10)}}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var h History
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(id)+"/history?"+q.Encode(), nil, &h)
	return &h, err
}

// GetWorkflowAt returns a run as it was right after an entry of its history.
func (c *Client) GetWorkflowAt(ctx context.Context, id string, seq int64) (*Workflow, error) {
	var wf Workflow
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(id)+"/history/"+strconv.FormatInt(seq, 10), nil, &wf)
	return &wf, err
}

// ForkRequest says how a run branches off from a finished one.
type ForkRequest struct {
	// FromStep and everything after it run anew. What else had completed, and
	// was not undone, keeps its result.
	FromStep string `json:"from_step"`
	Version  int    `json:"version,omitempty"` // 0 = the original run's
	// Input has the inputs to change. The others stay as they were.
	Input          any    `json:"input,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// ForkWorkflow starts a new run from a finished one, at a step.
func (c *Client) ForkWorkflow(ctx context.Context, id string, req ForkRequest) (*Workflow, error) {
	var wf Workflow
	code, err := c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(id)+"/fork", req, &wf)
	wf.Created = code == http.StatusCreated
	return &wf, err
}

// ForkOrigin is the run that another branched off from.
type ForkOrigin struct {
	ID      string `json:"id"`
	Step    string `json:"step"`              // from which on everything ran anew
	Deleted bool   `json:"deleted,omitempty"` // the original run is gone
}

// Fork is a run that branched off.
type Fork struct {
	ID        string    `json:"id"`
	Step      string    `json:"step"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}
