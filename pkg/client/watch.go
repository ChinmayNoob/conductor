package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// TaskOutput is what a task of a run wrote: a piece of a command's output,
// or of a language model's answer.
type TaskOutput struct {
	Step       string `json:"step"`
	Item       *int   `json:"item,omitempty"` // of a for_each step
	Undo       bool   `json:"undo,omitempty"` // the step's compensation
	TaskID     string `json:"task_id"`
	Attempt    int    `json:"attempt"`
	Turn       int    `json:"turn,omitempty"` // an agent's call: its turn,
	Role       string `json:"role,omitempty"` // llm, tool or list,
	ToolCallID string `json:"tool_call_id,omitempty"`
	Offset     int64  `json:"offset"` // where in the attempt's output the text starts
	Text       string `json:"text"`
}

// WatchOptions are what to call while a run is watched. Either may be nil.
type WatchOptions struct {
	Run    func(*Workflow)  // the run's state, at first and after each change
	Output func(TaskOutput) // new output of its tasks
}

// WatchWorkflow follows a run live until it ends, and returns it. It
// connects again when the connection breaks, e.g. because the API restarts.
func (c *Client) WatchWorkflow(ctx context.Context, id string, o WatchOptions) (*Workflow, error) {
	path := "/v1/workflows/" + url.PathEscape(id) + "/events"
	if o.Output == nil {
		path += "?output=false"
	}
	w := watcher{WatchOptions: o, printed: map[attempt]int64{}}
	failures := 0
	for {
		body, err := c.stream(ctx, path)
		if err == nil {
			had := w.last
			err = w.read(body)
			_ = body.Close()
			if w.last != nil && w.last.Done() {
				return w.last, nil
			}
			if w.last != had {
				failures = 0 // it worked for a while
			}
		}
		if ctx.Err() != nil {
			return w.last, ctx.Err()
		}
		var api *APIError
		if errors.As(err, &api) && api.StatusCode < 500 && api.StatusCode != http.StatusTooManyRequests {
			return w.last, err
		}
		if failures++; failures > 10 {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return w.last, err
		}
		select {
		case <-ctx.Done():
			return w.last, ctx.Err()
		case <-time.After(min(time.Duration(failures)*250*time.Millisecond, 2*time.Second)):
		}
	}
}

type attempt struct {
	task string
	n    int
}

type watcher struct {
	WatchOptions
	last    *Workflow
	printed map[attempt]int64 // how much of each attempt's output was passed on
}

// read handles the events of one connection.
func (w *watcher) read(r io.Reader) error {
	lines := bufio.NewReader(r)
	var event string
	var data strings.Builder
	for {
		line, err := lines.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			if err := w.handle(event, data.String()); err != nil {
				return err
			}
			event = ""
			data.Reset()
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(line[len("event:"):])
		case strings.HasPrefix(line, "data:"):
			data.WriteString(strings.TrimPrefix(line[len("data:"):], " "))
		}
	}
}

func (w *watcher) handle(event, data string) error {
	switch event {
	case "run":
		var wf Workflow
		if err := json.Unmarshal([]byte(data), &wf); err != nil {
			return err
		}
		w.last = &wf
		if w.Run != nil {
			w.Run(&wf)
		}
	case "output":
		var o TaskOutput
		if err := json.Unmarshal([]byte(data), &o); err != nil {
			return err
		}
		// A new connection sends a running task's output from its start.
		key := attempt{o.TaskID, o.Attempt}
		done, end := w.printed[key], o.Offset+int64(len(o.Text))
		if end <= done {
			return nil
		}
		if o.Offset < done {
			o.Text, o.Offset = o.Text[done-o.Offset:], done
		}
		w.printed[key] = end
		if w.Output != nil {
			w.Output(o)
		}
	}
	return nil
}
