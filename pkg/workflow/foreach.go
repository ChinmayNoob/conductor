package workflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// A step with for_each runs once per item of a list. The list is worked out
// when the step starts and never changes after that. Each item has a status
// of its own, like a step, and is retried and undone on its own.

const (
	MaxItems           = 1000 // of one step
	DefaultMaxParallel = 20
	// maxFanOutBytes bounds what a step's items may publish together.
	maxFanOutBytes = 4 << 20
)

// Outputs every for_each step has.
const (
	outputItemCount   = "item_count"
	outputFailedItems = "failed_items" // a JSON list of indexes
)

// Item is the element of a for_each list that an expression refers to.
type Item struct {
	Index int
	Value json.RawMessage
}

// IsFanOut reports whether a step runs once per item of a list.
func (d *Definition) IsFanOut(name string) bool {
	s := d.step(name)
	return s != nil && s.ForEach != nil
}

// ParallelItems is how many items of a step may run at once.
func (d *Definition) ParallelItems(name string) int {
	if s := d.step(name); s != nil && s.MaxParallel > 0 {
		return s.MaxParallel
	}
	return DefaultMaxParallel
}

// MaxItemFailures is how many items may fail before the step does.
func (d *Definition) MaxItemFailures(name string) int {
	if s := d.step(name); s != nil {
		return s.MaxFailures
	}
	return 0
}

func (d *Definition) validateForEach(s Step, steps map[string]bool) error {
	where := fmt.Sprintf("step %q", s.Name)
	if s.ForEach == nil {
		if s.MaxParallel != 0 || s.MaxFailures != 0 {
			return fmt.Errorf("%s: max_parallel and max_failures need for_each", where)
		}
		return nil
	}
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(where+": "+format, args...)) }
	switch v := s.ForEach.(type) {
	case string:
		if len(findRefs(v)) == 0 {
			add("for_each must be a list, or an expression that gives one, like ${{ steps.find.outputs.files }}")
		}
	case []any:
		if len(v) > MaxItems {
			add("for_each has %d items; at most %d", len(v), MaxItems)
		}
	default:
		add("for_each must be a list, or an expression that gives one")
	}
	eachString("for_each", s.ForEach, func(field, str string) {
		for _, ref := range findRefs(str) {
			if err := d.checkRef(ref, scope{steps: steps}); err != nil {
				add("%s: %v", field, err)
			}
		}
	})
	if s.MaxParallel < 0 || s.MaxParallel > MaxItems {
		add("max_parallel must be between 1 and %d", MaxItems)
	}
	if s.MaxFailures < 0 {
		add("max_failures must not be negative")
	}
	if IsWait(s.Kind()) {
		add("%s steps cannot have for_each", s.Kind())
	}
	return errors.Join(errs...)
}

// Items works out the list a for_each step runs over.
func (d *Definition) Items(name string, c Context) ([]json.RawMessage, error) {
	s := d.step(name)
	if s == nil {
		return nil, fmt.Errorf("unknown step %q", name)
	}
	v, _, err := c.resolveValue("for_each", s.ForEach)
	if err != nil {
		return nil, err
	}
	var items []json.RawMessage
	if str, ok := v.(string); ok {
		if json.Unmarshal([]byte(str), &items) != nil || items == nil {
			if len(str) > 60 {
				str = strings.ToValidUTF8(str[:60], "") + "…"
			}
			return nil, fmt.Errorf(`for_each needs a JSON list, like ["a", "b"], but got %q`, str)
		}
	} else {
		list, _ := v.([]any)
		for _, e := range list {
			b, err := json.Marshal(e)
			if err != nil {
				return nil, fmt.Errorf("for_each: %w", err)
			}
			items = append(items, b)
		}
	}
	if len(items) > MaxItems {
		return nil, fmt.Errorf("for_each has %d items; at most %d", len(items), MaxItems)
	}
	return items, nil
}

// ItemTask resolves the task for one item of a step.
func (d *Definition) ItemTask(name string, c Context, item Item) (*TaskSpec, error) {
	c.Item = &item
	return d.StepTask(name, c)
}

// ItemCompensationTask resolves the task that undoes one item. In it, the
// step's own outputs are those of the item.
func (d *Definition) ItemCompensationTask(name string, c Context, item Item, outputs map[string]string) (*TaskSpec, error) {
	c.Item = &item
	c.Outputs = maps.Clone(c.Outputs)
	if c.Outputs == nil {
		c.Outputs = make(map[string]map[string]string)
	}
	c.Outputs[name] = outputs
	return d.CompensationTask(name, c)
}

// lookup returns the part of the item an expression names: the item itself
// (no path), or a field, a field of a field, or an element of a list.
func (i *Item) lookup(path []string) (string, error) {
	v, err := i.decode()
	if err != nil {
		return "", err
	}
	v, found, ok := walk(v, path)
	if !ok {
		return "", fmt.Errorf("item %d has no %q", i.Index, strings.Join(path[:found+1], "."))
	}
	return valueText(v), nil
}

// walk follows a path into a JSON value: the names of fields, and positions
// in lists. If it leads nowhere, ok is false and found is how much of the
// path existed.
func walk(v any, path []string) (_ any, found int, ok bool) {
	for n, key := range path {
		ok := false
		switch parent := v.(type) {
		case map[string]any:
			v, ok = parent[key]
		case []any:
			if at, err := strconv.Atoi(key); err == nil && at >= 0 && at < len(parent) {
				v, ok = parent[at], true
			}
		}
		if !ok {
			return nil, n, false
		}
	}
	return v, len(path), true
}

func (i *Item) decode() (v any, err error) {
	dec := json.NewDecoder(bytes.NewReader(i.Value))
	dec.UseNumber() // keep long numbers as they are
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("item %d: %w", i.Index, err)
	}
	return v, nil
}

// env is how an item reaches its command: $ITEM, $ITEM_INDEX and, for an
// object, $ITEM_<FIELD>.
func (i *Item) env() (map[string]string, error) {
	v, err := i.decode()
	if err != nil {
		return nil, err
	}
	env := map[string]string{}
	if fields, ok := v.(map[string]any); ok {
		for k, f := range fields {
			if envKeyRe.MatchString(k) {
				env["ITEM_"+strings.ToUpper(k)] = valueText(f)
			}
		}
	}
	env["ITEM"], env["ITEM_INDEX"] = valueText(v), strconv.Itoa(i.Index)
	return env, nil
}

// valueText is a JSON value as text: strings and numbers as they are,
// objects and lists as JSON.
func valueText(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	case json.Number:
		return v.String()
	case bool:
		return strconv.FormatBool(v)
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return strings.TrimSuffix(b.String(), "\n")
}

// ItemResult is how one item ended.
type ItemResult struct {
	Status  string
	Error   string
	Outputs map[string]string
}

// CollectOutputs makes a for_each step's outputs from its items': each output
// becomes a JSON list with one element per item, in order, null for an item
// without it. Outputs that are JSON objects or lists stay so inside it.
func CollectOutputs(items []ItemResult) (map[string]string, error) {
	lists := map[string][]any{}
	failed := []int{}
	size := 0
	for i, it := range items {
		if it.Status != StepCompleted {
			failed = append(failed, i)
			continue
		}
		for k, v := range it.Outputs {
			if lists[k] == nil {
				lists[k] = make([]any, len(items))
			}
			if t := strings.TrimSpace(v); (strings.HasPrefix(t, "{") || strings.HasPrefix(t, "[")) && json.Valid([]byte(t)) {
				lists[k][i] = json.RawMessage(t)
			} else {
				lists[k][i] = v
			}
			size += len(v)
		}
	}
	if size > maxFanOutBytes {
		return nil, fmt.Errorf("the items' outputs are %d MB together; at most %d MB. Store large results elsewhere and output where they are",
			size>>20, maxFanOutBytes>>20)
	}
	out := make(map[string]string, len(lists)+2)
	for k, l := range lists {
		out[k] = valueText(l)
	}
	out[outputItemCount] = strconv.Itoa(len(items))
	out[outputFailedItems] = valueText(failed)
	return out, nil
}

// FailedItems describes why a step failed because of its items.
func FailedItems(items []ItemResult) string {
	n, first := 0, ""
	for i, it := range items {
		if it.Status != StepFailed && it.Status != StepCancelled {
			continue
		}
		if n++; first == "" {
			msg := it.Error
			if msg == "" {
				msg = strings.ToLower(it.Status)
			}
			first = fmt.Sprintf("item %d: %s", i, msg)
		}
	}
	if n == 1 {
		return first
	}
	return fmt.Sprintf("%d of %d items failed; %s", n, len(items), first)
}

// ItemState is what the reconciler knows about one item: like StepState.
type ItemState struct {
	Status             string
	TaskStatus         string
	CompensationStatus string
	Cancelling         bool
}

// ItemsPlan is what should happen to a step's items next.
type ItemsPlan struct {
	Set                       map[int]string // new statuses
	Start, Compensate, Cancel []int
	// Outcome is how the items' work ended, as a task's status: the step's
	// own while it is RUNNING, its compensation's while COMPENSATING.
	Outcome string
	// Unsettled is set while a step that failed or was cancelled still has
	// items to stop or to undo, or may have: when it has only just failed.
	Unsettled bool
}

// Empty reports whether there is nothing to do to the items.
func (p *ItemsPlan) Empty() bool {
	return len(p.Set) == 0 && len(p.Start) == 0 && len(p.Compensate) == 0 && len(p.Cancel) == 0
}

// PlanItems decides what a for_each step's items do next. Like Reconcile it
// is a pure function of the state:
//   - While the step is RUNNING, items start in order, at most parallel at
//     once. The step completes when every item has ended, and fails as soon
//     as more than maxFailures have failed.
//   - Once it has FAILED or was CANCELLED, items that run are stopped, and
//     then the completed ones are undone: unlike a task, a step like this can
//     fail with part of its work done.
//   - While it is COMPENSATING, every completed item is undone.
func PlanItems(step string, items []ItemState, parallel, maxFailures int, canUndo bool) ItemsPlan {
	p := ItemsPlan{Set: make(map[int]string)}
	statuses := make([]string, len(items))
	count := make(map[string]int)
	for i, it := range items {
		st := it.Status
		switch {
		case st == StepRunning && it.TaskStatus == taskCompleted:
			st = StepCompleted
		case st == StepRunning && it.TaskStatus == taskFailed:
			st = StepFailed
		case st == StepRunning && it.TaskStatus == taskCancelled:
			st = StepCancelled
		case st == StepCompensating && it.CompensationStatus == taskCompleted:
			st = StepCompensated
		case st == StepCompensating && (it.CompensationStatus == taskFailed || it.CompensationStatus == taskCancelled):
			st = StepCompensationFailed
		}
		if st != it.Status {
			p.Set[i] = st
		}
		statuses[i] = st
		count[st]++
	}

	undo := func() {
		room := parallel - count[StepCompensating]
		// Last in, first out.
		for i, st := range slices.Backward(statuses) {
			if room <= 0 {
				break
			}
			if st == StepCompleted {
				p.Compensate = append(p.Compensate, i)
				room--
			}
		}
	}

	switch step {
	case StepRunning:
		switch {
		case count[StepFailed]+count[StepCancelled] > maxFailures:
			p.Outcome, p.Unsettled = taskFailed, true
		case count[StepPending]+count[StepRunning] == 0:
			p.Outcome = taskCompleted
		default:
			room := parallel - count[StepRunning]
			for i, st := range statuses {
				if room <= 0 {
					break
				}
				if st == StepPending {
					p.Start = append(p.Start, i)
					room--
				}
			}
		}
	case StepFailed, StepCancelled:
		for i, st := range statuses {
			switch {
			case st == StepPending:
				p.Set[i] = StepSkipped
			case st == StepRunning && !items[i].Cancelling:
				p.Cancel = append(p.Cancel, i)
			}
		}
		switch {
		case count[StepRunning] > 0:
			p.Unsettled = true // one may still complete
		case canUndo && count[StepCompleted]+count[StepCompensating] > 0:
			p.Unsettled = true
			undo()
		}
	case StepCompensating:
		switch {
		case count[StepCompleted]+count[StepCompensating] > 0:
			undo()
		case count[StepCompensationFailed] > 0:
			p.Outcome = taskFailed
		default:
			p.Outcome = taskCompleted
		}
	}
	return p
}
