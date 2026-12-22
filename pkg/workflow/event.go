package workflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
)

// Event is something that happened elsewhere and starts a run, such as a
// pull request. Its expressions, for the input of that run:
//
//	event            the whole payload, as JSON
//	event.<field>    a part of it: event.pull_request.title, event.commits.0.id
//	event_type       what happened, such as pull_request.opened
//	event_id         the sender's ID for this delivery
type Event struct {
	Type, ID string
	payload  any
}

// NewEvent makes an event of a JSON payload, which must be an object.
func NewEvent(typ, id string, payload []byte) (*Event, error) {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber() // keep long numbers as they are
	var v map[string]any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("the payload must be a JSON object: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("the payload must be one JSON object")
	}
	if v == nil {
		return nil, errors.New("the payload must be a JSON object")
	}
	return &Event{Type: typ, ID: id, payload: v}, nil
}

// wholeExprRe matches a string that is one expression and nothing else.
var wholeExprRe = regexp.MustCompile(`^\$\{\{\s*([^}]*?)\s*\}\}$`)

func isEventRef(ref string) bool {
	parts := strings.Split(ref, ".")
	return ref == "event_type" || ref == "event_id" || parts[0] == "event" && !slices.Contains(parts, "")
}

// value is what an expression refers to; ok is false if the payload has no
// such field.
func (e *Event) value(ref string) (v any, ok bool) {
	switch ref {
	case "event_type":
		return e.Type, true
	case "event_id":
		return e.ID, true
	}
	v, _, ok = walk(e.payload, strings.Split(ref, ".")[1:])
	return v, ok
}

// Field returns a field of the payload as text, such as "repository.name".
func (e *Event) Field(path string) (string, bool) {
	v, _, ok := walk(e.payload, strings.Split(path, "."))
	return valueText(v), ok
}

// Input makes a run's input from a mapping: input name to value, whose
// strings may contain event expressions. An input that is one expression is
// left out when the payload has no such field, so that the workflow's
// default applies, or its complaint that the input is missing.
func (e *Event) Input(mapping map[string]any) (map[string]any, error) {
	in := make(map[string]any, len(mapping))
	for name, m := range mapping {
		if s, ok := m.(string); ok {
			if ref := wholeExprRe.FindStringSubmatch(s); ref != nil {
				if v, ok := e.value(ref[1]); ok {
					in[name] = v
				}
				continue
			}
		}
		v, _, err := Context{Event: e}.resolveValue(name, m)
		if err != nil {
			return nil, err
		}
		in[name] = v
	}
	return in, nil
}

// CheckEventInput checks a mapping (see Input) against a definition: that it
// uses only event expressions, sets only declared inputs, and leaves out
// none that is required.
func (d *Definition) CheckEventInput(mapping map[string]any) error {
	var errs []error
	for name, v := range mapping {
		if d.Inputs != nil {
			if _, ok := d.Inputs[name]; !ok {
				errs = append(errs, fmt.Errorf("workflow %s has no input %q", d.Name, name))
			}
		}
		eachString(name, v, func(path, s string) {
			for _, ref := range findRefs(s) {
				if !isEventRef(ref) {
					errs = append(errs, fmt.Errorf("%s: ${{ %s }}: unknown expression (use event.FIELD, event, event_type or event_id)", path, ref))
				}
			}
		})
	}
	for name, spec := range d.Inputs {
		if _, ok := mapping[name]; !ok && spec.Required && spec.Default == nil {
			errs = append(errs, fmt.Errorf("workflow %s needs the input %q", d.Name, name))
		}
	}
	return joinErrors(errs)
}
