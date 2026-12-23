package workflow

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// ForkSource is a finished run that another one branches off from.
type ForkSource struct {
	Definition *Definition
	Inputs     map[string]string
	Statuses   map[string]string // of its steps
}

// PlanFork decides which results a new run takes over from an old one, when
// it starts anew from a step: those of the steps it returns, in the order of
// d. Every other step runs, as in any run. d and inputs are the new run's.
//
// A step's result is taken over if
//   - the step is not from, and doesn't come after it, in either definition,
//   - its work still stands: it completed and was not undone,
//   - and that is so for everything it depends on, as its result was made
//     from theirs.
//
// Such a result has to be what the new run would have got by itself. It is
// an error if the step's definition is another one now, or if it used an
// input that has changed: then the fork must start there, or before.
func PlanFork(d *Definition, inputs map[string]string, from string, src ForkSource) ([]string, error) {
	if d.step(from) == nil {
		return nil, fmt.Errorf("the workflow has no step %q", from)
	}
	again := d.descendants(from)
	maps.Copy(again, src.Definition.descendants(from))
	again[from] = true

	kept := make(map[string]bool)
	var keep func(name string) bool
	keep = func(name string) bool {
		if yes, known := kept[name]; known {
			return yes
		}
		yes := !again[name] && src.stands(name)
		for _, dep := range d.step(name).DependsOn {
			yes = keep(dep) && yes
		}
		kept[name] = yes
		return yes
	}
	changed := changedInputs(src.Inputs, inputs)
	var out []string
	for _, s := range d.Steps {
		if !keep(s.Name) {
			continue
		}
		if s.work() != src.Definition.step(s.Name).work() {
			return nil, fmt.Errorf("step %q does something else in this version than it did in the original run: fork from it, or from a step before it", s.Name)
		}
		for _, name := range changed {
			if s.usesInput(name) {
				return nil, fmt.Errorf("step %q used the input %q, which has changed: fork from it, or from a step before it", s.Name, name)
			}
		}
		out = append(out, s.Name)
	}
	return out, nil
}

// stands reports whether what a step did is still so. When a run fails, its
// steps without a compensation end as COMPENSATED too, but nothing was done
// to them.
func (src ForkSource) stands(name string) bool {
	switch src.Statuses[name] {
	case StepCompleted:
		return true
	case StepCompensated:
		return !src.Definition.HasCompensation(name)
	}
	return false
}

// descendants returns every step that depends on name, directly or not.
func (d *Definition) descendants(name string) map[string]bool {
	out := make(map[string]bool)
	for _, s := range d.Steps {
		if d.ancestors(s.Name)[name] {
			out[s.Name] = true
		}
	}
	return out
}

// work is what a step does, without how it is scheduled, retried or undone.
func (s *Step) work() string {
	b, _ := json.Marshal(struct {
		Action  Action
		ForEach any
	}{s.Action, s.ForEach})
	return string(b)
}

// usesInput reports whether a step mentions an input: in an expression, or
// as the variable a command finds it in. A script that a command starts could
// read the variable too. That can't be seen from here.
func (s *Step) usesInput(name string) bool {
	work := s.work()
	if slices.Contains(findRefs(work), "inputs."+name) {
		return true
	}
	variable := regexp.MustCompile(`\bINPUT_` + regexp.QuoteMeta(strings.ToUpper(name)) + `\b`)
	return variable.MatchString(work)
}

// changedInputs lists the inputs that differ, in order.
func changedInputs(before, after map[string]string) []string {
	all := maps.Clone(before)
	if all == nil {
		all = make(map[string]string)
	}
	maps.Copy(all, after)
	return slices.DeleteFunc(slices.Sorted(maps.Keys(all)), func(name string) bool {
		a, hadIt := before[name]
		b, hasIt := after[name]
		return a == b && hadIt == hasIt
	})
}

// ForkInput is the input of a fork: the original run's, with some values
// replaced. Values the definition doesn't know (it may be a newer one) are
// left behind, but only the original's: a changed one must be right.
func (d *Definition) ForkInput(original map[string]string, changes json.RawMessage) (map[string]string, error) {
	merged := make(map[string]any)
	if len(changes) > 0 {
		dec := json.NewDecoder(strings.NewReader(string(changes)))
		dec.UseNumber()
		if err := dec.Decode(&merged); err != nil {
			return nil, fmt.Errorf("input must be a JSON object: %w", err)
		}
		if merged == nil { // null
			merged = make(map[string]any)
		}
	}
	for name, value := range original {
		_, known := d.Inputs[name]
		if _, replaced := merged[name]; !replaced && (known || d.Inputs == nil) {
			merged[name] = value
		}
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return nil, err
	}
	return d.PrepareInputs(raw)
}
