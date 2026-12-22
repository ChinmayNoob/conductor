package workflow

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
)

const release = `
name: release
inputs: {region: {default: eu}, tag: {default: v1}, note: {default: ""}}
steps:
  - {name: build, run: 'make "$INPUT_TAG"'}
  - {name: test, run: make test, depends_on: [build]}
  - {name: reserve, run: reserve, compensate: release, env: {WHERE: "${{ inputs.region }}"}}
  - {name: deploy, run: deploy, depends_on: [test, reserve]}
  - {name: docs, run: docs, depends_on: [build]}
  - {name: announce, run: announce, depends_on: [deploy, docs]}
`

func parse(t *testing.T, yaml string) *Definition {
	t.Helper()
	d, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// ran is a run in which every step completed, but for some.
func ran(t *testing.T, yaml string, but map[string]string) ForkSource {
	t.Helper()
	src := ForkSource{Definition: parse(t, yaml), Statuses: map[string]string{}}
	src.Inputs, _ = src.Definition.PrepareInputs(nil)
	for _, s := range src.Definition.Steps {
		src.Statuses[s.Name] = StepCompleted
	}
	maps.Copy(src.Statuses, but)
	return src
}

func TestPlanFork(t *testing.T) {
	edit := func(old, new string) string {
		if !strings.Contains(release, old) {
			t.Fatalf("no %q to replace", old)
		}
		return strings.Replace(release, old, new, 1)
	}
	for name, tc := range map[string]struct {
		from    string
		but     map[string]string // statuses in the original
		version string            // the fork's definition, if another
		inputs  string            // changed
		want    string            // steps, or an error
	}{
		"from the middle":                 {from: "deploy", want: "build test reserve docs"},
		"what is beside it keeps too":     {from: "test", want: "build reserve docs"},
		"from the first":                  {from: "build", want: "reserve"},
		"what hadn't completed runs":      {from: "deploy", but: map[string]string{"docs": StepSkipped, "test": StepCancelled}, want: "build reserve"},
		"after a failure":                 {from: "deploy", but: map[string]string{"build": StepCompensated, "test": StepCompensated, "deploy": StepFailed}, want: "build test reserve docs"},
		"undone work runs again":          {from: "deploy", but: map[string]string{"reserve": StepCompensated}, want: "build test docs"},
		"and work that is half undone":    {from: "deploy", but: map[string]string{"reserve": StepCompensationFailed}, want: "build test docs"},
		"a result goes with what it used": {from: "announce", but: map[string]string{"build": StepFailed}, want: "reserve"},
		"unknown step":                    {from: "nope", want: `error: the workflow has no step "nope"`},

		"a fixed step":               {from: "deploy", version: edit("run: deploy", "run: deploy --right"), want: "build test reserve docs"},
		"a step before it differs":   {from: "deploy", version: edit("make test", "make check"), want: `error: step "test" does something else`},
		"or how it is retried":       {from: "deploy", version: edit("run: make test", "run: make test, retries: 7"), want: "build test reserve docs"},
		"or how it is undone":        {from: "deploy", version: edit("compensate: release", "compensate: free"), want: "build test reserve docs"},
		"a new step":                 {from: "scan", version: release + "  - {name: scan, run: scan, depends_on: [test]}\n", want: "build test reserve deploy docs announce"},
		"a new step before old ones": {from: "announce", version: edit("depends_on: [build]}\n  - {name: res", "depends_on: [build, lint]}\n  - {name: lint, run: lint}\n  - {name: res"), want: "build reserve docs"},
		"it came after it once":      {from: "test", version: edit("depends_on: [test, reserve]", "depends_on: [reserve]"), want: "build reserve docs"},

		"an input nothing kept used":  {from: "deploy", inputs: `{"note": "hi"}`, want: "build test reserve docs"},
		"one used in an expression":   {from: "deploy", inputs: `{"region": "us"}`, want: `error: step "reserve" used the input "region"`},
		"one used as a variable":      {from: "deploy", inputs: `{"tag": "v2"}`, want: `error: step "build" used the input "tag"`},
		"used by what runs again":     {from: "build", inputs: `{"tag": "v2"}`, want: "reserve"},
		"the same value is no change": {from: "deploy", inputs: `{"tag": "v1"}`, want: "build test reserve docs"},
		"used by what was undone":     {from: "deploy", but: map[string]string{"reserve": StepCompensated}, inputs: `{"region": "us"}`, want: "build test docs"},
	} {
		t.Run(name, func(t *testing.T) {
			src, d := ran(t, release, tc.but), parse(t, release)
			if tc.version != "" {
				d = parse(t, tc.version)
			}
			inputs, err := d.ForkInput(src.Inputs, json.RawMessage(tc.inputs))
			if err != nil {
				t.Fatal(err)
			}
			kept, err := PlanFork(d, inputs, tc.from, src)
			got := strings.Join(kept, " ")
			if err != nil {
				got = "error: " + err.Error()
			}
			if got != tc.want && !(err != nil && strings.HasPrefix(got, tc.want)) {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

func TestForkInput(t *testing.T) {
	d := parse(t, `{name: x, inputs: {a: {}, b: {required: true}, c: {default: new}}, steps: [{name: s, run: "true"}]}`)
	open := parse(t, `{name: x, steps: [{name: s, run: "true"}]}`)
	original := map[string]string{"a": "1", "b": "2", "gone": "3"}
	for name, tc := range map[string]struct {
		d             *Definition
		changes, want string
	}{
		"unchanged":        {d, ``, `{"a":"1","b":"2","c":"new"}`},
		"null":             {d, `null`, `{"a":"1","b":"2","c":"new"}`},
		"one changed":      {d, `{"b": 12345678901234567890}`, `{"a":"1","b":"12345678901234567890","c":"new"}`},
		"nothing declared": {open, `{"d": [1]}`, `{"a":"1","b":"2","d":"[1]","gone":"3"}`},
		"not one it has":   {d, `{"gone": "4"}`, `unknown input "gone"`},
		"not an object":    {d, `[1]`, `input must be a JSON object`},
	} {
		in, err := tc.d.ForkInput(original, json.RawMessage(tc.changes))
		b, _ := json.Marshal(in)
		if got := string(b); got != tc.want && (err == nil || !strings.HasPrefix(err.Error(), tc.want)) {
			t.Errorf("%s: got %s, %v; want %s", name, got, err, tc.want)
		}
	}
}

// A fork that fails undoes what it did, and leaves alone what it inherited.
func TestInheritedStepsAreNotUndone(t *testing.T) {
	s := newSim(t, `
name: x
steps:
  - {name: a, run: a, compensate: undo a}
  - {name: b, run: b, compensate: undo b, depends_on: [a]}
  - {name: c, run: c, compensate: undo c, depends_on: [b]}
  - {name: d, run: d, depends_on: [c]}
`, map[string]string{"d": "FAILED"})
	for _, name := range []string{"a", "b"} {
		s.update(name, func(x *StepState) { x.Status, x.Inherited = StepCompleted, true })
	}
	s.runToEnd()
	if s.run.Status != StatusFailed || s.statusOf("a") != StepCompleted || s.statusOf("b") != StepCompleted || s.statusOf("c") != StepCompensated {
		t.Errorf("run is %+v", s.run)
	}
	if want := []string{"0:start:c", "1:start:d", "2:compensate:c"}; !slices.Equal(s.events, want) {
		t.Errorf("it did %v, want %v", s.events, want)
	}
}
