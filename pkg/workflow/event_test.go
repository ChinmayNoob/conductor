package workflow

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func testEvent(t *testing.T) *Event {
	t.Helper()
	e, err := NewEvent("pull_request.opened", "d-1",
		[]byte(`{"number":12345678901234567890,"pr":{"title":"Fix \"it\"; echo $(id)","body":null,"labels":[{"name":"bug"}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestEventInput(t *testing.T) {
	in, err := testEvent(t).Input(map[string]any{
		"number": "${{ event.number }}",
		"title":  "${{event.pr.title}}",
		"about":  "${{ event_type }} #${{ event.number }} (${{ event_id }})",
		"label":  "${{ event.pr.labels.0.name }}",
		"body":   "${{ event.pr.body }}",
		"fixed":  true,
		"nested": map[string]any{"a": []any{"${{ event.pr.labels }}"}},
		"absent": "${{ event.pr.milestone }}",
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	got, err := (&Definition{}).PrepareInputs(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"number": "12345678901234567890",
		"title":  `Fix "it"; echo $(id)`,
		"about":  "pull_request.opened #12345678901234567890 (d-1)",
		"label":  "bug",
		"body":   "",
		"fixed":  "true",
		"nested": `{"a":["[{\"name\":\"bug\"}]"]}`,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("input:\n got %v\nwant %v", got, want)
	}
	// In the middle of other text there is nothing to leave out.
	_, err = testEvent(t).Input(map[string]any{"x": "by ${{ event.pr.author }}"})
	if err == nil || !strings.Contains(err.Error(), `no "pr.author"`) {
		t.Errorf("error = %v", err)
	}
	if in, err := testEvent(t).Input(map[string]any{"all": "${{ event }}"}); err != nil || in["all"] == nil {
		t.Errorf("the whole event: %v, %v", in, err)
	}
}

func TestCheckEventInput(t *testing.T) {
	d, err := Parse([]byte("name: w\ninputs:\n  a: {required: true}\n  b: {default: x}\nsteps:\n  - {name: s, run: \"true\"}\n"))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		m    map[string]any
		want string
	}{
		{map[string]any{"a": "${{ event.x.y }} ${{ event }} ${{ event_id }} ${{ event_type }}"}, ""},
		{map[string]any{"b": "x"}, `needs the input "a"`},
		{map[string]any{"a": "1", "c": "x"}, `no input "c"`},
		{map[string]any{"a": "${{ inputs.b }}"}, "unknown expression"},
		{map[string]any{"a": map[string]any{"deep": []any{"${{ event..x }}"}}}, "unknown expression"},
	} {
		err := d.CheckEventInput(c.m)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%v: %v, want %q", c.m, err, c.want)
		}
	}
	// A step can't use the event: it reaches steps as inputs.
	if _, err := Parse([]byte("name: w\nsteps:\n  - {name: s, run: \"true\", env: {X: \"${{ event.x }}\"}}\n")); err == nil {
		t.Error("a step may refer to the event")
	}
}
