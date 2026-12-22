package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

const specFile = "../../docs/openapi.json"

func served(t *testing.T) []byte {
	t.Helper()
	rec := httptest.NewRecorder()
	NewServer(nil, nil, 0).Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /openapi.json without a key: %d", rec.Code)
	}
	return rec.Body.Bytes()
}

// Every route is described, and nothing else is.
func TestOpenAPICoversEveryRoute(t *testing.T) {
	routes := make(map[string]bool)
	for _, r := range (&Server{}).routes() {
		routes[r.pattern] = true
		if _, ok := operations[r.pattern]; !ok {
			t.Errorf("%s is not described in operations (openapi.go)", r.pattern)
		}
	}
	ids := make(map[string]string)
	for pattern, op := range operations {
		if !routes[pattern] {
			t.Errorf("operations describes %s, which is no route", pattern)
		}
		if op.id == "" || op.summary == "" || op.tag == "" || len(op.responses) == 0 {
			t.Errorf("%s: the description is incomplete", pattern)
		}
		if other, dup := ids[op.id]; dup {
			t.Errorf("%s and %s share the ID %s", pattern, other, op.id)
		}
		ids[op.id] = pattern
	}
}

// The copy in the repository, for client generators, is what the API serves.
// Update it with UPDATE_OPENAPI=1 go test ./pkg/api
func TestOpenAPIFileIsCurrent(t *testing.T) {
	spec := served(t)
	if os.Getenv("UPDATE_OPENAPI") != "" {
		if err := os.WriteFile(specFile, spec, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	file, err := os.ReadFile(specFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytes.ReplaceAll(file, []byte("\r\n"), []byte("\n")), spec) {
		t.Fatal("docs/openapi.json is out of date: run UPDATE_OPENAPI=1 go test ./pkg/api")
	}
}

func TestOpenAPISchemas(t *testing.T) {
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]map[string]any
				Required   []string
			}
		}
	}
	spec := served(t)
	if err := json.Unmarshal(spec, &doc); err != nil {
		t.Fatal(err)
	}
	// Embedded structs are part of the struct they are in, and optional
	// fields aren't required.
	create := doc.Components.Schemas["CreateTaskRequest"]
	for _, field := range []string{"command", "priority", "delay_seconds"} {
		if create.Properties[field] == nil {
			t.Errorf("CreateTaskRequest has no %s", field)
		}
	}
	if len(create.Required) != 0 {
		t.Errorf("CreateTaskRequest requires %v", create.Required)
	}
	// A limit can be null, both ways.
	for _, name := range []string{"Queue", "QueueRequest"} {
		if doc.Components.Schemas[name].Properties["rate_limit"]["nullable"] != true {
			t.Errorf("%s.rate_limit is not nullable", name)
		}
	}
	// Every reference leads somewhere.
	for _, ref := range strings.Split(string(spec), `"$ref": "`)[1:] {
		ref, _, _ = strings.Cut(ref, `"`)
		if name, ok := strings.CutPrefix(ref, "#/components/schemas/"); ok {
			if _, found := doc.Components.Schemas[name]; !found {
				t.Errorf("%s doesn't exist", ref)
			}
		}
	}
}
