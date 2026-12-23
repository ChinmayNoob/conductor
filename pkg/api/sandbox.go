package api

import (
	"context"
	"encoding/json"
	"mime"
	"net/http"
	"path"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// sandboxOf returns what became of a sandbox task's program, or nil if there
// is nothing to tell.
func (s *Server) sandboxOf(ctx context.Context, t *db.Task) (*workflow.SandboxResult, error) {
	if t.Type != workflow.TypeSandbox || !t.Status.Terminal() {
		return nil, nil
	}
	run, err := s.db.GetSandboxRun(ctx, t.ID)
	if err != nil || run == nil {
		return nil, err
	}
	out := &workflow.SandboxResult{}
	return out, json.Unmarshal(run.Result, out)
}

// handleTaskFile sends a file that a sandboxed program left. It could be a
// page with a script, made to be opened here: so it is never shown, only
// downloaded.
func (s *Server) handleTaskFile(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("path")
	if name == "" {
		writeError(w, http.StatusBadRequest, "path is required: the path of a file, as the task lists it under sandbox.files")
		return
	}
	t := s.loadTask(w, r, r.PathValue("id"))
	if t == nil {
		return
	}
	run, err := s.sandboxOf(r.Context(), t)
	var f *db.File
	if err == nil && run != nil {
		f, err = s.db.SandboxFile(r.Context(), t.ID, name)
	}
	if err != nil {
		s.internalError(w, "Failed to get a sandbox's file", err)
		return
	}
	if f == nil {
		writeError(w, http.StatusNotFound, "the task has no such file")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": path.Base(f.Path)}))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Header().Set("Cache-Control", "private, no-store")
	_, _ = w.Write(f.Content)
}
