// Package api is Conductor's HTTP API. It reads state straight from Postgres
// and sends commands (submit, cancel) to the coordinator over gRPC.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/ai"
	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// nameRe validates names of namespaces, queues, schedules and definitions.
var nameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

type Server struct {
	db              *db.DB
	coordinator     grpcapi.CoordinatorServiceClient
	maxRequestBytes int64
	log             *slog.Logger
	assistant       *ai.Assistant
	version         string
	closing         chan struct{} // closed when the API shuts down

	openAPIOnce sync.Once // builds openAPI
	openAPI     []byte
}

func NewServer(database *db.DB, coordinator grpcapi.CoordinatorServiceClient, maxRequestBytes int64) *Server {
	return &Server{
		db:              database,
		coordinator:     coordinator,
		maxRequestBytes: maxRequestBytes,
		log:             slog.Default(),
		closing:         make(chan struct{}),
	}
}

// CloseStreams ends the responses that follow something, which would
// otherwise hold up a shutdown. Their readers connect again, to another
// replica. Call it once.
func (s *Server) CloseStreams() { close(s.closing) }

// streaming prepares to answer with a stream. The context it returns also
// ends when the API shuts down.
func (s *Server) streaming(w http.ResponseWriter, r *http.Request, media string) (context.Context, context.CancelFunc) {
	if rec, ok := w.(*statusRecorder); ok {
		rec.streamed = true
	}
	w.Header().Set("Content-Type", media)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Accel-Buffering", "no") // nginx would hold it back
	w.WriteHeader(http.StatusOK)
	return s.untilClosing(r.Context())
}

// untilClosing returns a context that also ends when the API shuts down.
func (s *Server) untilClosing(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-ctx.Done():
		case <-s.closing:
			cancel()
		}
	}()
	return ctx, cancel
}

// SetVersion sets the version the server reports to MCP clients.
func (s *Server) SetVersion(v string) { s.version = v }

// access is which API keys may call a route.
type access int

const (
	public access = iota // no key needed
	anyKey
	admin
)

type route struct {
	pattern string
	access  access
	handler http.HandlerFunc
}

// routes lists the API. Each needs an entry in operations (openapi.go),
// which describes it in the OpenAPI document; a test checks that.
func (s *Server) routes() []route {
	return []route{
		{"GET /health", public, s.handleHealth},
		{"GET /openapi.json", public, s.handleOpenAPI},

		{"POST /v1/tasks", anyKey, s.handleCreateTask},
		{"GET /v1/tasks", anyKey, s.handleListTasks},
		{"GET /v1/tasks/{id}", anyKey, s.handleGetTask},
		{"POST /v1/tasks/{id}/cancel", anyKey, s.handleCancelTask},
		{"POST /v1/tasks/{id}/requeue", anyKey, s.handleRequeueTask},
		{"GET /v1/tasks/{id}/attempts", anyKey, s.handleTaskAttempts},
		{"GET /v1/tasks/{id}/explanation", anyKey, s.handleGetExplanation},
		{"POST /v1/tasks/{id}/explain", anyKey, s.handleExplainTask},
		{"POST /v1/ai/workflow", anyKey, s.handleAIWorkflow},
		{"POST /v1/ai/ask", anyKey, s.handleAIAsk},
		{"GET /v1/tasks/{id}/logs", anyKey, s.handleTaskLogs},
		{"GET /v1/tasks/{id}/file", anyKey, s.handleTaskFile},
		{"GET /v1/dead-letter", anyKey, s.handleDeadLetter},
		{"GET /v1/stats", anyKey, s.handleStats},
		{"GET /v1/stats/timeline", anyKey, s.handleTimeline},

		{"PUT /v1/workflow-definitions", anyKey, s.handleSaveDefinition},
		{"POST /v1/workflow-definitions", anyKey, s.handleSaveDefinition},
		{"GET /v1/workflow-definitions", anyKey, s.handleListDefinitions},
		{"GET /v1/workflow-definitions/{name}", anyKey, s.handleGetDefinition},

		{"POST /v1/workflows", anyKey, s.handleCreateWorkflow},
		{"GET /v1/workflows", anyKey, s.handleListWorkflows},
		{"GET /v1/workflows/{id}", anyKey, s.handleGetWorkflow},
		{"GET /v1/workflows/{id}/events", anyKey, s.handleWorkflowEvents},
		{"GET /v1/workflows/{id}/history", anyKey, s.handleListHistory},
		{"GET /v1/workflows/{id}/history/{seq}", anyKey, s.handleGetWorkflowAt},
		{"POST /v1/workflows/{id}/fork", anyKey, s.handleForkWorkflow},
		{"GET /v1/workflows/{id}/steps/{step}/items", anyKey, s.handleListItems},
		{"POST /v1/workflows/{id}/cancel", anyKey, s.handleCancelWorkflow},
		{"POST /v1/workflows/{id}/steps/{step}/approve", anyKey, s.handleDecideStep(true)},
		{"POST /v1/workflows/{id}/steps/{step}/reject", anyKey, s.handleDecideStep(false)},
		{"POST /v1/workflows/{id}/signals/{name}", anyKey, s.handleSignal},
		{"GET /v1/approvals", anyKey, s.handleListApprovals},
		{"GET /v1/agent-runs/{id}", anyKey, s.handleGetAgentRun},

		{"POST /v1/code/poll", anyKey, s.handlePollCode},
		{"POST /v1/code/turns/{id}/steps", anyKey, s.handleStartCodeStep},
		{"POST /v1/code/turns/{id}/steps/{number}", anyKey, s.handleReportCodeStep},
		{"POST /v1/code/turns/{id}/end", anyKey, s.handleEndCodeTurn},

		{"POST /v1/schedules", anyKey, s.handleCreateSchedule},
		{"GET /v1/schedules", anyKey, s.handleListSchedules},
		{"GET /v1/schedules/{name}", anyKey, s.handleGetSchedule},
		{"PUT /v1/schedules/{name}", anyKey, s.handlePutSchedule},
		{"DELETE /v1/schedules/{name}", anyKey, s.handleDeleteSchedule},
		{"POST /v1/schedules/{name}/pause", anyKey, s.handlePauseSchedule},
		{"POST /v1/schedules/{name}/resume", anyKey, s.handleResumeSchedule},
		{"POST /v1/schedules/{name}/trigger", anyKey, s.handleTriggerSchedule},

		{"POST /hooks/{namespace}/{name}", public, s.handleHook},
		{"POST /v1/webhooks", anyKey, s.handleCreateWebhook},
		{"GET /v1/webhooks", anyKey, s.handleListWebhooks},
		{"GET /v1/webhooks/{name}", anyKey, s.handleGetWebhook},
		{"PUT /v1/webhooks/{name}", anyKey, s.handleUpdateWebhook},
		{"DELETE /v1/webhooks/{name}", anyKey, s.handleDeleteWebhook},
		{"POST /v1/webhooks/{name}/pause", anyKey, s.handlePauseWebhook},
		{"POST /v1/webhooks/{name}/resume", anyKey, s.handleResumeWebhook},
		{"GET /v1/webhooks/{name}/events", anyKey, s.handleListWebhookEvents},
		{"GET /v1/webhooks/{name}/events/{id}", anyKey, s.handleGetWebhookEvent},
		{"POST /v1/webhooks/{name}/events/{id}/replay", anyKey, s.handleReplayWebhookEvent},

		{"GET /v1/queues", anyKey, s.handleListQueues},
		{"PUT /v1/queues/{name}", anyKey, s.handlePutQueue},
		{"DELETE /v1/queues/{name}", anyKey, s.handleDeleteQueue},

		{"GET /v1/workers", admin, s.handleListWorkers},
		{"GET /v1/cluster", admin, s.handleCluster},

		{"POST /v1/namespaces", admin, s.handleCreateNamespace},
		{"GET /v1/namespaces", admin, s.handleListNamespaces},
		{"PUT /v1/namespaces/{name}", admin, s.handleUpdateNamespace},

		{"POST /v1/api-keys", admin, s.handleCreateAPIKey},
		{"GET /v1/api-keys", admin, s.handleListAPIKeys},
		{"DELETE /v1/api-keys/{id}", admin, s.handleRevokeAPIKey},
	}
}

// Handler returns the API's HTTP handler with all routes and middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /ui/", uiHandler())
	mux.Handle("GET /{$}", http.RedirectHandler("/ui/", http.StatusFound))

	for _, r := range s.routes() {
		h := http.Handler(r.handler)
		switch r.access {
		case admin:
			h = s.authenticate(requireAdmin(r.handler))
		case anyKey:
			h = s.authenticate(h)
		}
		mux.Handle(r.pattern, h)
	}
	mux.Handle("POST /mcp", s.authenticate(s.mcpHandler(mux)))

	// Tracing wraps everything but health checks. otelhttp names each span
	// once the mux has matched a route.
	return otelhttp.NewHandler(s.logRequests(cors(mux)), "http",
		otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/health" }),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			if r.Pattern != "" {
				return r.Pattern
			}
			return r.Method
		}))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.db.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// --- helpers ---

type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		slog.Debug("Failed to write response", "error", err)
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, errorResponse{Error: msg})
}

// createdOr returns 201 for a new resource and 200 for an existing one (e.g.
// a repeated idempotency key).
func createdOr(created bool) int {
	if created {
		return http.StatusCreated
	}
	return http.StatusOK
}

// readBody reads a request body, enforcing the size limit. It writes the
// error response itself and returns false on failure.
func (s *Server) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxRequestBytes))
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeds %d bytes", tooBig.Limit))
		return nil, false
	case err != nil:
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return nil, false
	case len(body) == 0:
		writeError(w, http.StatusBadRequest, "request body is empty")
		return nil, false
	}
	return body, true
}

// decode reads a JSON body into v, rejecting unknown fields and oversized
// bodies. It writes the error response itself and returns false on failure.
func (s *Server) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	body, ok := s.readBody(w, r)
	if !ok {
		return false
	}
	return decodeJSON(w, body, v)
}

func decodeJSON(w http.ResponseWriter, body []byte, v any) bool {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

// writeRPCError translates a coordinator error into an HTTP response.
func (s *Server) writeRPCError(w http.ResponseWriter, err error) {
	st, _ := status.FromError(err)
	switch st.Code() {
	case codes.InvalidArgument:
		writeError(w, http.StatusBadRequest, st.Message())
	case codes.NotFound:
		writeError(w, http.StatusNotFound, st.Message())
	case codes.FailedPrecondition, codes.AlreadyExists:
		writeError(w, http.StatusConflict, st.Message())
	case codes.ResourceExhausted:
		writeError(w, http.StatusTooManyRequests, st.Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		writeError(w, http.StatusServiceUnavailable, "coordinator unavailable")
	default:
		s.log.Error("Coordinator call failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func (s *Server) internalError(w http.ResponseWriter, msg string, err error) {
	s.log.Error(msg, "error", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

// parseLimit reads ?limit= (default 100, max 1000).
func parseLimit(w http.ResponseWriter, r *http.Request) (int, bool) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return 100, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 1000 {
		writeError(w, http.StatusBadRequest, "limit must be between 1 and 1000")
		return 0, false
	}
	return n, true
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Auth uses bearer tokens, not cookies, so allowing any origin is safe.
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Conductor-Namespace, Mcp-Method, Mcp-Name, Mcp-Protocol-Version")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code     int
	streamed bool // open for as long as the caller wants
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the real writer (to flush).
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)

		// The mux records the matched pattern on the request: a bounded
		// label, unlike the path.
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		metrics.HTTPRequests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		if !rec.streamed {
			metrics.HTTPDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
		}

		level := slog.LevelInfo
		if (r.Method == http.MethodGet || rec.streamed) && rec.code < 500 {
			level = slog.LevelDebug // polling would drown out everything else
		}
		s.log.Log(r.Context(), level, "HTTP request",
			"method", r.Method, "path", r.URL.Path, "status", rec.code, "duration", time.Since(start))
	})
}
