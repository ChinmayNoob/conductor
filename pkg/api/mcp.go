package api

import (
	"bytes"
	"io"
	"net/http"
	"strings"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/mcpserver"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// mcpHandler serves the Model Context Protocol. Its tools call the API like
// any other client, only without leaving the process, with the caller's own
// key: whatever the API checks and allows holds for them too. It keeps no
// sessions, so any API server can take any request.
func (s *Server) mcpHandler(api http.Handler) http.Handler {
	inProcess := &http.Client{Transport: loopback{api}}
	return mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		c := client.New("http://conductor", key).WithNamespace(namespace(r)).WithHTTPClient(inProcess)
		srv, err := mcpserver.New(r.Context(), c, s.version)
		if err != nil {
			s.log.Error("Failed to serve MCP", "error", err)
			return nil
		}
		return srv
	}, &mcp.StreamableHTTPOptions{
		Stateless:           true,
		JSONResponse:        true,
		MaxRequestBodyBytes: s.maxRequestBytes,
		// It guards servers without authentication, and would refuse requests
		// that a reverse proxy on the same machine passes on.
		DisableLocalhostProtection: true,
	})
}

// loopback answers requests with a handler of this process.
type loopback struct{ handler http.Handler }

func (l loopback) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	if r.Body == nil {
		r.Body = http.NoBody
	}
	defer r.Body.Close()
	w := &memoryResponse{header: http.Header{}, code: http.StatusOK}
	l.handler.ServeHTTP(w, r)
	return &http.Response{
		StatusCode: w.code, Status: http.StatusText(w.code), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: w.header, Body: io.NopCloser(&w.body), ContentLength: int64(w.body.Len()), Request: r,
	}, nil
}

type memoryResponse struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (m *memoryResponse) Header() http.Header         { return m.header }
func (m *memoryResponse) WriteHeader(code int)        { m.code = code }
func (m *memoryResponse) Write(b []byte) (int, error) { return m.body.Write(b) }
