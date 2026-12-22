package worker

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/coordclient"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// reportSink is a coordinator that is down for its first reports.
type reportSink struct {
	grpcapi.UnimplementedCoordinatorServiceServer
	down    atomic.Bool
	tries   atomic.Int32
	reports chan *grpcapi.UpdateTaskStatusRequest
}

func (c *reportSink) UpdateTaskStatus(_ context.Context, r *grpcapi.UpdateTaskStatusRequest) (*grpcapi.UpdateTaskStatusResponse, error) {
	c.tries.Add(1)
	if c.down.Load() {
		return nil, status.Error(codes.Unavailable, "down")
	}
	c.reports <- r
	return &grpcapi.UpdateTaskStatusResponse{}, nil
}

// runHTTPTask runs one http task returning body on a worker that reports to
// sink over real gRPC.
func runHTTPTask(t *testing.T, sink *reportSink, maxOutput int, body string) *Server {
	t.Helper()
	sink.reports = make(chan *grpcapi.UpdateTaskStatusRequest, 1)
	srv := grpc.NewServer()
	grpcapi.RegisterCoordinatorServiceServer(srv, sink)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	coord, err := coordclient.New([]string{lis.Addr().String()}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coord.Close)
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) }))
	t.Cleanup(web.Close)

	s := NewServer(Options{ID: 1, Slots: 1, MaxOutput: maxOutput, Coordinator: coord})
	resp, err := s.SubmitTask(context.Background(), &grpcapi.TaskRequest{TaskId: "t", Type: "http", Attempt: 1,
		TimeoutSeconds: 10, SpecJson: []byte(`{"url": "` + web.URL + `"}`)})
	if err != nil || !resp.Success {
		t.Fatal(resp, err)
	}
	return s
}

func TestAnyOutputIsReported(t *testing.T) {
	for name, c := range map[string]struct {
		body string
		max  int
	}{
		"latin-1":                      {"caf\xe9", 0},
		"NUL":                          {"a\x00b", 0},
		"cut in a character by limits": {strings.Repeat("日本語", 100), 100},
	} {
		t.Run(name, func(t *testing.T) {
			sink := &reportSink{}
			runHTTPTask(t, sink, c.max, c.body)
			select {
			case r := <-sink.reports:
				if r.Status != grpcapi.TaskStatus_COMPLETE || strings.Contains(r.Output, "\x00") {
					t.Fatalf("got %v %q", r.Status, r.Output)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the result was never reported")
			}
		})
	}
}
