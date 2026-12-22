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
	down       atomic.Bool
	tries      atomic.Int32
	reports    chan *grpcapi.UpdateTaskStatusRequest
	heartbeats chan *grpcapi.HeartbeatRequest
}

func (c *reportSink) SendHeartbeat(_ context.Context, r *grpcapi.HeartbeatRequest) (*grpcapi.HeartbeatResponse, error) {
	c.heartbeats <- r
	return &grpcapi.HeartbeatResponse{Acknowledged: true}, nil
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
	sink.heartbeats = make(chan *grpcapi.HeartbeatRequest, 1)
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

func TestHeartbeatsListTasksUntilReported(t *testing.T) {
	sink := &reportSink{}
	sink.down.Store(true)
	s := runHTTPTask(t, sink, 0, "ok")
	for deadline := time.Now().Add(5 * time.Second); sink.tries.Load() < 2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the worker did not try again")
		}
	}
	s.sendHeartbeat(context.Background())
	hb := <-sink.heartbeats
	if !hb.ListsTasks || hb.Running != 0 || len(hb.Tasks) != 1 || hb.Tasks[0].TaskId != "t" || hb.Tasks[0].Attempt != 1 {
		t.Fatalf("heartbeat %v, want no running task but the unreported one listed", hb)
	}

	sink.down.Store(false)
	<-sink.reports
	s.wg.Wait()
	s.sendHeartbeat(context.Background())
	if hb := <-sink.heartbeats; len(hb.Tasks) != 0 {
		t.Fatalf("heartbeat still lists %v", hb.Tasks)
	}
}

// A result outlives an outage, however long; only a coordinator's refusal or
// reportTimeout makes the worker give up on it.
func TestResultSurvivesALongOutage(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 35 seconds")
	}
	t.Parallel()
	sink := &reportSink{}
	sink.down.Store(true)
	runHTTPTask(t, sink, 0, "ok")
	time.Sleep(33 * time.Second)
	sink.down.Store(false)
	select {
	case r := <-sink.reports:
		if r.Status != grpcapi.TaskStatus_COMPLETE {
			t.Fatalf("reported %v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the result was dropped")
	}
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
