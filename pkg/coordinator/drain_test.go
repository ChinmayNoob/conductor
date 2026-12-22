package coordinator

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"google.golang.org/grpc"
)

const benchDiamond = `
name: diamond
defaults: {retries: 0}
steps:
  - {name: a, run: "true"}
  - {name: b, run: "true", depends_on: [a]}
  - {name: c, run: "true", depends_on: [a]}
  - {name: d, run: "true", depends_on: [b, c]}
`

// instantWorker finishes every task the moment it gets it, so a drain
// measures the leader and Postgres and nothing else.
type instantWorker struct {
	grpcapi.WorkerServiceClient
	s *Server
}

func (w instantWorker) SubmitTask(_ context.Context, r *grpcapi.TaskRequest, _ ...grpc.CallOption) (*grpcapi.TaskResponse, error) {
	go func() {
		_, _ = w.s.UpdateTaskStatus(context.Background(), &grpcapi.UpdateTaskStatusRequest{
			TaskId: r.TaskId, Attempt: r.Attempt, Status: grpcapi.TaskStatus_COMPLETE, Output: "ok"})
	}()
	return &grpcapi.TaskResponse{Success: true}, nil
}

// BenchmarkDrain works through a backlog that is there from the start. An
// iteration is one workflow run (a diamond of four steps), or four plain
// tasks. Run it at two commits, with a fixed number of iterations, to see
// what a change to the hot path costs:
//
//	go test ./pkg/coordinator -run '^$' -bench Drain -benchtime 1000x -count 5
func BenchmarkDrain(b *testing.B) {
	b.Run("runs", func(b *testing.B) {
		benchDrain(b, func(s *Server) {
			_, err := s.SubmitWorkflow(context.Background(), &grpcapi.WorkflowRequest{Name: "diamond"})
			check(b, err)
		})
	})
	b.Run("tasks", func(b *testing.B) {
		benchDrain(b, func(s *Server) {
			n := db.DefaultTask("true")
			n.Requirements = shell
			for range 4 {
				_, _, err := s.db.CreateTask(context.Background(), n)
				check(b, err)
			}
		})
	})
}

func benchDrain(b *testing.B, submit func(*Server)) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	s := newLeader(b)
	s.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, w := range s.workers {
		w.client, w.Slots = instantWorker{s: s}, 32
	}
	def, err := workflow.Parse([]byte(benchDiamond))
	check(b, err)
	spec, err := json.Marshal(def)
	check(b, err)
	_, _, err = s.db.SaveDefinition(ctx, "default", def.Name, spec)
	check(b, err)
	conn, err := sql.Open("postgres", testDSN[s])
	check(b, err)
	defer conn.Close()

	for range b.N {
		submit(s)
	}
	_, err = conn.Exec(`ANALYZE`)
	check(b, err)

	var before, wal float64
	const written = `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')`
	check(b, conn.QueryRow(written).Scan(&before))
	b.ResetTimer()
	done := make(chan struct{})
	go func() { defer close(done); s.dispatchLoop(ctx) }()
	for left := 1; left > 0; time.Sleep(20 * time.Millisecond) {
		check(b, conn.QueryRow(`SELECT (SELECT count(*) FROM tasks WHERE status IN ('QUEUED', 'STARTED'))
			+ (SELECT count(*) FROM workflows WHERE status = 'RUNNING')`).Scan(&left))
	}
	b.StopTimer()
	stop()
	<-done
	s.sends.Wait()
	check(b, conn.QueryRow(written).Scan(&wal))
	b.ReportMetric(float64(4*b.N)/b.Elapsed().Seconds(), "tasks/s")
	b.ReportMetric((wal-before)/float64(4*b.N), "walB/task")
}
