// Package stack is a Conductor for tests: a real database, coordinator, worker
// and API in one process, but the test says what comes of each task. It is for
// testing what sits on top of the API; the end-to-end tests run real tasks.
package stack

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/api"
	"github.com/ChinmayNoob/conductor/pkg/coordclient"
	"github.com/ChinmayNoob/conductor/pkg/coordinator"
	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/security"
	"github.com/ChinmayNoob/conductor/pkg/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Stack is a running Conductor.
type Stack struct {
	URL string
	Key string  // an admin API key
	SQL *sql.DB // the database, for what no API does
}

// Start runs a Conductor with its own database until the test ends. It skips
// the test without CONDUCTOR_TEST_DATABASE_URL.
func Start(t testing.TB, execute worker.Executor) *Stack {
	t.Helper()
	dsn := newDatabase(t)
	database, err := db.Open(context.Background(), dsn)
	must(t, err)
	t.Cleanup(func() { database.Close() })
	must(t, database.Migrate(context.Background()))
	direct, err := sql.Open("postgres", dsn)
	must(t, err)
	t.Cleanup(func() { direct.Close() })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dial := grpcapi.Dial(grpc.WithTransportCredentials(insecure.NewCredentials()))

	coordAddr, serveCoord := listen(t)
	coord := coordinator.NewServer(database, coordinator.Options{ID: "test", Address: coordAddr, Dial: dial, Log: log,
		Listen: func(ctx context.Context, notified func(string)) error { return db.Listen(ctx, dsn, notified) }})
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() { coord.Run(ctx) })
	t.Cleanup(running.Wait)
	t.Cleanup(stop)
	serveCoord(func(s *grpc.Server) { grpcapi.RegisterCoordinatorServiceServer(s, coord) },
		grpc.ChainUnaryInterceptor(coord.LeaderOnly))

	client, err := coordclient.NewWithDialer([]string{coordAddr}, dial)
	must(t, err)
	t.Cleanup(client.Close)
	workerAddr, serveWorker := listen(t)
	w := worker.NewServer(worker.Options{ID: 7, Address: workerAddr, Slots: 20, Coordinator: client, Execute: execute, ExecuteProgram: RunProgram, Labels: map[string]string{worker.LabelLLM: "true", worker.LabelSandbox: "true"}, Log: log})
	serveWorker(func(s *grpc.Server) { grpcapi.RegisterWorkerServiceServer(s, w) })
	running.Go(func() { w.RunHeartbeats(ctx) })

	key := security.GenerateAPIKey()
	must(t, database.EnsureAPIKey(ctx, "test", security.HashAPIKey(key), key[:8], true))
	server := api.NewServer(database, client, 1<<20)
	web := httptest.NewServer(server.Handler())
	t.Cleanup(web.Close)
	t.Cleanup(server.CloseStreams)
	return &Stack{URL: web.URL, Key: key, SQL: direct}
}

// newDatabase creates an empty database.
func newDatabase(t testing.TB) (dsn string) {
	t.Helper()
	base := os.Getenv("CONDUCTOR_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("CONDUCTOR_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := sql.Open("postgres", base)
	must(t, err)
	t.Cleanup(func() { admin.Close() })
	name := fmt.Sprintf("conductor_stack_%d", rand.Uint32())
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+name)
	must(t, err)
	t.Cleanup(func() { _, _ = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)") })

	u, err := url.Parse(base)
	must(t, err)
	u.Path = "/" + name
	return db.WithUTC(u.String())
}

// listen takes a free port. The address is known before there is anything to
// serve on it.
func listen(t testing.TB) (addr string, serve func(register func(*grpc.Server), opts ...grpc.ServerOption)) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	return lis.Addr().String(), func(register func(*grpc.Server), opts ...grpc.ServerOption) {
		s := grpc.NewServer(opts...)
		register(s)
		go func() { _ = s.Serve(lis) }()
		t.Cleanup(s.Stop)
	}
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
