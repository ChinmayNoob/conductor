package sim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/api"
	"github.com/ChinmayNoob/conductor/pkg/coordclient"
	"github.com/ChinmayNoob/conductor/pkg/coordinator"
	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// This file starts the real components on simulated nodes, wired as
// pkg/app wires them, and carries the calls between them.

type rpcHandler = grpc.MethodHandler

// openDB connects a process to Postgres. The database is closed when the
// process dies.
func (p *process) openDB() (*db.DB, error) {
	d, err := db.OpenConnector(p.ctx, connector{p})
	if err != nil {
		return nil, err
	}
	d.UnlimitConns()
	context.AfterFunc(p.ctx, func() { d.Close() })
	return d, nil
}

func (p *process) coordinators() []string {
	var seeds []string
	for _, n := range p.w.order {
		if strings.HasPrefix(n.name, "coord-") {
			seeds = append(seeds, n.address)
		}
	}
	return seeds
}

func bootCoordinator(p *process) {
	w := p.w
	stopped := make(chan struct{})
	runCtx, stop := context.WithCancel(p.ctx)
	go func() {
		defer close(stopped)
		d, err := p.openDB()
		if err != nil {
			return // it died first
		}
		srv := coordinator.NewServer(d, coordinator.Options{
			ID: p.node.name, Address: p.node.address,
			Listen: w.listen(p), Dial: p.dial,
			PriorityAging: 5 * time.Minute,
			Log:           w.logger(p),
		})
		handlers := make(map[string]rpcHandler)
		for _, m := range grpcapi.CoordinatorService_ServiceDesc.Methods {
			handlers["/"+grpcapi.CoordinatorService_ServiceDesc.ServiceName+"/"+m.MethodName] = m.Handler
		}
		w.mu.Lock()
		p.service = func(method string) (rpcHandler, any) { return handlers[method], srv }
		p.intercept = srv.LeaderOnly
		w.mu.Unlock()
		srv.Run(runCtx)
	}()
	p.stop = func() {
		stop()
		p.refuseCalls()
		<-stopped
	}
}

func bootWorker(slots int) func(p *process) {
	return func(p *process) {
		w := p.w
		coord, err := coordclient.NewWithDialer(p.coordinators(), p.dial)
		if err != nil {
			panic(err)
		}
		h := fnv.New32a()
		h.Write([]byte(p.node.name))
		srv := worker.NewServer(worker.Options{
			ID: h.Sum32()%9000 + 1000, Address: p.node.address, Slots: slots, Types: []string{"shell"},
			Labels:    map[string]string{worker.LabelLLM: "true", worker.LabelSandbox: "true"},
			MaxOutput: 1 << 16, Coordinator: coord, Execute: w.execute(p), ExecuteProgram: w.executeProgram(p), Log: w.logger(p),
		})
		handlers := make(map[string]rpcHandler)
		for _, m := range grpcapi.WorkerService_ServiceDesc.Methods {
			handlers["/"+grpcapi.WorkerService_ServiceDesc.ServiceName+"/"+m.MethodName] = m.Handler
		}
		p.service = func(method string) (rpcHandler, any) { return handlers[method], srv }
		beatCtx, stopBeats := context.WithCancel(p.ctx)
		go srv.RunHeartbeats(beatCtx)
		drain := func(patience time.Duration) {
			ctx, cancel := context.WithTimeout(context.Background(), patience)
			defer cancel()
			srv.Drain(ctx)
			stopBeats()
		}
		p.stop = func() { drain(20 * time.Second) }
		// So that the goroutines of a dead worker end.
		p.cleanup = append(p.cleanup, func() { go drain(0) })
	}
}

func bootAPI(p *process) {
	w := p.w
	go func() {
		d, err := p.openDB()
		if err != nil {
			return
		}
		coord, err := coordclient.NewWithDialer(p.coordinators(), p.dial)
		if err != nil {
			panic(err)
		}
		h := api.NewServer(d, coord, 1<<20).Handler()
		w.mu.Lock()
		p.http = h
		w.mu.Unlock()
	}()
	p.stop = p.refuseCalls
}

// refuseCalls takes no more calls and waits for the ones being answered, as
// a gRPC or HTTP server that is shutting down does.
func (p *process) refuseCalls() {
	p.w.mu.Lock()
	p.closing = true
	p.w.mu.Unlock()
	p.calls.Wait()
}

// --- calls ---

// dial is the grpcapi.Dialer of a process.
func (p *process) dial(address string) (grpcapi.Conn, error) { return &rpcConn{p, address}, nil }

// rpcConn carries gRPC calls over the simulated network. gRPC itself isn't
// part of the simulation: its behavior towards a caller is.
type rpcConn struct {
	p       *process
	address string
}

func (c *rpcConn) Close() error { return nil }

func (c *rpcConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("sim: no streams")
}

func (c *rpcConn) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	w := c.p.w
	name := method[strings.LastIndex(method, "/")+1:]
	in := proto.Clone(args.(proto.Message))
	var out any
	var callErr error
	err := w.exchange(ctx, c.p, c.address, name+" "+describe(in), func(ctx context.Context, to *process) bool {
		w.mu.Lock()
		service, intercept := to.service, to.intercept
		w.mu.Unlock()
		if service == nil {
			return false // it isn't listening yet
		}
		handler, srv := service(method)
		out, callErr = handler(srv, ctx, func(v any) error {
			proto.Merge(v.(proto.Message), in)
			return nil
		}, intercept)
		return true
	})
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	case errors.Is(err, errDead):
		return status.Error(codes.Aborted, err.Error()) // nothing retries this
	case err != nil:
		return status.Error(codes.Unavailable, err.Error())
	case callErr != nil:
		return status.Convert(callErr).Err()
	}
	proto.Merge(reply.(proto.Message), out.(proto.Message))
	return nil
}

// describe is a message as text, the same every time (unlike its String).
func describe(m proto.Message) string {
	b, err := json.Marshal(m)
	if err != nil {
		return fmt.Sprint(m)
	}
	return string(b)
}

// exchange sends a request from p to the process at an address, runs handle
// there and carries the answer back. It returns an error if either way fails:
// the caller then can't tell whether the request was handled.
func (w *World) exchange(ctx context.Context, p *process, address, message string, handle func(ctx context.Context, to *process) bool) (err error) {
	from := p.node.name
	w.mu.Lock()
	n := w.byAddr[address]
	w.mu.Unlock()
	if n == nil {
		return errRefused
	}
	defer func() {
		// Calls that began together also run out of time together, and those to
		// one machine all end with it.
		if err != nil {
			w.scatter(p, from, n.name, message, onBehalfOf(ctx))
		}
	}()
	label := message
	if len(label) > 160 {
		label = label[:160] + "..."
	}
	lost := w.unlucky(from, n.name, message+onBehalfOf(ctx))
	if lost == 1 {
		p.tell("-> %s: %s: lost on the way", n.name, label)
		return errReset
	}
	if err := w.travel(ctx, p, from, n.name, message, 0, ordinary); err != nil {
		p.tell("-> %s: %s: %v", n.name, label, err)
		return err
	}
	w.mu.Lock()
	to := n.proc
	refused := to == nil || to.isDead() || to.closing
	if !refused {
		to.calls.Add(1)
	}
	w.mu.Unlock()
	if refused {
		if w.vanished(n) {
			// Nobody is there to refuse the connection.
			if err := w.pause(ctx, p, 20*time.Second); err != nil {
				return err
			}
			return errTimeout
		}
		return errRefused
	}

	callCtx, hangUp := context.WithCancel(callFor(to.ctx, ctx, from, message))
	defer func() {
		if p.isDead() && w.vanished(p.node) {
			// Nobody tells the other side that the caller's machine is off.
			go func() { <-w.alarm(silence).C; hangUp() }()
			return
		}
		hangUp()
	}()
	if d, ok := ctx.Deadline(); ok {
		// The server learns how much time is left, so its deadline is a moment
		// later than the caller's.
		var cancel context.CancelFunc
		callCtx, cancel = context.WithDeadline(callCtx, d.Add(time.Millisecond))
		context.AfterFunc(callCtx, cancel)
	}
	done := make(chan bool, 1)
	go func() {
		defer to.calls.Done()
		done <- handle(callCtx, to)
	}()
	listening := false
	select {
	case listening = <-done:
	case <-ctx.Done():
	case <-p.dead:
	case <-to.dead:
	}
	switch {
	case p.isDead():
		return errDead
	case to.isDead():
		p.tell("-> %s: %s: it died before it answered", n.name, label)
		return errReset
	case ctx.Err() != nil:
		p.tell("-> %s: %s: %v", n.name, label, ctx.Err())
		return ctx.Err()
	case !listening:
		return errRefused
	}
	if lost == 2 {
		p.tell("-> %s: %s: the answer was lost", n.name, label)
		return errReset
	}
	if err := w.travel(ctx, p, n.name, from, message, 0, ordinary); err != nil {
		p.tell("-> %s: %s: answered, but %v", n.name, label, err)
		return err
	}
	p.tell("-> %s: %s: ok", n.name, label)
	return nil
}

// unlucky decides whether a call loses its connection: 1 before it is handled,
// 2 after, 0 if not.
func (w *World) unlucky(from, to, message string) int {
	w.mu.Lock()
	flaky := w.flaky[from] + w.flaky[to]
	w.mu.Unlock()
	r := w.next("flaky", from, to, message)
	if flaky > 0 && r.IntN(4) == 0 {
		return 1 + r.IntN(2)
	}
	return 0
}

// vanished reports whether a node's machine is gone, not just its process.
func (w *World) vanished(n *node) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return n.gone
}

// request sends an HTTP request to an API node, as a user's client would, and
// returns the status and body.
func (w *World) request(ctx context.Context, p *process, to *node, method, path string, body any, headers http.Header) (int, []byte, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	if body == nil {
		payload = nil
	}
	rec := httptest.NewRecorder()
	err = w.exchange(ctx, p, to.address, method+" "+path+" "+string(payload), func(ctx context.Context, to *process) bool {
		w.mu.Lock()
		h := to.http
		w.mu.Unlock()
		if h == nil {
			return false
		}
		req := httptest.NewRequestWithContext(ctx, method, path, bytes.NewReader(payload))
		for k, v := range headers {
			req.Header[k] = v
		}
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, req)
		return true
	})
	if err != nil {
		return 0, nil, err
	}
	res := rec.Result()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, b, nil
}
