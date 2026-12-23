//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// These tests stop and kill workers and coordinators, so they run last (Go
// runs test files in name order). Each restores what it stopped.

func TestGracefulDrainFinishesRunningTask(t *testing.T) {
	c := newClient(t)
	marker := uniqueName("drain")

	task := submit(t, c, client.TaskRequest{Command: "sleep 6; echo " + marker})
	container := workerRunning(t, marker)
	plat.restoreLater(t, container)

	plat.stop(t, container, 30*time.Second) // SIGTERM, then wait for the drain

	task = waitTask(t, c, task.ID, 2*time.Minute)
	if task.Status != "COMPLETED" || task.RetryCount != 0 || !strings.Contains(task.Output, marker) {
		t.Fatalf("task = %s with %d retries and output %q; want COMPLETED on the first attempt",
			task.Status, task.RetryCount, task.Output)
	}
}

func TestWorkerCrashIsRecovered(t *testing.T) {
	c := newClient(t)
	marker := uniqueName("crash")

	task := submit(t, c, client.TaskRequest{
		Command:           "sleep 15; echo " + marker,
		RetryDelaySeconds: 1,
		TimeoutSeconds:    60,
	})
	container := workerRunning(t, marker)
	plat.restoreLater(t, container)

	plat.kill(t, container) // no chance to drain

	task = waitTask(t, c, task.ID, 3*time.Minute)
	if task.Status != "COMPLETED" || task.RetryCount != 1 {
		t.Fatalf("task = %s with %d retries; want COMPLETED after 1 retry", task.Status, task.RetryCount)
	}
}

func TestLeaderFailover(t *testing.T) {
	c := newClient(t)
	epoch, victim := leader(t, c)
	plat.restoreLater(t, victim)

	wf := startWorkflow(t, c, "order_pipeline", map[string]any{"order_id": uniqueName("ha")})
	var tasks []*client.Task
	for i := range 8 {
		tasks = append(tasks, submit(t, c, client.TaskRequest{Command: fmt.Sprintf("sleep 3; echo ha-%d", i)}))
	}
	time.Sleep(time.Second)

	killed := time.Now()
	plat.kill(t, victim)

	// A standby must take over quickly.
	var newEpoch int64
	for newEpoch <= epoch {
		if time.Since(killed) > 15*time.Second {
			t.Fatalf("no new leader 15s after killing the old one (epoch still %d)", epoch)
		}
		time.Sleep(200 * time.Millisecond)
		if cl, err := c.Cluster(ctxTimeout(t, 5*time.Second)); err == nil && cl.Leader != nil {
			newEpoch = cl.Leader.Epoch
		}
	}
	t.Logf("new leader (epoch %d) elected %v after the kill", newEpoch, time.Since(killed).Round(100*time.Millisecond))

	// Nothing may be lost: every task and the workflow finish successfully.
	for _, task := range tasks {
		task = waitTask(t, c, task.ID, 2*time.Minute)
		if task.Status != "COMPLETED" {
			t.Fatalf("task %s ended %s: %s", task.ID, task.Status, task.ErrorMessage)
		}
		// Results must arrive promptly, not after a long client timeout.
		if lag := task.CompletedAt.Sub(*task.StartedAt) - 3*time.Second; lag > 10*time.Second {
			t.Errorf("task %s result arrived %v after it finished", task.ID, lag.Round(100*time.Millisecond))
		}
	}
	if wf = waitWorkflow(t, c, wf.ID, 2*time.Minute); wf.Status != "COMPLETED" {
		t.Fatalf("workflow %s: %s", wf.Status, wf.ErrorMessage)
	}
}

// When the leader's host vanishes, its connections don't close: Postgres must
// not keep the leader lock for it until TCP gives up.
func TestVanishedLeaderIsReplaced(t *testing.T) {
	needCompose(t, "it disconnects a coordinator's Docker network")
	c := newClient(t)
	epoch, victim := leader(t, c)
	task := submit(t, c, client.TaskRequest{Command: "sleep 5; echo survived"})
	time.Sleep(time.Second)

	network := networkOf(t, victim)
	docker(t, "network", "disconnect", network, victim)
	vanished := time.Now()
	t.Cleanup(func() {
		// Compose's DNS name for the service is lost with the network.
		docker(t, "network", "connect", "--alias", "coordinator", network, victim)
		docker(t, "restart", "-t", "1", victim) // detects its new IP
		time.Sleep(3 * time.Second)
	})

	for {
		if time.Since(vanished) > 40*time.Second {
			t.Fatalf("no new leader 40s after the old one vanished (epoch still %d)", epoch)
		}
		time.Sleep(200 * time.Millisecond)
		if cl, err := c.Cluster(ctxTimeout(t, 5*time.Second)); err == nil && cl.Leader != nil && cl.Leader.Epoch > epoch {
			break
		}
	}
	t.Logf("new leader elected %v after the old one vanished", time.Since(vanished).Round(100*time.Millisecond))
	if task = waitTask(t, c, task.ID, time.Minute); task.Status != "COMPLETED" || task.Attempt != 1 {
		t.Fatalf("task %s at attempt %d, want its first attempt completed", task.Status, task.Attempt)
	}
}

// A worker that restarts in place keeps its identity but not its tasks.
func TestRestartedWorkersTaskIsRetriedSoon(t *testing.T) {
	needCompose(t, "it restarts a worker's container")
	c := newClient(t)
	marker := uniqueName("restart")
	task := submit(t, c, client.TaskRequest{
		Command:           `[ "$CONDUCTOR_ATTEMPT" = 2 ] || sleep 300; echo "` + marker + `"`,
		RetryDelaySeconds: 1, TimeoutSeconds: 600,
	})
	container := workerRunning(t, marker)
	docker(t, "kill", container)
	docker(t, "start", container)

	task = waitTask(t, c, task.ID, time.Minute)
	if task.Status != "COMPLETED" || task.Attempt != 2 {
		t.Fatalf("task %s at attempt %d, want COMPLETED by attempt 2", task.Status, task.Attempt)
	}
}

func TestPartitionedWorkerIsFenced(t *testing.T) {
	needCompose(t, "it disconnects a worker's Docker network")
	c := newClient(t)
	marker := uniqueName("partition")

	// The task reports which attempt produced its output.
	task := submit(t, c, client.TaskRequest{
		Command:           `sleep 40; echo "` + marker + ` attempt=$CONDUCTOR_ATTEMPT"`,
		RetryDelaySeconds: 1,
		TimeoutSeconds:    120,
	})
	container := workerRunning(t, marker)
	network := networkOf(t, container)

	// Cut the worker off. The coordinator stops hearing from it, declares it
	// dead and retries the task elsewhere as attempt 2. Meanwhile attempt 1
	// keeps running on the isolated worker.
	// Restart it at the end so it re-detects its IP, which reconnecting may
	// have changed. (Cleanups run last-registered first, so this runs after
	// the reconnect below.)
	t.Cleanup(func() {
		docker(t, "restart", "-t", "1", container)
		time.Sleep(3 * time.Second)
	})
	docker(t, "network", "disconnect", network, container)
	reconnected := false
	t.Cleanup(func() {
		if !reconnected {
			docker(t, "network", "connect", network, container)
		}
	})

	deadline := time.Now().Add(90 * time.Second)
	for {
		got, err := c.GetTask(ctxTimeout(t, 10*time.Second), task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Attempt >= 2 && got.Status == "STARTED" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the task was not retried after its worker was partitioned: %+v", got)
		}
		time.Sleep(time.Second)
	}

	// Heal the partition. The old worker has finished attempt 1 by now (or
	// soon will) and reports it; that report must be ignored.
	docker(t, "network", "connect", network, container)
	reconnected = true

	task = waitTask(t, c, task.ID, 3*time.Minute)
	if task.Status != "COMPLETED" || task.Attempt != 2 {
		t.Fatalf("task = %s at attempt %d, want COMPLETED by attempt 2", task.Status, task.Attempt)
	}
	if !strings.Contains(task.Output, "attempt=2") {
		t.Fatalf("output %q: the stale attempt's report was accepted", task.Output)
	}
}

// A webhook event that arrives while no coordinator is up is accepted, and
// its run starts once there is one.
func TestWebhookEventSurvivesTheCoordinatorsBeingDown(t *testing.T) {
	c := newClient(t)
	ctx := ctxTimeout(t, 3*time.Minute)
	name := uniqueName("hook")
	applyDefinition(t, c, fmt.Sprintf("name: %s\ninputs:\n  n: {required: true}\nsteps:\n  - {name: s, run: 'echo \"$INPUT_N\"'}\n", name))
	w, err := c.CreateWebhook(ctx, client.WebhookRequest{Name: name, Provider: "standard", Workflow: name,
		Input: map[string]any{"n": "${{ event.n }}"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.DeleteWebhook(ctxTimeout(t, 10*time.Second), name) })

	var e client.WebhookEvent
	t.Run("down", func(t *testing.T) { // they are back when this ends
		for _, id := range plat.instances(t, "coordinator") {
			plat.restoreLater(t, id)
			plat.kill(t, id)
		}
		var code int
		code, e = post(t, w, w.Secret, "msg-1", "", `{"n":41}`)
		if code != http.StatusAccepted || e.Status != "PENDING" {
			t.Fatalf("with no coordinator: %d %+v", code, e)
		}
	})
	done := settled(t, c, name, e.ID)
	if done.Status != "STARTED" {
		t.Fatalf("event: %+v", done)
	}
	if run := waitWorkflow(t, c, done.WorkflowID, time.Minute); run.Status != "COMPLETED" {
		t.Fatalf("run: %s %s", run.Status, run.ErrorMessage)
	}
}

// A worker that dies takes its sandboxes along. The program starts again once
// a worker is back.
func TestSandboxOfADeadWorker(t *testing.T) {
	needCompose(t, "it looks at containers")
	c := newClient(t)
	needSandbox(t, c)
	task := submit(t, c, client.TaskRequest{Type: "sandbox", RetryDelaySeconds: 1,
		Sandbox: &client.SandboxSpec{Code: "import time\nprint('started', flush=True)\ntime.sleep(8)\nprint('done')"}})
	sandboxes := func() []string {
		return strings.Fields(docker(t, "ps", "-q", "--filter", "label=conductor.task_id="+task.ID))
	}
	deadline := time.Now().Add(time.Minute)
	for len(sandboxes()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the program didn't start")
		}
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(time.Second)

	victim := strings.TrimSpace(compose(t, "ps", "-q", "container-worker"))
	docker(t, "kill", victim)
	killed := time.Now()
	for len(sandboxes()) > 0 {
		if time.Since(killed) > 20*time.Second {
			t.Fatal("the sandbox outlived its worker")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("the sandbox was gone %v after its worker", time.Since(killed).Round(100*time.Millisecond))
	docker(t, "start", victim)
	task = waitTask(t, c, task.ID, 3*time.Minute)
	if task.Status != "COMPLETED" || task.RetryCount != 1 || !strings.Contains(task.Output, "done") {
		t.Fatalf("task %s with %d retries: %s; want COMPLETED after 1", task.Status, task.RetryCount, task.ErrorMessage)
	}
}
