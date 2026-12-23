//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// needSandbox skips a test without a worker that runs sandboxes: in Compose
// the profile containers has one, on Kubernetes there is none.
func needSandbox(t *testing.T, c *client.Client) {
	t.Helper()
	ws, err := c.ListWorkers(ctxTimeout(t, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range ws {
		if w.Status == "healthy" && w.Labels["type.sandbox"] == "true" {
			return
		}
	}
	t.Skip("no worker runs sandboxes")
}

// example applies a bundled workflow under a name of its own, and returns that
// and the input that makes the mock model play its part.
func example(t *testing.T, c *client.Client, name string) (string, json.RawMessage) {
	t.Helper()
	dir := filepath.Join(repoRoot(t), "examples", "workflows")
	def, err := os.ReadFile(filepath.Join(dir, name+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	input, err := os.ReadFile(filepath.Join(dir, name+".mock.json"))
	if err != nil {
		t.Fatal(err)
	}
	unique := uniqueName(name)
	applyDefinition(t, c, strings.Replace(string(def), "\nname: "+name+"\n", "\nname: "+unique+"\n", 1))
	return unique, input
}

func TestSandboxedProgram(t *testing.T) {
	c := newClient(t)
	needSandbox(t, c)
	secret := uniqueName("host")
	good := submit(t, c, client.TaskRequest{Type: "sandbox", Env: map[string]string{"WHO": secret}, Sandbox: &client.SandboxSpec{
		Files: map[string]string{"in.txt": "abc"},
		Code: `import os, socket
print(sorted(k for k in os.environ if "CONDUCTOR" in k or "KEY" in k), os.environ["WHO"], os.getuid())
open("out.txt", "w").write(open("in.txt").read().upper())
try:
    socket.create_connection(("api", 8081), 2)
    print("REACHED THE API")
except OSError as e:
    print("no network")`}})
	good = waitTask(t, c, good.ID, 3*time.Minute)
	if good.Status != "COMPLETED" || !strings.Contains(good.Output, "['CONDUCTOR_OUTPUT'] "+secret+" 65534\nno network") {
		t.Fatalf("task %s: %s, output %q", good.Status, good.ErrorMessage, good.Output)
	}
	content, err := c.TaskFile(ctxTimeout(t, 10*time.Second), good.ID, "out.txt")
	if err != nil || string(content) != "ABC" {
		t.Errorf("out.txt is %q (%v), want ABC", content, err)
	}

	loop := submit(t, c, client.TaskRequest{Type: "sandbox",
		Sandbox: &client.SandboxSpec{Code: "while True: pass", Timeout: "2s"}})
	loop = waitTask(t, c, loop.ID, time.Minute)
	if loop.Status != "FAILED" || loop.Attempt != 1 || loop.Sandbox == nil || loop.Sandbox.Stopped != "timeout" {
		t.Errorf("an endless program: %s at attempt %d, %+v; want it stopped once", loop.Status, loop.Attempt, loop.Sandbox)
	}
}

// The agent's first program fails. It reads the error, corrects the program,
// and a later step has the file that this one left.
func TestAgentWritesAndFixesCode(t *testing.T) {
	needMockLLM(t)
	c := newClient(t)
	needSandbox(t, c)
	name, input := example(t, c, "code_agent")
	wf := waitWorkflow(t, c, startWorkflow(t, c, name, input).ID, 3*time.Minute)
	if wf.Status != "COMPLETED" {
		t.Fatalf("workflow %s: %s", wf.Status, wf.ErrorMessage)
	}
	if got := wf.Step("report").Outputs["stdout"]; !strings.HasPrefix(got, "# Sales by city\n\n- Oslo: 1595\n") {
		t.Errorf("the report is %q", got)
	}
	run, err := c.GetAgentRun(ctxTimeout(t, 10*time.Second), wf.Step("analyse").AgentRunID)
	if err != nil {
		t.Fatal(err)
	}
	var programs []string
	for _, call := range run.Tasks {
		if call.Role == "tool" {
			programs = append(programs, call.Status)
		}
	}
	if strings.Join(programs, " ") != "FAILED COMPLETED" || !strings.Contains(string(run.Messages), "invalid literal for int() with base 10: '1,200'") {
		t.Errorf("programs %v, conversation %s", programs, run.Messages)
	}
}

// A person sees the whole program before it runs.
func TestReviewedCode(t *testing.T) {
	needMockLLM(t)
	c := newClient(t)
	needSandbox(t, c)
	name, input := example(t, c, "reviewed_code")
	id := startWorkflow(t, c, name, input).ID
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for asked := false; !asked; {
		list, err := c.ListApprovals(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range list {
			if a.WorkflowID == id {
				asked = true
				if !strings.Contains(a.Message, "\n    if all(n % p for p in found):\n") {
					t.Errorf("the question is %q, without the program", a.Message)
				}
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	if _, err := c.ApproveStep(ctx, id, "review", "looks fine"); err != nil {
		t.Fatal(err)
	}
	wf := waitWorkflow(t, c, id, 2*time.Minute)
	if got := wf.Step("run").Outputs["stdout"]; wf.Status != "COMPLETED" || !strings.HasSuffix(got, " 61 67 71") {
		t.Errorf("workflow %s: %s, the program printed %q", wf.Status, wf.ErrorMessage, got)
	}
}
