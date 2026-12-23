package api_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/ChinmayNoob/conductor/test/stack"
)

func (f *fixture) sandbox(spec client.SandboxSpec) *client.Task {
	f.t.Helper()
	task, err := f.SubmitTask(f.ctx, client.TaskRequest{Type: "sandbox", Sandbox: &spec})
	f.must(err)
	task, err = f.WaitForTask(f.ctx, task.ID)
	f.must(err)
	return task
}

func TestSandboxResultAndFiles(t *testing.T) {
	f := start(t)
	page := "<script>alert(document.cookie)</script>"
	task := f.sandbox(client.SandboxSpec{Code: "say hello\nwrite out/päge.html " + page, Memory: "128m", Files: map[string]string{"in.txt": "x"}})
	if task.Status != "COMPLETED" || task.Output != "hello\n" || task.Outputs["stdout"] != "hello" || task.Outputs["files"] != task.ID {
		t.Fatalf("the task is %s with output %q and outputs %v", task.Status, task.Output, task.Outputs)
	}
	r := task.Sandbox
	if r == nil || r.ExitCode != 0 || r.Stopped != "" || r.Limits.MemoryBytes != 128<<20 || r.Limits.TimeoutSeconds != 60 || len(r.Files) != 2 {
		t.Fatalf("the program did %+v", r)
	}
	if task.TimeoutSeconds != 180 {
		t.Errorf("the task's timeout is %d s, want the program's and two minutes", task.TimeoutSeconds)
	}
	content, err := f.TaskFile(f.ctx, task.ID, "out/päge.html")
	f.must(err)
	if string(content) != page {
		t.Errorf("the file has %q", content)
	}

	// A browser must never take what a program left for a page of ours.
	req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.stack.URL+"/v1/tasks/"+task.ID+"/file?path="+url.QueryEscape("out/päge.html"), nil)
	f.must(err)
	req.Header.Set("Authorization", "Bearer "+f.stack.Key)
	resp, err := http.DefaultClient.Do(req)
	f.must(err)
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	for name, want := range map[string]string{
		"Content-Type": "application/octet-stream", "Content-Disposition": "attachment; filename*=utf-8''p%C3%A4ge.html",
		"X-Content-Type-Options": "nosniff", "Content-Security-Policy": "default-src 'none'; sandbox",
	} {
		if got := resp.Header.Get(name); got != want {
			t.Errorf("%s is %q, want %q", name, got, want)
		}
	}

	_, err = f.TaskFile(f.ctx, task.ID, "../in.txt")
	f.refused(err, http.StatusNotFound, "no such file")
	_, err = f.TaskFile(f.ctx, task.ID, "")
	f.refused(err, http.StatusBadRequest, "path is required")
	_, err = f.CreateNamespace(f.ctx, client.Namespace{Name: "other"})
	f.must(err)
	_, err = f.WithNamespace("other").TaskFile(f.ctx, task.ID, "in.txt")
	f.refused(err, http.StatusNotFound, "not found")

	list, err := f.ListTasks(f.ctx, client.TaskFilter{})
	f.must(err)
	if len(list) != 1 || list[0].Sandbox != nil {
		t.Errorf("the list has %+v", list)
	}
}

func TestProgramsThatFailAreNotRunAgain(t *testing.T) {
	f := start(t)
	for code, want := range map[string]struct{ err, stopped string }{
		"say so far\nexit 3": {"the program exited with status 3", ""},
		"stopped memory":     {"it used more than 256 MB of memory", "memory"},
		"stopped timeout":    {"stopped after 60 s", "timeout"},
	} {
		task := f.sandbox(client.SandboxSpec{Code: code})
		if task.Status != "FAILED" || task.Attempt != 1 || !strings.Contains(task.ErrorMessage, want.err) {
			t.Errorf("%q: the task is %s at attempt %d: %s", code, task.Status, task.Attempt, task.ErrorMessage)
		}
		if task.Sandbox == nil || task.Sandbox.Stopped != want.stopped {
			t.Errorf("%q: the program did %+v", code, task.Sandbox)
		}
	}
	_, err := f.SubmitTask(f.ctx, client.TaskRequest{Type: "sandbox", Sandbox: &client.SandboxSpec{Code: "x", Files: map[string]string{"../x": ""}}})
	f.refused(err, http.StatusBadRequest, "must not contain")
}

func TestFilesPassFromSandboxToSandbox(t *testing.T) {
	f := start(t)
	wf := f.run(`
name: relay
steps:
  - {name: make, sandbox: {code: "write data.txt one"}}
  - name: use
    depends_on: [make]
    sandbox: {code: "show data.txt\nshow more.txt", files_from: "${{ steps.make.outputs.files }}", files: {more.txt: "${{ steps.make.outputs.files }}"}}
`, nil)
	if wf.Status != "COMPLETED" {
		t.Fatalf("the run is %s: %s", wf.Status, wf.ErrorMessage)
	}
	make := wf.Steps[0].Outputs["files"]
	if got := wf.Steps[1].Outputs["stdout"]; got != "one\n"+make {
		t.Errorf("the second program saw %q", got)
	}

	// Files come only from a program of the same namespace that ended by itself.
	f.refusesFiles(f.Client, "00000000-0000-0000-0000-000000000001", "does not exist")
	f.refusesFiles(f.Client, f.sandbox(client.SandboxSpec{Code: "write a b\nstopped output"}).ID, "has not ended by itself")
	shell, err := f.SubmitTask(f.ctx, client.TaskRequest{Command: "ok"})
	f.must(err)
	f.refusesFiles(f.Client, shell.ID, "has not ended by itself")
	_, err = f.CreateNamespace(f.ctx, client.Namespace{Name: "other"})
	f.must(err)
	f.refusesFiles(f.WithNamespace("other"), make, "does not exist")
}

func (f *fixture) refusesFiles(c *client.Client, from, why string) {
	f.t.Helper()
	task, err := c.SubmitTask(f.ctx, client.TaskRequest{Type: "sandbox", Sandbox: &client.SandboxSpec{Code: "say hi", FilesFrom: from}})
	f.must(err)
	task, err = c.WaitForTask(f.ctx, task.ID)
	f.must(err)
	if task.Status != "FAILED" || task.Attempt != 1 || !strings.Contains(task.ErrorMessage, why) || task.Sandbox != nil {
		f.t.Errorf("files from %s: the task is %s at attempt %d: %s", from, task.Status, task.Attempt, task.ErrorMessage)
	}
}

// model plays a language model: turn after turn it asks for the given calls,
// then it answers.
func model(turns ...[]llm.ToolCall) func(context.Context, *grpcapi.TaskRequest) (string, map[string]string, error) {
	return func(ctx context.Context, task *grpcapi.TaskRequest) (string, map[string]string, error) {
		if task.Type != workflow.TypeLLM {
			return obey(ctx, task)
		}
		var spec workflow.LLMSpec
		if err := json.Unmarshal(task.SpecJson, &spec); err != nil {
			return "", nil, err
		}
		turn := 0
		for _, m := range spec.Messages {
			if m.Role == "assistant" {
				turn++
			}
		}
		reply := llm.Message{Role: "assistant", Content: "done"}
		if turn < len(turns) {
			reply = llm.Message{Role: "assistant", ToolCalls: turns[turn]}
		}
		raw, err := json.Marshal(reply)
		return reply.Content, map[string]string{"message": string(raw)}, err
	}
}

func runCode(id, code string) llm.ToolCall {
	args, _ := json.Marshal(map[string]string{"code": code})
	return llm.ToolCall{ID: id, Name: workflow.RunCodeTool, Arguments: string(args)}
}

func TestAgentRunsCode(t *testing.T) {
	t.Parallel()
	s := stack.Start(t, model(
		// Two programs of one turn run in order, on the same files.
		[]llm.ToolCall{runCode("a", "show start.txt\nwrite log one"), runCode("b", "append log ,two\nshow log")},
		// Nothing here can run: the model is told, and goes on at once.
		[]llm.ToolCall{{ID: "c", Name: "run_code", Arguments: "print(1)"}, {ID: "d", Name: "run_code", Arguments: `{"code":"x","language":"cobol"}`}},
		// A program that fails keeps its files, one that is stopped doesn't.
		[]llm.ToolCall{runCode("e", "append log ,three\nsay oops\nexit 2")},
		[]llm.ToolCall{runCode("f", "append log ,four\nstopped memory")},
		[]llm.ToolCall{runCode("g", "show log")},
	))
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	f := &fixture{Client: client.New(s.URL, s.Key), t: t, ctx: ctx, stack: s}
	began := time.Now()
	wf := f.run(`
name: coder
steps:
  - {name: secret, run: ok}
  - {name: think, depends_on: [secret], env: {TOKEN: hush}, agent: {prompt: go, run_code: {memory: 64m, files: {start.txt: begin}}}}
  - {name: use, depends_on: [think], sandbox: {code: show log, files_from: "${{ steps.think.outputs.files }}"}}
`, nil)
	if wf.Status != "COMPLETED" {
		t.Fatalf("the run is %s: %s", wf.Status, wf.ErrorMessage)
	}
	if got := wf.Steps[2].Outputs["stdout"]; got != "one,two,three" {
		t.Errorf("the step after the agent saw %q", got)
	}
	if took := time.Since(began); took > 12*time.Second {
		t.Errorf("it took %v: a turn waited for the sweep", took)
	}

	run, err := f.GetAgentRun(ctx, wf.Steps[1].AgentRunID)
	f.must(err)
	var messages []llm.Message
	f.must(json.Unmarshal(run.Messages, &messages))
	said := make(map[string]string)
	for _, m := range messages {
		if m.Role == "tool" {
			said[m.ToolCallID] = m.Content
		}
	}
	for id, want := range map[string][]string{
		"a": {"exit status 0", "files: log (3 bytes), start.txt (5 bytes)", "output:\nbegin"},
		"b": {"exit status 0", "output:\none,two"},
		"c": {"error: the arguments must be a JSON object"},
		"d": {"error: sandbox.language must be python or shell"},
		"e": {"exit status 2", "oops"},
		"f": {"stopped: it used too much memory", "the files are as they were before it"},
		"g": {"exit status 0", "output:\none,two,three\n"},
	} {
		for _, part := range want {
			if !strings.Contains(said[id], part) {
				t.Errorf("of call %s the model was told %q, want %q", id, said[id], part)
			}
		}
	}

	// A program gets nothing but its code and files.
	tasks, err := f.ListTasks(ctx, client.TaskFilter{WorkflowID: wf.ID, Limit: 100})
	f.must(err)
	programs := 0
	for _, task := range tasks {
		if task.Type == "sandbox" {
			programs++
			if strings.Contains(string(task.Spec), "hush") {
				t.Errorf("a program was given the step's environment: %s", task.Spec)
			}
		}
	}
	if programs != 6 {
		t.Errorf("%d programs ran, want 6", programs)
	}
}
