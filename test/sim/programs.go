package sim

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/worker"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/ChinmayNoob/conductor/test/stack"
)

// Programs in sandboxes, and an agent that writes them. Isolation can't be
// simulated. What can is whether the files of a program are those of the
// attempt that counts, and whether the next one starts with them, whatever
// happens to workers and leaders in between.
//
// Each program adds a mark of its own to a log. So the log a program leaves
// has to be the one it was to start with and its mark, and that goes for the
// whole chain: a step, the agent's programs, the step after it.

var coder = definition{name: "coder", steps: []step{
	{name: "make", program: "append log make;"},
	{name: "code", after: []string{"make"}, thinks: true, filesFrom: "make"},
	{name: "use", after: []string{"code"}, program: "append log use;\nshow log", filesFrom: "code"},
}}

func (s step) sandbox(m map[string]any) {
	box := map[string]any{}
	if s.filesFrom != "" {
		box["files_from"] = "${{ steps." + s.filesFrom + ".outputs.files }}"
	}
	m["retries"], m["retry_delay"], m["timeout"] = 3, "1s", "45s"
	if s.thinks {
		m["type"], m["agent"] = "agent", map[string]any{"prompt": "${{ inputs.who }}", "run_code": box}
		return
	}
	box["code"] = s.program
	m["sandbox"] = box
}

// executeProgram returns the sandbox of a worker.
func (w *World) executeProgram(p *process) worker.ProgramExecutor {
	return func(ctx context.Context, t *grpcapi.TaskRequest) (did *workflow.SandboxResult, files []*grpcapi.File, err error) {
		j := job{Do: "program", Ms: 200 + chance(w.seed, "program", t.TaskId).IntN(3000), Fail: 10, Hang: 2}
		var broken error
		err = w.work(ctx, p, t, j, func(attempt int) string {
			if did, files, broken = stack.RunProgram(ctx, t); broken != nil {
				return ""
			}
			if did.Ended() {
				files = append(slices.DeleteFunc(files, func(f *grpcapi.File) bool { return f.Path == "by" }),
					&grpcapi.File{Path: "by", Content: fmt.Appendf(nil, "%s/%d", t.TaskId, attempt)})
			}
			return did.Stdout + did.Stderr
		})
		if err == nil {
			err = broken
		}
		return did, files, err
	}
}

// think plays the model of an agent. What it does next depends only on who
// asks and how far they are, as a model's answer does on the conversation.
func (w *World) think(ctx context.Context, p *process, t *grpcapi.TaskRequest) (string, map[string]string, error) {
	var spec workflow.LLMSpec
	if err := json.Unmarshal(t.SpecJson, &spec); err != nil {
		return "", nil, err
	}
	who, turn, last := "", 0, ""
	for _, m := range spec.Messages {
		switch m.Role {
		case "user":
			who = m.Content
		case "assistant":
			turn++
		case "tool":
			last = m.Content
		}
	}
	reply := llm.Message{Role: "assistant"}
	switch turns := 1 + chance(w.seed, "turns", who).IntN(4); {
	case turn < turns:
		reply.ToolCalls = w.programs(who, turn)
	case turn == turns:
		reply.ToolCalls = []llm.ToolCall{callOf(fmt.Sprintf("t%02d-c1", turn), "show log")}
	default:
		reply.Content = "it says: " + last
	}
	if err := w.work(ctx, p, t, job{Do: "think", Ms: 400 + chance(w.seed, "think", who, turn).IntN(4000), Fail: 10, Hang: 2},
		func(int) string { return reply.Content }); err != nil {
		return "", nil, err
	}
	raw, err := json.Marshal(reply)
	return reply.Content, map[string]string{"message": string(raw)}, err
}

func callOf(id, code string) llm.ToolCall {
	args, _ := json.Marshal(map[string]string{"code": code})
	return llm.ToolCall{ID: id, Name: workflow.RunCodeTool, Arguments: string(args)}
}

// programs is what the model wants to run in a turn: now and then something
// that can't run, that fails, or that has to be stopped.
func (w *World) programs(who string, turn int) []llm.ToolCall {
	r := chance(w.seed, "calls", who, turn)
	var calls []llm.ToolCall
	for i := range 1 + r.IntN(3) {
		id := fmt.Sprintf("t%02d-c%d", turn, i+1)
		c := callOf(id, "append log "+id+";")
		switch r.IntN(8) {
		case 0:
			c = callOf(id, "append log "+id+";\nexit 2")
		case 1:
			c = callOf(id, "append log "+id+";\nstopped memory")
		case 2:
			if c.Arguments = "no JSON"; r.IntN(2) == 0 {
				c.Name = "no_such_tool"
			}
		}
		calls = append(calls, c)
	}
	return calls
}

// checkPrograms follows the files from program to program. It returns the
// tasks whose program ran, however that ended.
func (w *World) checkPrograms(broken func(rule, subject, format string, args ...any)) map[string]bool {
	type program struct {
		id, run, agent, call, from, code string
		log                              string
		ran, ended                       bool
	}
	programs := make(map[string]*program)
	agents := make(map[string][]*program) // in the order of the calls
	ran := make(map[string]bool)
	var all []*program
	for _, r := range w.query(`SELECT t.id::text, t.workflow_id::text, COALESCE(t.agent_run_id::text, ''), COALESCE(t.tool_call_id, ''),
		COALESCE(t.spec->>'files_from', ''), t.spec->>'code', t.status::text, t.attempt::text,
		COALESCE(r.attempt, 0)::text, COALESCE(r.result->>'stopped', ''), (SELECT count(*) FROM sandbox_files f WHERE f.task_id = t.id)::text,
		COALESCE((SELECT convert_from(content, 'UTF8') FROM sandbox_files f WHERE f.task_id = t.id AND path = 'log'), ''),
		COALESCE((SELECT convert_from(content, 'UTF8') FROM sandbox_files f WHERE f.task_id = t.id AND path = 'by'), '')
		FROM tasks t LEFT JOIN sandbox_runs r ON r.task_id = t.id WHERE t.type = 'sandbox' ORDER BY t.tool_call_id, t.id`) {
		p := &program{id: r[0], run: r[1], agent: r[2], call: r[3], from: r[4], code: r[5], log: r[11]}
		status, attempt, by, stopped, files := r[6], r[7], r[8], r[9], r[10]
		p.ran, p.ended = by != "0", by != "0" && stopped == ""
		programs[p.id], ran[p.id] = p, p.ran
		all = append(all, p)
		if p.agent != "" {
			agents[p.agent] = append(agents[p.agent], p)
		}
		switch {
		case status == "COMPLETED" && !p.ran:
			broken("program", p.id, "it completed, but nobody knows what its program did")
		case p.ran && by != attempt:
			broken("program", p.id, "attempt %s ended it, but the result is of attempt %s", attempt, by)
		case p.ran && (status == "QUEUED" || status == "STARTED"):
			broken("program", p.id, "it is %s, but there is a result", status)
		case p.ended && r[12] != p.id+"/"+attempt:
			broken("program", p.id, "attempt %s ended it, but the files are by %q", attempt, r[12])
		case !p.ended && files != "0":
			broken("program", p.id, "its program didn't end by itself, but it has %s files", files)
		}
	}

	for _, p := range all {
		if !p.ended {
			continue
		}
		want := ""
		if p.from != "" {
			before := programs[p.from]
			if before == nil || !before.ended {
				broken("program", p.id, "it began with the files of %s, which left none", p.from)
				continue
			}
			want = before.log
		}
		for _, line := range strings.Split(p.code, "\n") {
			if mark, ok := strings.CutPrefix(line, "append log "); ok {
				want += mark
			}
		}
		if p.log != want {
			broken("program", p.id, "it left the log %q, want %q", p.log, want)
		}
	}

	// An agent's program starts with what the last one before it left that
	// ended by itself.
	finals := make(map[string]string) // of the run
	for _, id := range sortedTasks(agents) {
		chain := agents[id]
		last := chain[0].from
		for _, p := range chain {
			if p.from != last {
				broken("workspace", p.run, "program %s of the agent began with the files of %s, not of %s", p.call, p.from, last)
			}
			if p.ended {
				last = p.id
			}
		}
		finals[chain[0].run] = last
	}
	for _, p := range all {
		if last, ok := finals[p.run]; ok && strings.Contains(p.code, "use;") && p.from != last {
			broken("workspace", p.run, "the step after the agent began with the files of %s, not of %s", p.from, last)
		}
	}
	for _, r := range w.query(`SELECT a.workflow_id::text, a.answer FROM agent_runs a WHERE a.status = 'COMPLETED' ORDER BY a.id`) {
		if log := programs[finals[r[0]]]; strings.Contains(r[1], "exit status 0") && (log == nil || !strings.Contains(r[1], log.log)) {
			broken("workspace", r[0], "the model was told %q in the end, which isn't what the log says", r[1])
		}
	}
	return ran
}
