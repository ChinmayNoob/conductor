package workflow

import (
	"strings"
	"testing"
	"time"
)

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"0": 0, "512": 512, "4k": 4096, "256m": 256 << 20, "1g": 1 << 30, "1G": 1 << 30} {
		if got, err := ParseSize(in); err != nil || got != want {
			t.Errorf("ParseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "lots", "m", "-1", "-1m", "1.5g", "9223372036854775807k", "1mb"} {
		if got, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q) = %d, want an error", in, got)
		}
	}
}

func TestCheckFilePath(t *testing.T) {
	for _, p := range []string{"a", "a.txt", "dir/b.txt", ".hidden", "a b", "ünï/côdé.py", "..a", "a..", "...", "日本.txt"} {
		if err := CheckFilePath(p); err != nil {
			t.Errorf("%q was refused: %v", p, err)
		}
	}
	for _, p := range []string{
		"", "/etc/passwd", "../a", "a/../b", "a/..", "..", ".", "./a", "a//b", "a/", `a\b`, `..\a`, "C:/a", "a:b",
		"a\x00b", "a\nb", "\x1b[2J", "a\x7f", "a\u202eb", "a\u200bb", "\u2028", "a\xffb", " a", "a ", "a /b", strings.Repeat("a", 201),
	} {
		if err := CheckFilePath(p); err == nil {
			t.Errorf("%q was accepted", p)
		}
	}
}

func sandboxStep(settings string) string {
	return "name: s\ninputs: {n: {required: true}}\nsteps:\n  - name: ask\n    llm: {prompt: hi}\n  - name: go\n    depends_on: [ask]\n" + settings
}

func TestSandboxStep(t *testing.T) {
	d, err := Parse([]byte(sandboxStep(`    sandbox:
      code: ${{ steps.ask.outputs.code }}
      files: {in/n.txt: "n is ${{ inputs.n }}"}
    env: {N: "${{ inputs.n }}"}
`)))
	if err != nil {
		t.Fatal(err)
	}
	c := Context{WorkflowID: "w", Inputs: map[string]string{"n": "7"}, Outputs: map[string]map[string]string{"ask": {"code": "print(${{ inputs.n }})"}}}
	spec, err := d.StepTask("go", c)
	if err != nil {
		t.Fatal(err)
	}
	if spec.Type != TypeSandbox || spec.Sandbox.Files["in/n.txt"] != "n is 7" {
		t.Errorf("got %+v", spec.Sandbox)
	}
	if spec.Sandbox.Code != "print(${{ inputs.n }})" {
		t.Errorf("a value was read as an expression: %q", spec.Sandbox.Code)
	}
	// It is told nothing it wasn't given.
	if len(spec.Env) != 1 || spec.Env["N"] != "7" {
		t.Errorf("env = %v, want only N", spec.Env)
	}
	if want := 3 * time.Minute; spec.Timeout != want {
		t.Errorf("timeout = %v, want %v", spec.Timeout, want)
	}

	// Whatever a step hands over is checked like the definition itself.
	for _, code := range []string{"", "  ", strings.Repeat("x", MaxSandboxCode+1)} {
		c.Outputs["ask"]["code"] = code
		if _, err := d.StepTask("go", c); err == nil {
			t.Errorf("code of %d bytes was accepted", len(code))
		}
	}
}

func TestSandboxMistakes(t *testing.T) {
	for name, tt := range map[string]struct{ settings, want string }{
		"no code":        {"    sandbox: {language: python}\n", "sandbox.code is required"},
		"value in code":  {"    sandbox: {code: 'print(${{ inputs.n }})'}\n", "cannot contain ${{ }} expressions"},
		"unknown step":   {"    sandbox: {code: '${{ steps.nope.outputs.x }}'}\n", "unknown step"},
		"unknown field":  {"    sandbox: {code: x, network: bridge}\n", "field network not found"},
		"language":       {"    sandbox: {code: x, language: perl}\n", "must be python or shell"},
		"path":           {"    sandbox: {code: x, files: {../a: x}}\n", "must not contain"},
		"image":          {"    sandbox: {code: x, image: '../../info?'}\n", "not an image name"},
		"image up":       {"    sandbox: {code: x, image: 'a/../../info'}\n", "not an image name"},
		"memory":         {"    sandbox: {code: x, memory: 1m}\n", "at least 64m"},
		"disk":           {"    sandbox: {code: x, disk: 100m}\n", "from 1m to 64m"},
		"output":         {"    sandbox: {code: x, max_output: 1g}\n", "from 1k to 1m"},
		"processes":      {"    sandbox: {code: x, processes: 1}\n", "from 8 to 4096"},
		"cpus":           {"    sandbox: {code: x, cpus: -1}\n", "sandbox.cpus"},
		"timeout":        {"    sandbox: {code: x, timeout: 2h}\n", "at most 1h"},
		"files_from":     {"    sandbox: {code: x, files_from: go}\n", "ID of a sandbox task"},
		"files_from mix": {"    sandbox: {code: x, files_from: 'a${{ steps.ask.outputs.files }}'}\n", "single expression"},
		"two types":      {"    sandbox: {code: x}\n    run: ls\n    type: sandbox\n", "sandbox steps cannot have 'run'"},
		"agent's code":   {"    agent: {prompt: x, run_code: {code: x}}\n", "the model writes the code"},
		"agent's limits": {"    agent: {prompt: x, run_code: {memory: 1m}}\n", "at least 64m"},
		"agent's tools":  {"    agent: {prompt: x, run_code: {}, tools: [{name: run_code, run: ls}]}\n", "already named"},
	} {
		if _, err := Parse([]byte(sandboxStep(tt.settings))); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: got %v, want %q", name, err, tt.want)
		}
	}
}

func TestRunCodeIsGivenFiles(t *testing.T) {
	d, err := Parse([]byte(sandboxStep("    agent: {prompt: x, run_code: {files: {a: '${{ inputs.n }}'}}}\n")))
	if err != nil {
		t.Fatal(err)
	}
	spec, err := d.StepTask("go", Context{Inputs: map[string]string{"n": "7"}})
	if err != nil {
		t.Fatal(err)
	}
	if spec.Agent.RunCode.Files["a"] != "7" || spec.Agent.RunCode.Code != "" {
		t.Errorf("got %+v", spec.Agent.RunCode)
	}
	if d.Steps[1].Agent.RunCode.Files["a"] == "7" {
		t.Error("the definition itself was changed")
	}
}

func TestSandboxLimits(t *testing.T) {
	l, err := (&SandboxSpec{}).Limits()
	want := SandboxLimits{MemoryBytes: 256 << 20, CPUs: 1, Processes: 64, DiskBytes: 64 << 20, OutputBytes: 256 << 10, TimeoutSeconds: 60}
	if err != nil || l != want {
		t.Errorf("defaults = %+v, %v; want %+v", l, err, want)
	}
	l, err = (&SandboxSpec{Memory: "64m", CPUs: 0.5, Processes: 8, MaxOutput: "1k", Timeout: Duration(1500 * time.Millisecond)}).Limits()
	want = SandboxLimits{MemoryBytes: 64 << 20, CPUs: 0.5, Processes: 8, DiskBytes: 16 << 20, OutputBytes: 1 << 10, TimeoutSeconds: 2}
	if err != nil || l != want {
		t.Errorf("limits = %+v, %v; want %+v", l, err, want)
	}
}
