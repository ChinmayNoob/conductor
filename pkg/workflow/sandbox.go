package workflow

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/google/uuid"
)

// TypeSandbox runs code nobody has reviewed, in a container that is given
// nothing: no network, no secrets, no way to write but a small scratch disk.
const TypeSandbox = "sandbox"

// SandboxSpec is a program and what it may use. Code is either written in the
// definition or one whole ${{ }} expression, such as a model's answer; values
// for it belong in Files or the step's env, which may use expressions.
//
// The program starts in /work, where its files are, and what it leaves there
// is kept with the task. It sees the env given here and nothing else: not the
// run's inputs, and nothing of the worker's.
type SandboxSpec struct {
	Language string `yaml:"language,omitempty" json:"language,omitempty"` // python (default) or shell
	Code     string `yaml:"code,omitempty" json:"code,omitempty"`
	// Files are put in /work, by path. FilesFrom is the ID of a sandbox task
	// whose files are put there first: a sandbox step's "files" output.
	Files     map[string]string `yaml:"files,omitempty" json:"files,omitempty"`
	FilesFrom string            `yaml:"files_from,omitempty" json:"files_from,omitempty"`
	Image     string            `yaml:"image,omitempty" json:"image,omitempty"` // default CONDUCTOR_SANDBOX_IMAGE

	// Limits. The program is killed when it goes over one.
	Memory    string   `yaml:"memory,omitempty" json:"memory,omitempty"`         // default 256m, at least 64m
	CPUs      float64  `yaml:"cpus,omitempty" json:"cpus,omitempty"`             // default 1
	Processes int      `yaml:"processes,omitempty" json:"processes,omitempty"`   // default 64, threads included
	Disk      string   `yaml:"disk,omitempty" json:"disk,omitempty"`             // in /work and in /tmp: held in memory, at most a quarter of it (the default)
	MaxOutput string   `yaml:"max_output,omitempty" json:"max_output,omitempty"` // default 256k, stdout and stderr together
	Timeout   Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`       // default 1m, for the program alone

	// GVisor runs it on gVisor's own kernel instead of the host's. Workers
	// without it refuse.
	GVisor bool `yaml:"gvisor,omitempty" json:"gvisor,omitempty"`
}

// SandboxLimits are the limits a sandbox runs with, defaults filled in.
type SandboxLimits struct {
	MemoryBytes    int64   `json:"memory_bytes"`
	CPUs           float64 `json:"cpus"`
	Processes      int     `json:"processes"`
	DiskBytes      int64   `json:"disk_bytes"`
	OutputBytes    int64   `json:"output_bytes"`
	TimeoutSeconds int     `json:"timeout_seconds"`
}

// SandboxResult is what became of a sandboxed program. All text in it comes
// from the program, so treat it as hostile.
type SandboxResult struct {
	ExitCode int            `json:"exit_code"`
	Stopped  string         `json:"stopped,omitempty"` // why it was killed: timeout, memory or output
	Stdout   string         `json:"stdout,omitempty"`  // the beginning and the end, when it is long
	Stderr   string         `json:"stderr,omitempty"`
	Files    []SandboxFile  `json:"files,omitempty"`
	NotKept  []SandboxLeft  `json:"not_kept,omitempty"` // left in /work, but not taken over
	Limits   *SandboxLimits `json:"limits,omitempty"`
	Runtime  string         `json:"runtime,omitempty"` // runc, or runsc for gVisor
	Millis   int64          `json:"duration_ms"`       // of the program alone
}

// SandboxFile is a file the program left, kept with its task.
type SandboxFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

// SandboxLeft is something in /work that was not kept.
type SandboxLeft struct {
	Path string `json:"path"`
	Why  string `json:"why"`
}

// Reasons a sandboxed program was killed.
const (
	StoppedTimeout = "timeout"
	StoppedMemory  = "memory"
	StoppedOutput  = "output"
)

// Ended reports whether the program ended by itself, so that the files it left
// are whole.
func (r *SandboxResult) Ended() bool { return r != nil && r.Stopped == "" }

// What a sandbox may be given and may leave behind.
const (
	MaxSandboxCode      = 256 << 10
	MaxSandboxFiles     = 100
	MaxSandboxFileBytes = 2 << 20 // all files together
	maxSandboxPath      = 200

	sandboxOutput  = 256 << 10
	sandboxTimeout = time.Minute
	// SandboxOverhead is added to the program's time for the task's own
	// timeout, which includes pulling the image.
	SandboxOverhead = 2 * time.Minute
)

// SandboxLanguages are the languages a program may be in.
var SandboxLanguages = []string{"python", "shell"}

// An image reference as Docker takes it: it ends up in the path of a request.
var imageRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}$`)

// Limits fills in the defaults and checks the values.
func (s *SandboxSpec) Limits() (SandboxLimits, error) {
	l := SandboxLimits{MemoryBytes: 256 << 20, CPUs: 1, Processes: 64, OutputBytes: sandboxOutput}
	var errs []error
	size := func(name, value string, to *int64, least, most int64) {
		if value == "" {
			return
		}
		n, err := ParseSize(value)
		if err != nil || n < least || most > 0 && n > most {
			allowed := "at least " + sizeText(least)
			if most > 0 {
				allowed = "from " + sizeText(least) + " to " + sizeText(most)
			}
			errs = append(errs, fmt.Errorf("sandbox.%s %q must be a size such as 256m, %s", name, value, allowed))
			return
		}
		*to = n
	}
	size("memory", s.Memory, &l.MemoryBytes, 64<<20, 0)
	// The disk is held in memory. A program that fills it must leave enough to
	// clean up after it.
	l.DiskBytes = l.MemoryBytes / 4
	size("disk", s.Disk, &l.DiskBytes, 1<<20, l.MemoryBytes/4)
	size("max_output", s.MaxOutput, &l.OutputBytes, 1<<10, 1<<20)
	if s.CPUs < 0 || s.CPUs != 0 && s.CPUs < 0.01 || s.CPUs > 1024 || math.IsNaN(s.CPUs) {
		errs = append(errs, errors.New("sandbox.cpus must be a number such as 0.5 or 2"))
	} else if s.CPUs > 0 {
		l.CPUs = s.CPUs
	}
	if s.Processes != 0 && (s.Processes < 8 || s.Processes > 4096) {
		errs = append(errs, errors.New("sandbox.processes must be from 8 to 4096"))
	} else if s.Processes > 0 {
		l.Processes = s.Processes
	}
	timeout := time.Duration(s.Timeout)
	if timeout < 0 || timeout > time.Hour {
		errs = append(errs, errors.New("sandbox.timeout must be at most 1h"))
	} else if timeout == 0 {
		timeout = sandboxTimeout
	}
	l.TimeoutSeconds = int(math.Ceil(timeout.Seconds()))
	return l, errors.Join(errs...)
}

// TaskTimeout is the timeout of the task around the program, unless one is
// given.
func (s *SandboxSpec) TaskTimeout() time.Duration {
	l, _ := s.Limits()
	return time.Duration(l.TimeoutSeconds)*time.Second + SandboxOverhead
}

// ValidateSandbox checks a sandbox spec, but not its expressions.
func ValidateSandbox(s *SandboxSpec) error {
	errs := []error{s.validateSettings()}
	if strings.TrimSpace(s.Code) == "" {
		errs = append(errs, errors.New("sandbox.code is required"))
	}
	if len(s.Code) > MaxSandboxCode {
		errs = append(errs, fmt.Errorf("sandbox.code is longer than %s", sizeText(MaxSandboxCode)))
	}
	return errors.Join(errs...)
}

// validateSettings checks everything but the code.
func (s *SandboxSpec) validateSettings() error {
	var errs []error
	if s.Language != "" && !slices.Contains(SandboxLanguages, s.Language) {
		errs = append(errs, fmt.Errorf("sandbox.language must be %s, not %q", strings.Join(SandboxLanguages, " or "), s.Language))
	}
	if s.Image != "" && (!imageRe.MatchString(s.Image) || strings.Contains(s.Image, "..")) {
		errs = append(errs, fmt.Errorf("sandbox.image %q is not an image name", s.Image))
	}
	if _, err := s.Limits(); err != nil {
		errs = append(errs, err)
	}
	if s.FilesFrom != "" && !strings.Contains(s.FilesFrom, "${{") {
		if _, err := uuid.Parse(s.FilesFrom); err != nil {
			errs = append(errs, fmt.Errorf("sandbox.files_from must be the ID of a sandbox task, not %q", s.FilesFrom))
		}
	}
	total := 0
	for _, path := range slices.Sorted(maps.Keys(s.Files)) {
		if err := CheckFilePath(path); err != nil {
			errs = append(errs, fmt.Errorf("sandbox.files: %w", err))
		}
		total += len(s.Files[path])
	}
	if len(s.Files) > MaxSandboxFiles || total > MaxSandboxFileBytes {
		errs = append(errs, fmt.Errorf("sandbox.files may be at most %d files of %s together", MaxSandboxFiles, sizeText(MaxSandboxFileBytes)))
	}
	return errors.Join(errs...)
}

// onlyExpression reports whether s is one ${{ }} expression and nothing else.
func onlyExpression(s string) bool {
	s = strings.TrimSpace(s)
	at := exprRe.FindStringIndex(s)
	return at != nil && at[0] == 0 && at[1] == len(s)
}

// validateSandboxStep checks what holds in definitions only: an expression
// among code would put a value where it is read as code.
func validateSandboxStep(s *SandboxSpec) error {
	err := ValidateSandbox(s)
	if strings.Contains(s.Code, "${{") && !onlyExpression(s.Code) {
		err = errors.Join(err, errors.New("sandbox.code cannot contain ${{ }} expressions, unless it is a single one; "+
			"pass values in 'env' or 'sandbox.files', so they can never be interpreted as code"))
	}
	if strings.Contains(s.FilesFrom, "${{") && !onlyExpression(s.FilesFrom) {
		err = errors.Join(err, errors.New("sandbox.files_from must be a single expression, such as ${{ steps.NAME.outputs.files }}"))
	}
	return err
}

func (c Context) resolveSandbox(s SandboxSpec) (*SandboxSpec, error) {
	var err error
	if s.Code, err = c.Resolve(s.Code); err != nil {
		return nil, fmt.Errorf("sandbox.code: %w", err)
	}
	if s.FilesFrom, err = c.Resolve(s.FilesFrom); err != nil {
		return nil, fmt.Errorf("sandbox.files_from: %w", err)
	}
	s.FilesFrom = strings.TrimSpace(s.FilesFrom)
	s.Files = maps.Clone(s.Files)
	for path, content := range s.Files {
		if s.Files[path], err = c.Resolve(content); err != nil {
			return nil, fmt.Errorf("sandbox.files.%s: %w", path, err)
		}
	}
	// Values can make it too long, or be something else than was expected.
	return &s, ValidateSandbox(&s)
}

// SandboxSummary is a one-line description of a sandbox task, for lists.
func SandboxSummary(s *SandboxSpec) string {
	language := s.Language
	if language == "" {
		language = SandboxLanguages[0]
	}
	return "sandbox " + language + ": " + text.Truncate(strings.Join(strings.Fields(s.Code), " "), 80, "…")
}

// CheckFilePath accepts the path of a file in a sandbox's /work: relative,
// inside of it, and harmless wherever it is shown or written to.
func CheckFilePath(p string) error {
	bad := func(why string) error { return fmt.Errorf("the path %q %s", text.Truncate(p, 80, "…"), why) }
	switch {
	case p == "":
		return errors.New("a path is empty")
	case len(p) > maxSandboxPath:
		return bad("is too long")
	case !utf8.ValidString(p):
		return bad("is not UTF-8")
	case strings.ContainsAny(p, `\:`): // separators on Windows
		return bad(`contains '\' or ':'`)
	}
	for _, r := range p {
		if !unicode.IsPrint(r) { // control, bidirectional and other invisible characters
			return bad("contains characters that can't be shown")
		}
	}
	for _, part := range strings.Split(p, "/") {
		switch part {
		case "":
			return bad("has an empty part")
		case ".", "..":
			return bad("must not contain '.' or '..'")
		}
		if strings.HasSuffix(part, " ") || strings.HasPrefix(part, " ") {
			return bad("has a name that begins or ends with a space")
		}
	}
	return nil
}

// ParseSize parses sizes like "512", "256k", "256m" or "1g".
func ParseSize(s string) (int64, error) {
	num, shift := s, 0
	if s != "" {
		switch s[len(s)-1] {
		case 'k', 'K':
			shift = 10
		case 'm', 'M':
			shift = 20
		case 'g', 'G':
			shift = 30
		}
	}
	if shift > 0 {
		num = s[:len(s)-1]
	}
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64>>shift {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return n << shift, nil
}

func sizeText(n int64) string {
	switch {
	case n >= 1<<20 && n%(1<<20) == 0:
		return fmt.Sprintf("%dm", n>>20)
	case n >= 1<<10 && n%(1<<10) == 0:
		return fmt.Sprintf("%dk", n>>10)
	}
	return strconv.FormatInt(n, 10)
}

// RunCodeTool is the name under which a model knows an agent's sandbox.
const RunCodeTool = "run_code"

// validateRunCode checks an agent's sandbox. What it runs is up to the model,
// and nothing the definition sets.
func validateRunCode(s *SandboxSpec) error {
	err := s.validateSettings()
	if s.Code != "" {
		err = errors.Join(err, errors.New("the model writes the code; set only what it runs with"))
	}
	if strings.Contains(s.FilesFrom, "${{") && !onlyExpression(s.FilesFrom) {
		err = errors.Join(err, errors.New("files_from must be a single expression, such as ${{ steps.NAME.outputs.files }}"))
	}
	return err
}

func (c Context) resolveRunCode(s SandboxSpec) (*SandboxSpec, error) {
	s.Code = " " // nothing to resolve yet
	r, err := c.resolveSandbox(s)
	if r != nil {
		r.Code = ""
		err = r.validateSettings()
	}
	return r, err
}
