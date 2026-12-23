package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// programFlags are the flags for a program to run in a sandbox.
type programFlags struct {
	code, language, filesFrom, disk, maxOutput string

	files     fileList
	processes int
	timeLimit time.Duration
	gvisor    bool
}

func sandboxFlags(fs *flag.FlagSet) *programFlags {
	p := &programFlags{}
	fs.StringVar(&p.code, "code", "", "sandbox: the `file` with the program, or - for stdin")
	fs.StringVar(&p.language, "language", "", "sandbox: python or shell (default: by the file's name, else python)")
	fs.Var(&p.files, "file", "sandbox: a text `file` for the program, or path=file to give it another path (repeatable)")
	fs.StringVar(&p.filesFrom, "files-from", "", "sandbox: start with the files that this sandbox task left")
	fs.IntVar(&p.processes, "processes", 0, "sandbox: processes and threads at once (default 64)")
	fs.StringVar(&p.disk, "disk", "", "sandbox: size of its files, at most a quarter of the memory (the default)")
	fs.StringVar(&p.maxOutput, "max-output", "", "sandbox: what it may print, e.g. 64k (default 256k)")
	fs.DurationVar(&p.timeLimit, "time-limit", 0, "sandbox: how long the program may run, e.g. 30s (default 1m)")
	fs.BoolVar(&p.gvisor, "gvisor", false, "sandbox: run it on gVisor, or not at all")
	return p
}

type fileList []string

func (l *fileList) String() string     { return "" }
func (l *fileList) Set(s string) error { *l = append(*l, s); return nil }

func (p *programFlags) spec(image, cpu, memory string) (*client.SandboxSpec, error) {
	s := &client.SandboxSpec{Language: p.language, FilesFrom: p.filesFrom, Image: image, Memory: memory,
		Processes: p.processes, Disk: p.disk, MaxOutput: p.maxOutput, GVisor: p.gvisor}
	var err error
	if s.Code, err = readText(p.code); err != nil {
		return nil, err
	}
	if s.Language == "" && strings.HasSuffix(p.code, ".sh") {
		s.Language = "shell"
	}
	if cpu != "" {
		if s.CPUs, err = strconv.ParseFloat(cpu, 64); err != nil {
			return nil, fmt.Errorf("-cpu %q must be a number of CPUs, such as 0.5", cpu)
		}
	}
	if p.timeLimit != 0 {
		s.Timeout = p.timeLimit.String()
	}
	for _, f := range p.files {
		as, from, ok := strings.Cut(f, "=")
		if !ok {
			as, from = filepath.Base(f), f
		}
		if s.Files == nil {
			s.Files = make(map[string]string)
		}
		if s.Files[as], err = readText(from); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// readText reads a file that is to travel as JSON, which can't hold bytes
// that are no text.
func readText(name string) (string, error) {
	var raw []byte
	var err error
	if name == "-" {
		raw, err = io.ReadAll(os.Stdin)
	} else {
		raw, err = os.ReadFile(name)
	}
	if err != nil {
		return "", err
	}
	if !utf8.Valid(raw) {
		return "", fmt.Errorf("%s is not a text file (UTF-8); only text can be given to a sandbox", name)
	}
	return string(raw), nil
}

func printSandbox(t *client.Task) {
	r := t.Sandbox
	ended := fmt.Sprintf("exit status %d", r.ExitCode)
	if r.Stopped != "" {
		ended = "stopped: " + map[string]string{"timeout": "it ran too long", "memory": "it used too much memory", "output": "it printed too much"}[r.Stopped]
	}
	l := r.Limits
	printf("Program:  %s after %s on %s\n", ended, time.Duration(r.DurationMS)*time.Millisecond, r.Runtime)
	printf("Limits:   %d s, %d MB memory, %g CPUs, %d processes, %d MB disk, %d KB output, no network\n",
		l.TimeoutSeconds, l.MemoryBytes>>20, l.CPUs, l.Processes, l.DiskBytes>>20, l.OutputBytes>>10)
	for _, f := range r.Files {
		printf("File:     %s (%d bytes)\n", f.Path, f.Size)
	}
	for _, f := range r.NotKept {
		printf("Not kept: %s: %s\n", f.Path, f.Why)
	}
}

func (a *cli) taskFile(ctx context.Context, args []string) error {
	pos, _, err := positional(args, 2, "task file <id> <path>")
	if err != nil {
		return err
	}
	content, err := a.c.TaskFile(ctx, pos[0], pos[1])
	if err != nil {
		return err
	}
	_, err = rawUnlessTerminal().Write(content)
	return err
}

func (a *cli) taskFiles(ctx context.Context, args []string) error {
	pos, rest, err := positional(args, 1, "task files <id> [-d DIR]")
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("task files", flag.ExitOnError)
	dir := fs.String("d", "", "save them to this directory, which must be new or empty")
	_ = fs.Parse(rest)

	t, err := a.c.GetTask(ctx, pos[0])
	if err != nil {
		return err
	}
	var files []client.SandboxFile
	if t.Sandbox != nil {
		files = t.Sandbox.Files
	}
	if *dir != "" {
		return a.saveFiles(ctx, t.ID, files, *dir)
	}
	if a.output == "json" {
		return printJSON(files)
	}
	tw := table("PATH", "SIZE")
	for _, f := range files {
		fmt.Fprintf(tw, "%s\t%d\n", f.Path, f.Size)
	}
	return tw.Flush()
}

// saveFiles writes the files of a sandbox to a directory of their own. The
// program chose their names, so none may replace a file or end up elsewhere.
func (a *cli) saveFiles(ctx context.Context, id string, files []client.SandboxFile, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if there, err := os.ReadDir(dir); err != nil {
		return err
	} else if len(there) > 0 {
		return fmt.Errorf("%s is not empty; name a new directory", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, f := range files {
		// The API has checked the names already; Windows has its own ideas
		// about some of them, like NUL.
		if err := workflow.CheckFilePath(f.Path); err != nil || !filepath.IsLocal(filepath.FromSlash(f.Path)) {
			return fmt.Errorf("%q can't be saved here", f.Path)
		}
		content, err := a.c.TaskFile(ctx, id, f.Path)
		if err != nil {
			return err
		}
		if err := saveFile(root, f.Path, content); err != nil {
			return err
		}
	}
	printf("saved %d files to %s\n", len(files), dir)
	return nil
}

func saveFile(root *os.Root, name string, content []byte) error {
	if err := root.MkdirAll(filepath.FromSlash(path.Dir(name)), 0o755); err != nil {
		return err
	}
	f, err := root.OpenFile(filepath.FromSlash(name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(content)
	return errors.Join(err, f.Close())
}
