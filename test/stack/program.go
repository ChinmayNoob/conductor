package stack

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// RunProgram stands in for a sandbox. Its programs have a command per line:
//
//	say TEXT           print it
//	write PATH TEXT    replace a file
//	append PATH TEXT   add to a file
//	show PATH          print a file; without it the program fails
//	exit CODE
//	stopped REASON     be killed for timeout, memory or output
func RunProgram(_ context.Context, task *grpcapi.TaskRequest) (*workflow.SandboxResult, []*grpcapi.File, error) {
	var spec workflow.SandboxSpec
	if err := json.Unmarshal(task.SpecJson, &spec); err != nil {
		return nil, nil, err
	}
	limits, err := spec.Limits()
	if err != nil {
		return nil, nil, err
	}
	files := make(map[string]string)
	for _, f := range task.Files {
		files[f.Path] = string(f.Content)
	}
	maps.Copy(files, spec.Files)

	r := &workflow.SandboxResult{Limits: &limits, Runtime: "none", Millis: 1}
	for _, line := range strings.Split(strings.TrimSpace(spec.Code), "\n") {
		command, rest, _ := strings.Cut(line, " ")
		path, text, _ := strings.Cut(rest, " ")
		content, there := files[path]
		switch {
		case command == "say":
			r.Stdout += rest + "\n"
		case command == "write":
			files[path] = text
		case command == "append":
			files[path] = content + text
		case command == "show" && there:
			r.Stdout += content + "\n"
		case command == "exit":
			r.ExitCode, _ = strconv.Atoi(rest)
		case command == "stopped":
			r.Stopped, r.ExitCode = rest, 137
			return r, nil, nil
		default:
			r.Stderr, r.ExitCode = fmt.Sprintf("can't %s\n", line), 1
		}
		if r.ExitCode != 0 {
			break
		}
	}
	var left []*grpcapi.File
	for _, path := range slices.Sorted(maps.Keys(files)) {
		left = append(left, &grpcapi.File{Path: path, Content: []byte(files[path])})
		r.Files = append(r.Files, workflow.SandboxFile{Path: path, Size: int64(len(files[path]))})
	}
	return r, left, nil
}
