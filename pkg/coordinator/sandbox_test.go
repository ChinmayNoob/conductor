package coordinator

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

func programReport(task *db.Task, attempt int, st grpcapi.TaskStatus, mark string, files ...string) *grpcapi.UpdateTaskStatusRequest {
	req := &grpcapi.UpdateTaskStatusRequest{TaskId: task.ID.String(), Attempt: int32(attempt), Status: st, Permanent: true,
		SandboxJson: []byte(`{"exit_code":0,"duration_ms":1,"stdout":"` + mark + `"}`)}
	for _, path := range files {
		req.Files = append(req.Files, &grpcapi.File{Path: path, Content: []byte(mark)})
	}
	return req
}

// wantProgram checks whose result and files are kept with a task.
func wantProgram(t *testing.T, s *Server, id uuid.UUID, mark string, paths ...string) {
	t.Helper()
	ctx := context.Background()
	run, err := s.db.GetSandboxRun(ctx, id)
	check(t, err)
	if mark == "" {
		if run != nil {
			t.Fatalf("the task has the result %s, want none", run.Result)
		}
		return
	}
	var r struct{ Stdout string }
	if run == nil || json.Unmarshal(run.Result, &r) != nil || r.Stdout != mark {
		t.Fatalf("the task has the result %+v, want that of %s", run, mark)
	}
	files, err := s.db.SandboxFiles(ctx, id)
	check(t, err)
	if len(files) != len(paths) {
		t.Fatalf("the task has %d files, want %v", len(files), paths)
	}
	for i, f := range files {
		if f.Path != paths[i] || string(f.Content) != mark {
			t.Errorf("file %d is %s with %q, want %s of %s", i, f.Path, f.Content, paths[i], mark)
		}
	}
}

func TestProgramOfAnEarlierAttemptIsIgnored(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	task, _ := retryElsewhere(t, s)

	for _, st := range []grpcapi.TaskStatus{grpcapi.TaskStatus_COMPLETE, grpcapi.TaskStatus_FAILED} {
		_, err := s.UpdateTaskStatus(ctx, programReport(task, 1, st, "late", "a"))
		check(t, err)
		wantTask(t, s, task.ID, db.StatusStarted, 2)
		wantProgram(t, s, task.ID, "")
	}
	_, err := s.UpdateTaskStatus(ctx, programReport(task, 2, grpcapi.TaskStatus_COMPLETE, "current", "b"))
	check(t, err)
	wantTask(t, s, task.ID, db.StatusCompleted, 2)
	// The worker didn't hear that its report arrived, and the lost one is back.
	for _, req := range []*grpcapi.UpdateTaskStatusRequest{
		programReport(task, 2, grpcapi.TaskStatus_COMPLETE, "current", "b"), programReport(task, 1, grpcapi.TaskStatus_COMPLETE, "late", "a"),
	} {
		_, err := s.UpdateTaskStatus(ctx, req)
		check(t, err)
		wantProgram(t, s, task.ID, "current", "b")
	}
}

func TestDeposedLeaderKeepsNoProgram(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	createTask(t, s, 0)
	task := run(t, s, 1)
	_, err := s.db.BumpEpoch(ctx, "another", "another:1")
	check(t, err)
	for _, st := range []grpcapi.TaskStatus{grpcapi.TaskStatus_COMPLETE, grpcapi.TaskStatus_FAILED} {
		if _, err := s.UpdateTaskStatus(ctx, programReport(task, 1, st, "deposed", "a")); err == nil {
			t.Errorf("%v was acknowledged", st)
		}
	}
	wantTask(t, s, task.ID, db.StatusStarted, 1)
	wantProgram(t, s, task.ID, "")
}

func TestRequeuedTaskForgetsItsProgram(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	createTask(t, s, 0)
	task := run(t, s, 1)
	_, err := s.UpdateTaskStatus(ctx, programReport(task, 1, grpcapi.TaskStatus_FAILED, "first", "a"))
	check(t, err)
	wantProgram(t, s, task.ID, "first", "a")

	_, err = s.db.RequeueFailedTask(ctx, task.ID)
	check(t, err)
	wantProgram(t, s, task.ID, "")
	run(t, s, 2)
	_, err = s.UpdateTaskStatus(ctx, &grpcapi.UpdateTaskStatusRequest{TaskId: task.ID.String(), Attempt: 2,
		Status: grpcapi.TaskStatus_FAILED, Permanent: true, ErrorMessage: "no Docker"})
	check(t, err)
	wantProgram(t, s, task.ID, "") // the second attempt ran none

	_, err = s.db.RequeueFailedTask(ctx, task.ID)
	check(t, err)
	run(t, s, 1)
	_, err = s.UpdateTaskStatus(ctx, programReport(task, 3, grpcapi.TaskStatus_COMPLETE, "third"))
	check(t, err)
	wantProgram(t, s, task.ID, "third")
}

// The worker checks the names of files, but only the coordinator's word counts.
func TestHostileFileNamesAreDropped(t *testing.T) {
	s := newLeader(t)
	createTask(t, s, 0)
	task := run(t, s, 1)
	_, err := s.UpdateTaskStatus(context.Background(), programReport(task, 1, grpcapi.TaskStatus_COMPLETE, "x",
		"../../etc/passwd", "/abs", "ok.txt", "ok.txt", `C:\x`, "a\x1b[2Jb", "sub/ok"))
	check(t, err)
	wantProgram(t, s, task.ID, "x", "ok.txt", "sub/ok")
}

// A task is done together with its program's result and files, or not at all.
func TestTaskAndItsProgramAreStoredTogether(t *testing.T) {
	for _, st := range []grpcapi.TaskStatus{grpcapi.TaskStatus_COMPLETE, grpcapi.TaskStatus_FAILED} {
		t.Run(st.String(), func(t *testing.T) {
			s := newLeader(t)
			createTask(t, s, 0)
			task := run(t, s, 1)
			execSQL(t, s, `ALTER TABLE sandbox_files RENAME TO elsewhere`)
			if _, err := s.UpdateTaskStatus(context.Background(), programReport(task, 1, st, "x", "a")); err == nil {
				t.Error("the report was acknowledged")
			}
			wantTask(t, s, task.ID, db.StatusStarted, 1)

			execSQL(t, s, `ALTER TABLE elsewhere RENAME TO sandbox_files`)
			_, err := s.UpdateTaskStatus(context.Background(), programReport(task, 1, st, "x", "a"))
			check(t, err)
			wantProgram(t, s, task.ID, "x", "a")
		})
	}
}

// A program never starts without the files it was promised.
func TestFilesThatCantBeLoadedAreTriedAgain(t *testing.T) {
	s := newLeader(t)
	createTask(t, s, 0)
	from := run(t, s, 1)
	_, err := s.UpdateTaskStatus(context.Background(), programReport(from, 1, grpcapi.TaskStatus_COMPLETE, "x", "a"))
	check(t, err)
	one, two := join(s, 1, 1), join(s, 2, 1)
	id := shellTask(t, s, func(n *db.NewTask) {
		n.Type, n.Spec = workflow.TypeSandbox, json.RawMessage(`{"code":"1","files_from":"`+from.ID.String()+`"}`)
	})

	execSQL(t, s, `ALTER TABLE sandbox_files RENAME TO elsewhere`)
	dispatch(s)
	if one.has(id) || two.has(id) {
		t.Fatal("the program started without its files")
	}
	wantTask(t, s, id, db.StatusQueued, 1)
	execSQL(t, s, `ALTER TABLE elsewhere RENAME TO sandbox_files`)
	execSQL(t, s, `UPDATE tasks SET scheduled_at = NOW() - INTERVAL '1 minute' WHERE status = 'QUEUED'`)
	dispatch(s)
	if !one.has(id) && !two.has(id) {
		t.Error("the program was not started again")
	}
}
