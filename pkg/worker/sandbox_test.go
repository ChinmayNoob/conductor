package worker

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

// Tests that need no Docker. The attacks are in sandbox_attack_test.go.

// archive makes a tar archive out of headers, as a program would that got at
// the one the worker reads.
func archive(t *testing.T, entries ...*tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for _, h := range entries {
		if h.Typeflag == 0 {
			h.Typeflag = tar.TypeReg
		}
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			_, _ = w.Write(bytes.Repeat([]byte("x"), int(h.Size)))
		}
	}
	w.Close()
	return buf.Bytes()
}

func names(files []*grpcapi.File) string {
	var out []string
	for _, f := range files {
		out = append(out, f.Path)
	}
	return strings.Join(out, " ")
}

func TestLeftoversAreHostile(t *testing.T) {
	left, err := readLeftovers(bytes.NewReader(archive(t,
		&tar.Header{Name: "work/", Typeflag: tar.TypeDir},
		&tar.Header{Name: "work/good.txt", Size: 5},
		&tar.Header{Name: "work/dir/", Typeflag: tar.TypeDir},
		&tar.Header{Name: "work/dir/also good.txt", Size: 5},
		&tar.Header{Name: "work/good.txt", Size: 9}, // again
		&tar.Header{Name: "../../etc/cron.d/evil", Size: 5},
		&tar.Header{Name: "/etc/passwd", Size: 5},
		&tar.Header{Name: "work/../../etc/passwd", Size: 5},
		&tar.Header{Name: "work//etc/passwd", Size: 5},
		&tar.Header{Name: `work/..\..\evil.exe`, Size: 5},
		&tar.Header{Name: "work/C:evil", Size: 5},
		&tar.Header{Name: "work/\x1b]0;owned\x07\x1b[2J", Size: 5},
		&tar.Header{Name: "work/invoice\u202etxt.exe", Size: 5},
		&tar.Header{Name: "work/two\nlines", Size: 5},
		&tar.Header{Name: "work/link", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"},
		&tar.Header{Name: "work/hard", Typeflag: tar.TypeLink, Linkname: "/etc/shadow"},
		&tar.Header{Name: "work/pipe", Typeflag: tar.TypeFifo},
		&tar.Header{Name: "work/sda", Typeflag: tar.TypeBlock, Devmajor: 8},
		&tar.Header{Name: "work/huge", Size: workflow.MaxSandboxFileBytes + 1},
		&tar.Header{Name: "work/last.txt", Size: 5},
		&tar.Header{Name: "tmp/output", Size: 5},
	)))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := names(left.files), "good.txt dir/also good.txt last.txt"; got != want {
		t.Errorf("kept %q, want %q", got, want)
	}
	if len(left.files[0].Content) != 5 {
		t.Errorf("the second good.txt replaced the first")
	}
	if len(left.notKept) != 14 {
		t.Errorf("%d are listed as not kept, want 14: %v", len(left.notKept), left.notKept)
	}
	for _, l := range left.notKept {
		if strings.ContainsAny(l.Path, "\x1b\x07\n\u202e") {
			t.Errorf("%q is listed as it is", l.Path)
		}
	}
	if string(left.outputs) != "xxxxx" {
		t.Errorf("outputs = %q", left.outputs)
	}
}

func TestLeftoversAreFew(t *testing.T) {
	var many []*tar.Header
	for i := range 5000 {
		many = append(many, &tar.Header{Name: fmt.Sprintf("work/%d", i), Size: 1})
	}
	left, err := readLeftovers(bytes.NewReader(archive(t, many...)))
	if err != nil || len(left.files) != workflow.MaxSandboxFiles || len(left.notKept) != maxLeft+1 {
		t.Errorf("kept %d of 5000 files, listed %d others, %v", len(left.files), len(left.notKept), err)
	}
	if last := left.notKept[maxLeft].Path; last != "4880 more" {
		t.Errorf("the last line says %q", last)
	}

	// An archive that never ends is read only so far.
	left, err = readLeftovers(&limitedReader{r: io.MultiReader(bytes.NewReader(archive(t,
		&tar.Header{Name: "work/a", Size: 5}, &tar.Header{Name: "work/holes", Size: 50 << 20})), zeros{}), left: 4 << 20})
	if err != nil || names(left.files) != "a" {
		t.Errorf("kept %q, %v", names(left.files), err)
	}

	// One that breaks off is no result.
	whole := archive(t, &tar.Header{Name: "work/a", Size: 5000})
	if _, err := readLeftovers(bytes.NewReader(whole[:2000])); err == nil {
		t.Error("half an archive was accepted")
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func TestPackInput(t *testing.T) {
	spec := &workflow.SandboxSpec{Code: "code", Files: map[string]string{"a/b/c": "new", "z": ""}}
	raw, err := packInput(spec, "/tmp/main.py", []*grpcapi.File{{Path: "a/b/c", Content: []byte("old")}, {Path: "a/d", Content: []byte("d")}})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	r := tar.NewReader(bytes.NewReader(raw))
	for {
		h, err := r.Next()
		if err != nil {
			break
		}
		b, _ := io.ReadAll(r)
		got = append(got, h.Name+"="+string(b))
	}
	if want := "tmp/main.py=code work/a/= work/a/b/= work/a/b/c=new work/a/d=d work/z="; strings.Join(got, " ") != want {
		t.Errorf("got  %v\nwant %v", got, want)
	}
	// Go does without the end of an archive, tar doesn't.
	if len(raw)%512 != 0 || !bytes.HasSuffix(raw, make([]byte, 1024)) {
		t.Error("the archive has no end")
	}
	for _, files := range []map[string]string{{"../x": ""}, {"a": "", "a/b": ""}} {
		if _, err := packInput(&workflow.SandboxSpec{Files: files}, "/tmp/main.py", nil); err == nil {
			t.Errorf("%v was accepted", files)
		}
	}
}

// fakeDocker answers the requests a sandbox makes before anything runs.
func fakeDocker(t *testing.T, info string, more http.HandlerFunc) *docker {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/info" {
			_, _ = io.WriteString(w, info)
			return
		}
		if more == nil {
			t.Errorf("asked for %s", r.URL.Path)
			return
		}
		more(w, r)
	}))
	t.Cleanup(server.Close)
	return &docker{http: &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", server.Listener.Addr().String())
	}}}}
}

const goodInfo = `{"OSType":"linux","SecurityOptions":["name=seccomp,profile=builtin","name=cgroupns"],"MemoryLimit":true,"SwapLimit":true,"PidsLimit":true,"CpuCfsQuota":true,"DefaultRuntime":"runc","Runtimes":{"runc":{}%s}}`

// A program must not run with fewer walls than promised.
func TestSandboxRefusesUnfitDocker(t *testing.T) {
	good := fmt.Sprintf(goodInfo, "")
	for name, tt := range map[string]struct {
		info   string
		gvisor bool
		want   string
	}{
		"no seccomp":         {strings.Replace(good, "name=seccomp,profile=builtin", "name=apparmor", 1), false, "lacks a seccomp profile"},
		"unconfined seccomp": {strings.Replace(good, "profile=builtin", "profile=unconfined", 1), false, "lacks a seccomp profile"},
		"no pids limit":      {strings.Replace(good, `"PidsLimit":true`, `"PidsLimit":false`, 1), false, "lacks limits on processes"},
		"no limits at all":   {`{"OSType":"linux","SecurityOptions":["name=seccomp,profile=default"]}`, false, "lacks memory limits, swap limits, limits on processes, CPU limits"},
		"Windows containers": {strings.Replace(good, "linux", "windows", 1), false, "lacks Linux containers"},
		"no gVisor":          {good, true, "no runtime named runsc (only runc)"},
	} {
		for _, forced := range []bool{false, true} {
			s := &sandbox{docker: fakeDocker(t, tt.info, nil), opts: SandboxOptions{Image: "x", GVisor: tt.gvisor && forced}}
			spec, _ := json.Marshal(workflow.SandboxSpec{Code: "x", GVisor: tt.gvisor && !forced})
			_, err := s.run(context.Background(), &grpcapi.TaskRequest{SpecJson: spec}, nil, time.Minute, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("%s: got %v, want %q", name, err, tt.want)
			}
			if _, isPermanent := retryAdvice(err); !isPermanent {
				t.Errorf("%s: it would be tried again", name)
			}
		}
	}
}

// With gVisor asked for, the container is created with it, and a warning of
// Docker's ends it all.
func TestSandboxRequest(t *testing.T) {
	var created struct {
		User       string
		HostConfig struct {
			Runtime, NetworkMode     string
			Privileged               bool
			ReadonlyRootfs           bool
			CapDrop, SecurityOpt     []string
			Binds, Mounts, CapAdd    []any
			Memory, MemorySwap, Pids int64
			PidsLimit                int64
		}
	}
	removed := false
	d := fakeDocker(t, fmt.Sprintf(goodInfo, `,"runsc":{}`), func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/images/"):
			_, _ = io.WriteString(w, `{}`)
		case r.URL.Path == "/containers/create":
			_ = json.NewDecoder(r.Body).Decode(&created)
			_, _ = io.WriteString(w, `{"Id":"abc","Warnings":["Your kernel does not support pids limit capabilities"]}`)
		case r.Method == http.MethodDelete && r.URL.Path == "/containers/abc":
			removed = true
		default:
			t.Errorf("asked for %s %s", r.Method, r.URL.Path)
		}
	})
	s := &sandbox{docker: d, opts: SandboxOptions{Image: "x"}}
	_, err := s.run(context.Background(), &grpcapi.TaskRequest{SpecJson: []byte(`{"code":"x","gvisor":true}`)}, nil, time.Minute, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "does not support pids limit") {
		t.Errorf("got %v", err)
	}
	if !removed {
		t.Error("the container was left behind")
	}
	h := created.HostConfig
	if h.Runtime != "runsc" || h.NetworkMode != "none" || h.Privileged || !h.ReadonlyRootfs || len(h.CapDrop) != 1 || h.CapDrop[0] != "ALL" ||
		len(h.SecurityOpt) != 1 || h.SecurityOpt[0] != "no-new-privileges" || h.Binds != nil || h.Mounts != nil || h.CapAdd != nil ||
		h.Memory != 256<<20 || h.MemorySwap != h.Memory || h.PidsLimit != 68 || created.User != keeperUser {
		t.Errorf("created %+v", created)
	}
}

func TestSandboxWithoutDocker(t *testing.T) {
	// Workers that run everything don't offer what they can't do. One that is
	// meant for sandboxes says why it can't.
	socket := t.TempDir() + "/none.sock"
	if _, ok := NewServer(Options{DockerSocket: socket}).Labels()[LabelSandbox]; ok {
		t.Error("a worker without Docker offers sandboxes")
	}
	w := NewServer(Options{DockerSocket: socket, Types: []string{"sandbox"}})
	if w.Labels()[LabelSandbox] != "true" {
		t.Fatal("a worker for sandboxes doesn't take them")
	}
	_, err := w.executeTask(context.Background(), &grpcapi.TaskRequest{Type: "sandbox", SpecJson: []byte(`{"code":"x"}`)}, nil, time.Minute)
	if err == nil || !strings.Contains(err.Error(), "sandboxes need Docker") {
		t.Errorf("got %v", err)
	}
}

func TestMeter(t *testing.T) {
	called := 0
	m := &meter{left: 10, over: func() { called++ }}
	if _, err := m.Write(make([]byte, 10)); err != nil || called != 0 {
		t.Errorf("stopped at the limit: %v", err)
	}
	if _, err := m.Write([]byte("x")); !errors.Is(err, errTooMuch) || called != 1 {
		t.Errorf("not stopped over it: %v", err)
	}
}
