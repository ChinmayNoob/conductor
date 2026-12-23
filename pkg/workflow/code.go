package workflow

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"time"
)

// A workflow may also be code: a function in somebody's process that decides
// its steps as it goes (docs/adr/0007-workflows-as-code.md). Its definition
// has no steps, only where to find the function:
//
//	{"name": "order", "code": {"app": "shop", "version": 2}}
//
// The function runs in turns. A turn is a task that a process claims; it goes
// on until the function ends or has to wait. The next turn starts when what
// it waits for is there, and gets back to that line by replaying the function
// against the steps recorded so far.

// CodeSpec says which code a workflow is.
type CodeSpec struct {
	// App is the program that has the function. A process only gets the runs
	// of the app it says it is.
	App string `yaml:"app" json:"app"`
	// Version goes up when the function changes in a way that running runs
	// couldn't follow. A run stays with the version it began with.
	Version int `yaml:"version" json:"version"`
}

// TypeCode is the type of the tasks that are turns. Nobody can submit one.
const TypeCode = "code"

// What a step of a code workflow can be.
const (
	CodeRun      = "run"      // a function, called by the process that has the turn
	CodeSleep    = "sleep"    // waits for a moment
	CodeApproval = "approval" // waits for a person
	CodeSignal   = "signal"   // waits for data from outside
	CodeTask     = "task"     // a task on a worker
)

const (
	// MaxCodeSteps is how many steps a run of code may have. Every turn reads
	// all of them.
	MaxCodeSteps = 10000
	// MaxCodeResult is how large a step's result may be, as JSON.
	MaxCodeResult = 256 << 10
	// MaxCodeCrashes is how many turns in a row may be lost, without a step
	// getting done, until the run is given up: something in it seems to kill
	// every process that gets it.
	MaxCodeCrashes = 10
	// MaxCodeWait is how long a step may sleep or wait.
	MaxCodeWait = 5 * 365 * 24 * time.Hour
	// TurnTimeout is the limit a turn's task has because every task has one.
	// Whether a turn is still alive is told by its process's heartbeats.
	TurnTimeout = 365 * 24 * time.Hour
)

// codeStepRe is wider than nameRe: these names come from functions.
var codeStepRe = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,99}$`)

// ValidCodeStep reports whether a step of a code workflow may have this name.
func ValidCodeStep(name string) bool { return codeStepRe.MatchString(name) }

// CodeLabel is the label that a turn requires of a process, and that a process
// has for every function it serves. The coordinator makes both up, with the
// namespace of an API key, so none gets the turns of another namespace.
func CodeLabel(namespace, workflow string, c CodeSpec) string {
	return fmt.Sprintf("%s/%s/%s@%d", namespace, c.App, workflow, c.Version)
}

func (d *Definition) validateCode() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if !nameRe.MatchString(d.Code.App) {
		add("code.app %q must be lowercase letters, digits, '-' or '_' (max 63)", d.Code.App)
	}
	if d.Code.Version < 1 {
		add("code.version must be 1 or more")
	}
	if len(d.Steps) > 0 {
		add("a workflow is either code or a list of steps, not both")
	}
	if d.Budget != nil {
		add("a workflow that is code cannot have a budget")
	}
	if b, _ := json.Marshal(d.Defaults); string(b) != "{}" {
		add("a workflow that is code has no defaults: its steps have their options in the code")
	}
	return joinErrors(errs)
}

// PrepareCodeInput checks the input of a run of code. Unlike the inputs of
// steps, which become environment variables, its values keep their types.
func (d *Definition) PrepareCodeInput(raw json.RawMessage) (json.RawMessage, error) {
	if _, err := d.PrepareInputs(raw); err != nil {
		return nil, err
	}
	in := make(map[string]json.RawMessage)
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, err
		}
	}
	if in == nil { // null
		in = make(map[string]json.RawMessage)
	}
	return json.Marshal(in)
}

// --- What a run of code does next ---

// CodeStepState is what is known about one recorded step.
type CodeStepState struct {
	Number int
	Kind   string
	Status string
	// Outcome is how a step that needs no process ended: the status of its
	// task, or the decision. It is empty until then.
	Outcome string
	// Stopping is set once its task was asked to stop.
	Stopping bool
	// ToUndo is set if the code has a function that undoes the step, and this
	// run did it.
	ToUndo bool
}

// CodeRunState is the state of a run of code.
type CodeRunState struct {
	Status          string
	Error           string
	CancelRequested bool
	// Turn is the status of the latest turn's task, "" before the first.
	Turn string
	// TurnHeld is set while a process has the turn.
	TurnHeld bool
	// Waiting are the steps that the last turn ended to wait for. It is
	// emptied when a moment has come that it wanted to be woken at.
	Waiting []int
	Crashes int // turns lost in a row
	Steps   []CodeStepState
}

// CodePlan is what should happen next.
type CodePlan struct {
	Settle    []CodeStepState // steps with a new Status, in order
	Stop      []int           // steps to stop waiting for, or whose task to cancel
	DropTurn  bool            // nobody needs the queued turn any more
	StartTurn bool
	Delay     time.Duration // before that turn
	// SetStatus, if not empty, is the run's new status. When it is a final
	// one, steps that are still RUNNING were cut off.
	SetStatus string
	Error     string
}

func (p *CodePlan) Empty() bool {
	return len(p.Settle) == 0 && len(p.Stop) == 0 && !p.DropTurn && !p.StartTurn && p.SetStatus == ""
}

// ReconcileCode decides what a run of code needs next. Like Reconcile it is a
// pure function, and the caller applies its plan and asks again until the
// plan is empty.
//
// The rules:
//   - While a process has the turn, the run is its business: it alone knows
//     what the function does next.
//   - A turn that ended to wait is followed by another as soon as everything
//     it waits for has ended.
//   - A turn that was lost with its process is followed by another too, a
//     little later each time.
//   - A run that fails or is cancelled first stops what goes on without a
//     process. If steps have to be undone, a turn does it: only the code knows
//     how. Otherwise the run is over at once, even if no process serves it.
func ReconcileCode(r CodeRunState) CodePlan {
	var p CodePlan
	steps := slices.Clone(r.Steps)
	for i := range steps {
		s := &steps[i]
		if s.Status == StepRunning && s.Kind != CodeRun && s.Outcome != "" {
			s.Status = s.Outcome
			p.Settle = append(p.Settle, *s)
		}
	}
	status, reason := r.Status, r.Error
	if r.CancelRequested && status == StatusRunning {
		status, reason = StatusCompensating, "cancelled"
		p.SetStatus, p.Error = status, reason
	}
	if status != StatusRunning && status != StatusCompensating {
		return p
	}

	live := r.Turn == "QUEUED" || r.Turn == "STARTED"
	stopping := false // a task still has to say how it ended
	if status == StatusCompensating {
		for _, s := range steps {
			if s.Status != StepRunning || s.Kind == CodeRun {
				continue
			}
			stopping = true
			if !s.Stopping {
				p.Stop = append(p.Stop, s.Number)
			}
		}
	}
	if live && r.TurnHeld {
		return p
	}

	finish := func(err string) {
		p.DropTurn = live
		p.SetStatus, p.Error = StatusFailed, err
		if r.CancelRequested {
			p.SetStatus = StatusCancelled
		}
	}
	lost := r.Turn == taskFailed
	if lost && r.Crashes+1 >= MaxCodeCrashes {
		msg := fmt.Sprintf("given up: %d processes in a row were lost while they had this run, without getting a step done", r.Crashes+1)
		if reason != "" {
			msg = reason + "; and then " + msg
		}
		finish(msg)
		return p
	}
	if status == StatusCompensating {
		toUndo := slices.ContainsFunc(steps, func(s CodeStepState) bool {
			return s.ToUndo && (s.Status == StepCompleted || s.Status == StepCompensating)
		})
		switch {
		case stopping:
		case !toUndo:
			finish(reason)
		case !live:
			p.StartTurn = true
		}
	} else if !live {
		p.StartTurn = r.Turn != taskCompleted || !slices.ContainsFunc(steps, func(s CodeStepState) bool {
			return s.Status == StepRunning && slices.Contains(r.Waiting, s.Number)
		})
	}
	if p.StartTurn && lost {
		p.Delay = min(time.Second<<r.Crashes, time.Minute)
	}
	return p
}

// PlanCodeFork returns how many steps a new run takes over from an old one,
// when it starts anew at a step: all before it. If the work of an earlier one
// no longer stands, because it was undone or never finished, everything from
// there on is done again, since what came later was built on it.
//
// Steps that failed are taken over too. The function saw them fail and went
// on, or it wouldn't have got further.
func PlanCodeFork(steps []CodeStepState, from int) int {
	for i, s := range steps {
		if s.Number != i || s.Number >= from {
			return i
		}
		switch s.Status {
		case StepCompleted, StepFailed:
		default:
			return i
		}
	}
	return len(steps)
}
