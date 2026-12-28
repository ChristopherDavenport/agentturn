package session

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// remoteWork is a task another server owns, ended by the test.
type remoteWork struct {
	done chan struct{}
	end  agenttool.TaskState
}

func (w *remoteWork) ID() string { return "remote/task-1/x" }
func (w *remoteWork) State(context.Context) (agenttool.TaskState, error) {
	select {
	case <-w.done:
		return w.end, nil
	default:
		return agenttool.TaskState{ID: w.ID(), Status: agenttool.TaskWorking}, nil
	}
}
func (w *remoteWork) Done() <-chan struct{}        { return w.done }
func (w *remoteWork) Cancel(context.Context) error { return nil }

// finish ends the work with st, whose result carries the record.
func (w *remoteWork) finish(status agenttool.TaskStatus, text string, record rawRecord) {
	res := agenttool.Text(text)
	res.Details = record
	w.end = agenttool.TaskState{ID: w.ID(), Status: status, Result: &res}
	close(w.done)
}

// lateRig is an agent whose tool "remote" hands back a task with record
// beside it, prompted once.
type lateRig struct {
	t    *testing.T
	s    *agentsession.Session
	a    *agentturn.Agent
	rec  *Recorder
	work *remoteWork
}

func newLateRig(t *testing.T, store agentsession.Store, record rawRecord) *lateRig {
	t.Helper()
	ctx := context.Background()
	rec, s, err := Start(ctx, store, agentsession.Header{}, WithCalleeTools("remote"))
	if err != nil {
		t.Fatal(err)
	}
	r := &lateRig{t: t, s: s, rec: rec, work: &remoteWork{done: make(chan struct{})}}
	tool := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("under way")
		res.Details, res.Task = record, r.work
		return res, nil
	})
	r.a = agentturn.New(agentturn.Config{Model: allCalls{}, Tools: []agenttool.Tool{tool}, Tasks: true, ToolRecorder: rec.RecordFunc()})
	t.Cleanup(rec.Attach(r.a))
	if _, err := r.a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	return r
}

// settle waits for the late output, and the run it starts, to be recorded.
func (r *lateRig) settle() {
	r.t.Helper()
	if err := r.a.WaitForTasks(context.Background()); err != nil {
		r.t.Fatal(err)
	}
	if err := r.a.WaitForIdle(context.Background()); err != nil {
		r.t.Fatal(err)
	}
}

// TestATasksEndSaysItsCancelWasSent: the record beside a background task's
// end is written by the call that started it, so a cancel a client sent for
// the task is the notice naming the call's link, though the call returned
// before.
func TestATasksEndSaysItsCancelWasSent(t *testing.T) {
	const url = "https://remote.example/a2a"
	r := newLateRig(t, agentsession.NewMemoryStore(), reachedRecord(url, "task-1", "ctx-1", "subsession", ""))
	r.work.finish(agenttool.TaskCancelled, "", reachedRecord(url, "task-1", "ctx-1", "", "sent"))
	r.settle()
	callees, err := r.s.Callees(r.s.Leaf())
	if err != nil {
		t.Fatal(err)
	}
	if len(callees) != 1 || !callees[0].Cancelled || callees[0].Task != "task-1" {
		t.Errorf("callees = %+v in %s", callees, entryTypes(r.s))
	}
	if n := len(customs(r.s, a2aReachedNS)); n != 0 {
		t.Errorf("%d custom entries", n)
	}
	verifyAll(t, r.s)
}

// TestATasksEndAtTheCloseReachesTheResumedModel: a task that ends as the session
// closes is ended on the record as it was, and the resumed session's first run is
// given its result.
func TestATasksEndAtTheCloseReachesTheResumedModel(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	r := newLateRig(t, store, reachedRecord("https://remote.example/a2a", "task-1", "ctx-1", "subsession", ""))
	cfg := r.a.Config()
	cfg.RedeliverLate = r.rec.Redeliver
	if err := r.a.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	// Held, the agent cannot take the result before the close.
	err := r.a.WhileIdle(func() error {
		r.work.finish(agenttool.TaskCompleted, "the answer is 42", reachedRecord("https://remote.example/a2a", "task-1", "ctx-1", "", ""))
		kept, err := r.a.CloseTasks(ctx)
		if len(kept) != 0 {
			t.Errorf("kept %+v, want none", kept)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	rec, s, err := Resume(ctx, store, r.s.ID(), WithCalleeTools("remote"))
	if err != nil {
		t.Fatal(err)
	}
	if open, err := OpenTasks(s); err != nil || len(open) != 0 {
		t.Errorf("open tasks = %+v, %v, want none", open, err)
	}
	opts, err := AgentOptions(s)
	if err != nil {
		t.Fatal(err)
	}
	b := agentturn.New(agentturn.Config{Model: allCalls{}, Tasks: true, ToolRecorder: rec.RecordFunc(), RedeliverLate: rec.Redeliver}, opts...)
	defer rec.Attach(b)()
	if n, _ := rec.Requeue(ctx, b); n != 1 {
		t.Fatalf("the record owes %d inputs, want the task's result", n)
	}
	end, err := b.Continue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	given := false
	for _, it := range end.Items {
		if out, ok := it.(*openresponses.FunctionCallOutput); ok && out.Output.Text == "the answer is 42" {
			given = true
		}
	}
	if !given {
		t.Errorf("the resumed run's items = %+v, want the task's result", end.Items)
	}
}
