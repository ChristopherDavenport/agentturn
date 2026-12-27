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
