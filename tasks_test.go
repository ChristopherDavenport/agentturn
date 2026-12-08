package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// taskScript is a scripted model: on the user's prompt it calls
// "slow"; on slow's output it calls "hold" when offered; otherwise it
// answers "seen: <last input's text>". It records each request's input.
type taskScript struct {
	mu   sync.Mutex
	reqs []openresponses.Items
}

func (m *taskScript) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.mu.Lock()
	m.reqs = append(m.reqs, append(openresponses.Items(nil), req.Input...))
	m.mu.Unlock()
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	call := func(name string) error {
		w, err := em.FunctionCall("", name)
		if err != nil {
			return err
		}
		if err := w.Arguments(`{}`); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	last := req.Input[len(req.Input)-1]
	offered := map[string]bool{}
	for _, tl := range req.Tools {
		offered[tl.(*openresponses.FunctionTool).Name] = true
	}
	if msg, ok := last.(*openresponses.Message); ok && msg.Text() == "go" {
		return call("slow")
	}
	if out, ok := last.(*openresponses.FunctionCallOutput); ok && strings.HasPrefix(out.Output.Text, "started") && offered["hold"] {
		return call("hold")
	}
	text := ""
	switch it := last.(type) {
	case *openresponses.Message:
		text = it.Text()
	case *openresponses.FunctionCallOutput:
		text = it.Output.Text
	}
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text("seen: " + text); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func (m *taskScript) requests() []openresponses.Items {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]openresponses.Items(nil), m.reqs...)
}

// slowTool answers "started" at once as a task when the harness takes
// tasks, and its work answers "the answer is 42" once release closes.
func slowTool(release <-chan struct{}, opts ...agenttool.Option) agenttool.Tool {
	return agenttool.NewFunc("slow", "slow work", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, textResult("started"), func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-release:
				return textResult("the answer is 42"), nil
			case <-ctx.Done():
				return agenttool.Result{}, ctx.Err()
			}
		})
	}, opts...)
}

// recorded collects the Background records the agent writes.
type recorded struct {
	mu   sync.Mutex
	recs []string
}

func (r *recorded) fn(ctx context.Context, rec *agenttool.Record) error {
	if rec.NS != agenttool.BackgroundNS {
		return nil
	}
	var b agenttool.Background
	_ = json.Unmarshal(rec.Data, &b)
	call, _ := agenttool.CallFrom(ctx)
	r.mu.Lock()
	r.recs = append(r.recs, call.ID+" "+b.Phase+" "+b.Kind+" "+b.ID+" "+b.Reason)
	r.mu.Unlock()
	return nil
}

func (r *recorded) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.recs...)
}

func outputOf(items Transcript, name string) (string, string) {
	ids := map[string]bool{}
	for _, it := range items {
		if c, ok := it.(*openresponses.FunctionCall); ok && c.Name == name {
			ids[c.CallID] = true
		}
		if o, ok := it.(*openresponses.FunctionCallOutput); ok && ids[o.CallID] {
			return o.CallID, o.Output.Text
		}
	}
	return "", ""
}

// delivers subscribes to the deliver inputs the agent's turns take.
func delivers(a *Agent) (func() []TurnInput, func()) {
	var mu sync.Mutex
	var got []TurnInput
	unsub := a.Subscribe(func(_ context.Context, ev Event) error {
		if ts, ok := ev.(*TurnStart); ok {
			mu.Lock()
			for _, in := range ts.Arrived {
				if in.Mode == InputDeliver {
					got = append(got, in)
				}
			}
			mu.Unlock()
		}
		return nil
	})
	return func() []TurnInput { mu.Lock(); defer mu.Unlock(); return append([]TurnInput(nil), got...) }, unsub
}

func wait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
	var zero T
	return zero
}

type lateOutcome struct {
	late LateResult
	d    *Delivery
	err  error
}

func TestTaskLateResultJoinsTheRunAsADelivery(t *testing.T) {
	release := make(chan struct{})
	accepted := make(chan lateOutcome, 1)
	hold := agenttool.New("hold", "", func(ctx context.Context, _ struct{}) (string, error) {
		close(release)
		<-ctx.Value(heldKey{}).(chan struct{})
		return "held", nil
	})
	model := &taskScript{}
	rec := &recorded{}
	a := New(Config{Model: model, Tools: []agenttool.Tool{slowTool(release), hold}, Tasks: true, ToolRecorder: rec.fn, ToolExecution: ExecSequential})
	gate := make(chan struct{})
	a.taskState().delivered = func(l LateResult, d *Delivery, err error) {
		accepted <- lateOutcome{l, d, err}
		close(gate)
	}
	got, unsub := delivers(a)
	defer unsub()
	end, err := a.Prompt(context.WithValue(context.Background(), heldKey{}, gate), openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	o := wait(t, accepted, "the late result")
	callID, out := outputOf(end.Items, "slow")
	t.Logf("slow's output (immediate): %q", out)
	if out != "started" {
		t.Errorf("slow's output = %q, want the immediate result", out)
	}
	if o.err != nil {
		t.Fatalf("accept: %v", o.err)
	}
	joined, _, derr := o.d.Wait(context.Background())
	t.Logf("delivery joined=%v err=%v trigger=%+v", joined, derr, o.late.Trigger)
	if !joined {
		t.Errorf("the late result did not join the run in flight")
	}
	ins := got()
	if len(ins) != 1 || ins[0].Trigger.Kind != TriggerTask || ins[0].Trigger.Ref != callID {
		t.Fatalf("deliver inputs = %+v, want one under a task trigger naming %s", ins, callID)
	}
	t.Logf("turn input: mode=%s trigger=%s ref=%s text=%q", ins[0].Mode, ins[0].Trigger.Kind, ins[0].Trigger.Ref, ins[0].Item.(*openresponses.Message).Text())
	reqs := model.requests()
	lastReq := reqs[len(reqs)-1]
	if m, ok := lastReq[len(lastReq)-1].(*openresponses.Message); !ok || !strings.Contains(m.Text(), "the answer is 42") || !strings.Contains(m.Text(), callID) {
		t.Errorf("the last request's tail = %#v, want the late result naming %s", lastReq[len(lastReq)-1], callID)
	}
	if end.Reason != ReasonDone {
		t.Errorf("run end = %s", end.Reason)
	}
	recs := rec.list()
	t.Logf("records: %q", recs)
	if len(recs) != 2 || !strings.HasPrefix(recs[0], callID+" started task ") || !strings.HasPrefix(recs[1], callID+" ended task ") || !strings.HasSuffix(recs[1], " completed") {
		t.Errorf("records = %q", recs)
	}
}

type heldKey struct{}

func TestTaskLateResultAfterTheRunStartsOne(t *testing.T) {
	release := make(chan struct{})
	accepted := make(chan lateOutcome, 1)
	model := &taskScript{}
	a := New(Config{Model: model, Tools: []agenttool.Tool{slowTool(release)}, Tasks: true})
	a.taskState().delivered = func(l LateResult, d *Delivery, err error) { accepted <- lateOutcome{l, d, err} }
	got, unsub := delivers(a)
	defer unsub()
	end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	_, final := lastText(end.Items)
	t.Logf("first run ended %s with %q, task still running: %d", end.Reason, final, len(a.Tasks()))
	if len(a.Tasks()) != 1 {
		t.Fatalf("running tasks = %d, want 1", len(a.Tasks()))
	}
	close(release)
	o := wait(t, accepted, "the late result")
	joined, end2, derr := o.d.Wait(context.Background())
	if derr != nil || joined || end2 == nil {
		t.Fatalf("delivery = joined %v, end %v, err %v; want a run started for it", joined, end2, derr)
	}
	_, final = lastText(end2.Items)
	t.Logf("second run (started by the late result) ended %s with %q", end2.Reason, final)
	if !strings.Contains(final, "the answer is 42") {
		t.Errorf("the run the late result started answered %q", final)
	}
	if ins := got(); len(ins) != 1 || ins[0].Mode != InputDeliver {
		t.Errorf("deliver inputs = %+v", ins)
	}
}

func lastText(items Transcript) (int, string) {
	for i := len(items) - 1; i >= 0; i-- {
		if m, ok := items[i].(*openresponses.Message); ok {
			return i, m.Text()
		}
	}
	return -1, ""
}

func TestTaskAbort(t *testing.T) {
	for _, cancelOnAbort := range []bool{false, true} {
		name := "abort leaves the task running"
		if cancelOnAbort {
			name = "CancelTasksOnAbort cancels it and queues its end"
		}
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			accepted := make(chan lateOutcome, 1)
			var a *Agent
			hold := agenttool.New("hold", "", func(ctx context.Context, _ struct{}) (string, error) {
				go a.Abort()
				<-ctx.Done()
				return "", ctx.Err()
			})
			model := &taskScript{}
			a = New(Config{Model: model, Tools: []agenttool.Tool{slowTool(release), hold}, Tasks: true, CancelTasksOnAbort: cancelOnAbort, ToolExecution: ExecSequential})
			a.taskState().delivered = func(l LateResult, d *Delivery, err error) { accepted <- lateOutcome{l, d, err} }
			end, _ := a.Prompt(context.Background(), openresponses.UserText("go"))
			if end.Reason != ReasonAborted {
				t.Fatalf("run end = %s", end.Reason)
			}
			if !cancelOnAbort {
				if n := len(a.Tasks()); n != 1 {
					t.Fatalf("running tasks after abort = %d, want 1", n)
				}
				close(release)
				o := wait(t, accepted, "the late result")
				joined, end2, derr := o.d.Wait(context.Background())
				st := a.State()
				t.Logf("after abort: status=%s; delivery joined=%v err=%v run=%v; queued steering=%d pending=%d", o.late.State.Status, joined, derr, end2 != nil, st.Steering, len(st.Pending))
				// The abort cut hold, which is pending: no run can start,
				// and the late result waits queued for the Resume.
				if o.late.State.Status != agenttool.TaskCompleted || !errors.Is(derr, ErrInputRequired) || st.Steering != 1 {
					t.Errorf("want the completed result queued behind the pending call")
				}
				return
			}
			o := wait(t, accepted, "the cancelled task's end")
			st := a.State()
			t.Logf("after abort: status=%s, delivered via Redeliver: err=%v; queued steering=%d running=%v", o.late.State.Status, o.err, st.Steering, st.Running)
			if o.late.State.Status != agenttool.TaskCancelled || o.d != nil || st.Steering != 1 || st.Running {
				t.Errorf("want the cancelled end queued and no run started")
			}
		})
	}
}

func TestTaskClose(t *testing.T) {
	release := make(chan struct{})
	remote := &agenttool.LocalTasks{} // stands for a server that outlives us
	resumer := agenttool.WithTaskResumer(func(_ context.Context, id string) (agenttool.Task, error) {
		if tk, ok := remote.Get(id); ok {
			return tk, nil
		}
		return nil, agenttool.ErrTaskLost
	})
	// keeper hands back a task its "server" owns, so it survives CloseTasks.
	keeper := agenttool.NewFunc("keeper", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		if _, ok := agenttool.TasksFrom(ctx); !ok {
			return agenttool.Result{}, errors.New("no consent")
		}
		tk, err := remote.Start(context.Background(), func(ctx context.Context) (agenttool.Result, error) {
			<-release
			return textResult("remote done"), nil
		})
		if err != nil {
			return agenttool.Result{}, err
		}
		r := textResult("started remotely")
		r.Task = tk
		return r, nil
	}, resumer)
	model := &slowAndKeeper{}
	rec := &recorded{}
	accepted := make(chan lateOutcome, 4)
	a := New(Config{Model: model, Tools: []agenttool.Tool{slowTool(release), keeper}, Tasks: true, ToolRecorder: rec.fn})
	a.taskState().delivered = func(l LateResult, d *Delivery, err error) { accepted <- lateOutcome{l, d, err} }
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	kept, err := a.CloseTasks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("kept: %+v", kept)
	t.Logf("records: %q", rec.list())
	if len(kept) != 1 || kept[0].Tool != "keeper" {
		t.Fatalf("kept = %+v, want keeper's task", kept)
	}
	select {
	case o := <-accepted:
		t.Fatalf("a late result was delivered after close: %+v", o.late)
	default:
	}
	// Resume in a "new process": a fresh agent, the kept id, the tool.
	b := New(Config{Model: &taskScript{}, Tools: []agenttool.Tool{keeper}, Tasks: true, ToolRecorder: rec.fn})
	accepted2 := make(chan lateOutcome, 2)
	b.taskState().delivered = func(l LateResult, d *Delivery, err error) { accepted2 <- lateOutcome{l, d, err} }
	if err := b.ResumeTask(context.Background(), kept[0].CallID, keeper, kept[0].TaskID); err != nil {
		t.Fatal(err)
	}
	// A task whose tool cannot resume it is delivered failed, lost.
	if err := b.ResumeTask(context.Background(), "call_gone", slowTool(nil), "no-such-task"); err != nil {
		t.Fatal(err)
	}
	lost := wait(t, accepted2, "the lost task")
	t.Logf("resume, not a resumer: %s %v", lost.late.State.Status, lost.late.State.Err)
	if lost.late.State.Status != agenttool.TaskFailed || !errors.Is(lost.late.State.Err, agenttool.ErrTaskLost) {
		t.Errorf("lost = %+v", lost.late.State)
	}
	if lost.d != nil {
		_, _, _ = lost.d.Wait(context.Background())
	}
	close(release)
	done := wait(t, accepted2, "the resumed task")
	t.Logf("resumed by id: %s %q", done.late.State.Status, done.late.State.Result.Output.Text)
	if done.late.CallID != kept[0].CallID || done.late.State.Status != agenttool.TaskCompleted {
		t.Errorf("resumed = %+v", done.late)
	}
	if done.d != nil {
		_, _, _ = done.d.Wait(context.Background())
	}
	t.Logf("records after resume: %q", rec.list())
}

// slowAndKeeper calls slow and keeper in one batch, then answers.
type slowAndKeeper struct{}

func (slowAndKeeper) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if m, ok := req.Input[len(req.Input)-1].(*openresponses.Message); ok && m.Text() == "go" {
		for _, n := range []string{"slow", "keeper"} {
			w, err := em.FunctionCall("", n)
			if err != nil {
				return err
			}
			if err := w.Arguments(`{}`); err != nil {
				return err
			}
			if err := w.Close(); err != nil {
				return err
			}
		}
		return em.Complete()
	}
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text("ok"); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func textResult(s string) agenttool.Result {
	return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: s}}
}
