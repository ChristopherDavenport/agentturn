package session_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/session"
	"github.com/ChristopherDavenport/openresponses"
)

// farTask is a task of another owner, ended as the test says.
type farTask struct {
	once     sync.Once
	done     chan struct{}
	end      agenttool.TaskState
	onCancel agenttool.TaskState
}

func newFarTask() *farTask {
	return &farTask{done: make(chan struct{}), onCancel: agenttool.TaskState{Status: agenttool.TaskCancelled}}
}

func (t *farTask) finish(st agenttool.TaskState) {
	t.once.Do(func() {
		t.end = st
		close(t.done)
	})
}

func (t *farTask) complete() {
	t.finish(agenttool.TaskState{Status: agenttool.TaskCompleted,
		Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "the answer"}}})
}

func (t *farTask) ID() string            { return "task-1" }
func (t *farTask) Done() <-chan struct{} { return t.done }

func (t *farTask) Cancel(context.Context) error {
	t.finish(t.onCancel)
	return nil
}

func (t *farTask) State(context.Context) (agenttool.TaskState, error) {
	st := agenttool.TaskState{Status: agenttool.TaskWorking}
	select {
	case <-t.done:
		st = t.end
	default:
	}
	st.ID = t.ID()
	return st, nil
}

// endStore is the first process's hold of the session. Armed, it dies once it
// has taken a task's ended record, as if the process had ended there, and
// takes nothing after: the next process uses the store beneath.
type endStore struct {
	*agentsession.MemoryStore
	armed, dead atomic.Bool
	died        chan struct{}
}

func (s *endStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	if s.dead.Load() {
		return "", errors.New("the process is dead")
	}
	got, err := s.MemoryStore.Append(ctx, id, e)
	if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == agenttool.BackgroundNS && s.armed.Load() {
		var b agenttool.Background
		if json.Unmarshal(c.Data, &b) == nil && b.Phase == agenttool.BackgroundEnded {
			s.armed.Store(false)
			s.dead.Store(true)
			close(s.died)
		}
	}
	return got, err
}

// callsModel makes the named calls, then says ok.
type callsModel []string

func (m callsModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if err := em.Start(); err != nil {
		return err
	}
	var items openresponses.Items
	if len(req.Input) == 1 && len(m) > 0 {
		for _, name := range m {
			items = append(items, &openresponses.FunctionCall{ID: "fc_" + name, CallID: "call_" + name, Name: name, Arguments: "{}", Status: openresponses.StatusCompleted})
		}
	} else {
		items = append(items, &openresponses.Message{ID: fmt.Sprintf("msg_%d", len(req.Input)), Status: openresponses.StatusCompleted,
			Role: openresponses.RoleAssistant, Content: openresponses.Contents{&openresponses.OutputText{Text: "ok"}}})
	}
	for _, item := range items {
		if err := em.Item(item); err != nil {
			return err
		}
	}
	return em.Complete()
}

// stepModel makes the named calls, one a turn, then says ok.
type stepModel []string

func (m stepModel) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	made := 0
	for _, item := range req.Input {
		if _, ok := item.(*openresponses.FunctionCall); ok {
			made++
		}
	}
	if made >= len(m) {
		return callsModel(nil).CreateStream(ctx, req, sink)
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if err := em.Start(); err != nil {
		return err
	}
	name := m[made]
	if err := em.Item(&openresponses.FunctionCall{ID: "fc_" + name, CallID: "call_" + name, Name: name, Arguments: "{}", Status: openresponses.StatusCompleted}); err != nil {
		return err
	}
	return em.Complete()
}

// lostRig is one session whose call "work" hands back a task, or takes its
// result inline, and whose call "gate", when asked for, waits on approval.
type lostRig struct {
	t     *testing.T
	ctx   context.Context
	store *endStore
	id    string
	// mode is how work runs: "far" hands back far, "own" a task of the
	// agent's own that ends when release closes, and "inline" waits for one
	// and returns its result.
	mode    string
	far     *farTask
	release chan struct{}
	calls   callsModel
	// lost has a resumed task's tool say it no longer has it.
	lost bool
	// watch, when set, hears each event before the recorder does.
	watch func(context.Context, agentturn.Event) error
	// extra are tools beside the rig's own.
	extra []agenttool.Tool
	// steps, when set, is the model in place of calls: one call a turn.
	steps stepModel
	// noResume has work's tool not resume its tasks.
	noResume bool
}

func newLostRig(t *testing.T, mode string) *lostRig {
	store := agentsession.NewMemoryStore()
	session.ReadsAsResumed(t, store)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return &lostRig{t: t, ctx: ctx, mode: mode, far: newFarTask(), release: make(chan struct{}), calls: callsModel{"work"},
		store: &endStore{MemoryStore: store, died: make(chan struct{})}}
}

func (r *lostRig) must(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
}

// next is the store as a process after the first reads and writes it.
func (r *lostRig) next() *agentsession.MemoryStore { return r.store.MemoryStore }

func (r *lostRig) tools() []agenttool.Tool {
	params := json.RawMessage(`{"type":"object"}`)
	var resumes []agenttool.Option
	if !r.noResume {
		resumes = append(resumes, agenttool.WithTaskResumer(func(context.Context, agenttool.Background) (agenttool.Task, error) {
			if r.lost {
				return nil, agenttool.ErrTaskLost
			}
			return r.far, nil
		}))
	}
	work := agenttool.NewFunc("work", "work", params, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("started")
		if r.mode == "far" {
			res.Task = r.far
			return res, nil
		}
		tasks, ok := agenttool.TasksFrom(ctx)
		if !ok {
			return agenttool.Result{}, errors.New("no tasks")
		}
		own, err := tasks.Start(ctx, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-r.release:
				return agenttool.Text("the answer"), nil
			case <-ctx.Done():
				return agenttool.Result{}, ctx.Err()
			}
		})
		if err != nil || r.mode == "own" {
			res.Task = own
			return res, err
		}
		<-own.Done()
		return agenttool.Text("the answer"), nil
	}, resumes...)
	gate := agenttool.NewFunc("gate", "gate", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Text("through"), nil
	})
	stop := agenttool.NewFunc("stop", "stop", params, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("stopping")
		res.Terminate = true
		return res, nil
	})
	return append([]agenttool.Tool{work, gate, stop}, r.extra...)
}

func (r *lostRig) agent(rec *session.Recorder, opts ...agentturn.Option) *agentturn.Agent {
	cfg := agentturn.Config{ModelName: "m", Model: r.calls, Tools: r.tools(), Tasks: true,
		ToolRecorder: rec.RecordFunc(), RedeliverLate: rec.Redeliver,
		BeforeToolCall: func(_ context.Context, in agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			if in.Call.Name == "gate" {
				return &agentturn.ToolDecision{Action: agentturn.Defer}, nil
			}
			return nil, nil
		}}
	if r.steps != nil {
		cfg.Model = r.steps
	}
	a := agentturn.New(cfg, opts...)
	if r.watch != nil {
		a.Subscribe(r.watch)
	}
	rec.Attach(a)
	return a
}

// start records a new session and prompts it once.
func (r *lostRig) start() (*session.Recorder, *agentturn.Agent) {
	r.t.Helper()
	rec, s, err := session.Start(r.ctx, r.store, agentsession.Header{})
	r.must(err)
	r.id = s.ID()
	a := r.agent(rec)
	_, err = a.Prompt(r.ctx, openresponses.UserMessage(&openresponses.InputText{Text: "go"}))
	if !r.store.dead.Load() {
		r.must(err)
	}
	return rec, a
}

// resumed is the next process: the session resumed, its agent seeded and
// handed what is owed.
type resumed struct {
	rec     *session.Recorder
	s       *agentsession.Session
	a       *agentturn.Agent
	n       int
	deliver bool
}

func (r *lostRig) resume() resumed {
	r.t.Helper()
	rec, s, err := session.Resume(r.ctx, r.next(), r.id)
	r.must(err)
	opts, err := session.AgentOptions(s, rec.ReadOptions()...)
	r.must(err)
	out := resumed{rec: rec, s: s, a: r.agent(rec, opts...)}
	out.n, out.deliver = rec.Requeue(r.ctx, out.a)
	return out
}

// goOn runs the next turn: the answers the calls cut off and held need, or
// the person's next prompt.
func (r *lostRig) goOn(n resumed) {
	r.t.Helper()
	var err error
	if pending := n.a.State().Pending; len(pending) > 0 {
		answers, rerr := session.ReplayAnswers(r.ctx, n.s, r.tools(), n.rec.ReadOptions()...)
		r.must(rerr)
		for _, p := range pending {
			if p.Reason == agentturn.PendingDeferred {
				answers = append(answers, agentturn.Approve(p.Call.CallID))
			}
		}
		_, err = n.a.Resume(r.ctx, answers...)
	} else {
		_, err = n.a.Prompt(r.ctx, openresponses.UserMessage(&openresponses.InputText{Text: "and?"}))
	}
	r.must(err)
}

func (r *lostRig) read() *agentsession.Session {
	r.t.Helper()
	s, err := r.next().Read(r.ctx, r.id)
	r.must(err)
	return s
}

// lateEntries are the late outputs s's entries hold, appended and queued.
func lateEntries(s *agentsession.Session) (appended []*agentsession.ItemEntry, queued []*agentsession.QueuedEntry) {
	for _, e := range s.Entries() {
		switch e := e.(type) {
		case *agentsession.ItemEntry:
			if _, ok := agentsession.LateOf(e.Item); ok {
				appended = append(appended, e)
			}
		case *agentsession.QueuedEntry:
			if _, ok := agentsession.LateOf(e.Item); ok {
				queued = append(queued, e)
			}
		}
	}
	return appended, queued
}

// toldOnce has the resumed session n go on and checks the model was told
// text, late with status, once, and that no later resume says it again.
func (r *lostRig) toldOnce(n resumed, status, text string) {
	r.t.Helper()
	if n.n != 1 || n.deliver {
		r.t.Errorf("Requeue = %d, %v; want the result handed over and no run owed", n.n, n.deliver)
	}
	if st := n.a.State(); st.Running {
		r.t.Error("a run started at the resume")
	}
	if _, queued := lateEntries(n.s); len(queued) != 1 {
		r.t.Fatalf("%d late results queued by Resume, want 1", len(queued))
	}
	r.goOn(n)
	appended, _ := lateEntries(r.read())
	if len(appended) != 1 {
		r.t.Fatalf("%d late results appended, want 1", len(appended))
	}
	out := appended[0].Item.(*openresponses.FunctionCallOutput)
	late, _ := agentsession.LateOf(out)
	if out.CallID != "call_work" || late.Status != status || out.Output.Text != text {
		r.t.Errorf("late result = %s %s %q, want call_work %s %q", out.CallID, late.Status, out.Output.Text, status, text)
	}
	if src := appended[0].Source; src == nil || src.Kind != agentturn.TriggerCallee || src.Ref != "call_work" || src.Source != "work" {
		r.t.Errorf("source = %+v, want the call's callee trigger", src)
	}
	if tr := appended[0].Trust; tr == nil || !slices.Contains(tr.Reads, string(agenttool.LabelUntrusted)) {
		r.t.Errorf("trust = %+v, want untrusted", tr)
	}
	before := len(r.read().Entries())
	again := r.resume()
	if again.n != 0 || len(again.s.Entries()) != before {
		r.t.Errorf("the next resume handed over %d and wrote %d entries, want nothing", again.n, len(again.s.Entries())-before)
	}
}

// TestALateResultSurvivesADeathAfterTheEndedRecord ends a task and the
// process between its ended record and its late result, where the record
// comes first: the agent's own task, and one no resume could ask after.
func TestALateResultSurvivesADeathAfterTheEndedRecord(t *testing.T) {
	for _, mode := range []string{"far", "own"} {
		t.Run(mode, func(t *testing.T) {
			r := newLostRig(t, mode)
			r.noResume = mode == "far"
			_, first := r.start()
			r.store.armed.Store(true)
			r.far.complete()
			close(r.release)
			select {
			case <-r.store.died:
			case <-r.ctx.Done():
				t.Fatal("no ended record")
			}
			_, _ = first.CloseTasks(r.ctx)

			n := r.resume()
			if open, err := session.OpenTasks(n.s); err != nil || len(open) != 0 {
				t.Errorf("OpenTasks = %v, %v; want none", open, err)
			}
			r.toldOnce(n, openresponses.LateCompleted, "The task ended (completed), but its result did not reach this conversation.")
		})
	}
}

// A process that dies with the lost result queued and not taken leaves it
// owed as any delivery, and queued once.
func TestALostResultQueuedAndNotTakenIsNotQueuedAgain(t *testing.T) {
	r := newLostRig(t, "far")
	r.noResume = true
	_, first := r.start()
	r.store.armed.Store(true)
	r.far.complete()
	<-r.store.died
	_, _ = first.CloseTasks(r.ctx)

	r.resume()
	before := len(r.read().Entries())
	n := r.resume()
	if n.n != 1 || !n.deliver || len(n.s.Entries()) != before {
		t.Errorf("Requeue = %d, %v after %d new entries; want the owed delivery alone", n.n, n.deliver, len(n.s.Entries())-before)
	}
}

// TestALostResultIsToldThoughNothingDied pins the cases the record cannot
// tell from a death, which are reported all the same.
func TestALostResultIsToldThoughNothingDied(t *testing.T) {
	closeAll := func(r *lostRig, a *agentturn.Agent) {
		_, err := a.CloseTasksFunc(r.ctx, func(agentturn.KeptTask) bool { return true })
		r.must(err)
	}
	failedAtClose := func(err error) func(*lostRig) {
		return func(r *lostRig) {
			r.far.onCancel = agenttool.TaskState{Status: agenttool.TaskFailed, Err: err, Message: err.Error()}
			_, a := r.start()
			closeAll(r, a)
		}
	}
	const dax = "lost: not followed after a restart of dax; if it went to another program, it may still be running there"
	for _, tc := range []struct {
		name         string
		calls        callsModel
		noResume     bool
		run          func(*lostRig)
		status, text string
	}{
		{
			name:   "the close's cancel answered failed",
			run:    failedAtClose(errors.New("boom")),
			status: openresponses.LateFailed,
			text:   "The task ended (failed: boom), but its result did not reach this conversation.",
		},
		{
			name:   "the close's cancel answered lost",
			run:    failedAtClose(fmt.Errorf("%w: gone", agenttool.ErrTaskLost)),
			status: openresponses.LateFailed,
			text:   "The task ended (lost: gone), but its result did not reach this conversation.",
		},
		{
			// The result waits in memory after a terminating result, for the
			// host's next run, and is dropped before anything wrote it.
			name:     "a result dropped before it was written",
			calls:    callsModel{"work", "stop"},
			noResume: true,
			run: func(r *lostRig) {
				rec, a := r.start()
				r.far.complete()
				r.must(a.WaitForTasks(r.ctx))
				dropped, err := rec.Control(a).DropQueued(r.ctx)
				r.must(err)
				if len(dropped) != 1 {
					r.t.Fatalf("dropped %d items, want the late result", len(dropped))
				}
			},
			status: openresponses.LateCompleted,
			text:   "The task ended (completed), but its result did not reach this conversation.",
		},
		{
			// As dax ends a made agent's task in that agent's session, telling
			// another agent of it.
			name: "ended by a host's own record",
			run: func(r *lostRig) {
				r.start()
				n := r.resume()
				if n.n != 0 {
					r.t.Fatalf("an open task handed over %d", n.n)
				}
				ctx := agenttool.ContextWithRecorder(agenttool.WithCall(r.ctx, agenttool.Call{ID: "call_work"}), n.rec.RecordFunc())
				r.must(agenttool.BackgroundEnd(ctx, agenttool.BackgroundKindTask, "task-1", dax))
			},
			status: openresponses.LateFailed,
			text:   "The task ended (" + dax + "), but its result did not reach this conversation.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLostRig(t, "far")
			if tc.calls != nil {
				r.calls = tc.calls
			}
			r.noResume = tc.noResume
			tc.run(r)
			r.toldOnce(r.resume(), tc.status, tc.text)
		})
	}
}

// A call cut off before its output was written is answered as started, so
// its lost result is told too, after that answer.
func TestALostResultOfACallCutBeforeItsOutput(t *testing.T) {
	r := newLostRig(t, "inline")
	close(r.release)
	r.store.armed.Store(true)
	_, first := r.start()
	_, _ = first.CloseTasks(r.ctx)

	n := r.resume()
	if len(n.a.State().Pending) != 1 {
		t.Fatalf("pending = %v, want the cut call", n.a.State().Pending)
	}
	r.toldOnce(n, openresponses.LateCompleted, "The task ended (completed), but its result did not reach this conversation.")
	var outputs []bool
	for _, item := range r.read().Path(r.read().Leaf()) {
		if e, ok := item.(*agentsession.ItemEntry); ok {
			if out, ok := e.Item.(*openresponses.FunctionCallOutput); ok {
				_, late := agentsession.LateOf(out)
				outputs = append(outputs, late)
			}
		}
	}
	if !slices.Equal(outputs, []bool{false, true}) {
		t.Errorf("outputs late = %v, want the call's answer and then the late one", outputs)
	}
}

// TestNoLostResultWhereNoneIsOwed ends a task's record with no late result
// on purpose, or with one the session holds: a resume says nothing.
func TestNoLostResultWhereNoneIsOwed(t *testing.T) {
	// delivered runs the task to its late output, and returns the recorder.
	delivered := func(r *lostRig) *session.Recorder {
		rec, a := r.start()
		r.far.complete()
		r.must(a.WaitForTasks(r.ctx))
		return rec
	}
	// entry is the first entry of the path that match takes.
	entry := func(r *lostRig, s *agentsession.Session, match func(agentsession.Entry) bool) string {
		for _, e := range s.Path(s.Leaf()) {
			if match(e) {
				return e.Base().ID
			}
		}
		r.t.Fatal("no such entry")
		return ""
	}
	output := func(late bool) func(agentsession.Entry) bool {
		return func(e agentsession.Entry) bool {
			ie, ok := e.(*agentsession.ItemEntry)
			if !ok {
				return false
			}
			_, l := agentsession.LateOf(ie.Item)
			_, o := ie.Item.(*openresponses.FunctionCallOutput)
			return o && l == late
		}
	}
	record := func(r *lostRig, rec *session.Recorder, b agenttool.Background) {
		ctx := agenttool.ContextWithRecorder(agenttool.WithCall(r.ctx, agenttool.Call{ID: "call_work"}), rec.RecordFunc())
		r.must(agenttool.WriteRecord(ctx, b))
	}
	// droppedWaiting lets the task end while a call waits on approval, and
	// drops its result through drop.
	droppedWaiting := func(drop func(*session.Recorder, *agentturn.Agent) (openresponses.Items, error)) func(*lostRig) {
		return func(r *lostRig) {
			r.calls = callsModel{"work", "gate"}
			rec, a := r.start()
			r.far.complete()
			r.must(a.WaitForTasks(r.ctx))
			dropped, err := drop(rec, a)
			r.must(err)
			if len(dropped) != 1 {
				r.t.Fatalf("dropped %d items, want the late result", len(dropped))
			}
		}
	}
	for _, tc := range []struct {
		name string
		mode string
		run  func(*lostRig)
		// noResume has the ended record come before the late result, as
		// the fork taken between them needs.
		noResume bool
	}{
		{name: "dropped as an approval waited", mode: "far", run: droppedWaiting(func(rec *session.Recorder, a *agentturn.Agent) (openresponses.Items, error) {
			return rec.Control(a).DropQueued(context.Background())
		})},
		{name: "dropped on the agent as an approval waited", mode: "far", run: droppedWaiting(func(_ *session.Recorder, a *agentturn.Agent) (openresponses.Items, error) {
			return a.DropQueued(context.Background())
		})},
		{name: "the close cancelled the agent's own task", mode: "own", run: func(r *lostRig) {
			_, a := r.start()
			_, err := a.CloseTasks(r.ctx)
			r.must(err)
		}},
		{name: "the close cancelled another owner's, which said more", mode: "far", run: func(r *lostRig) {
			r.far.onCancel.Message = "stopped too"
			_, a := r.start()
			_, err := a.CloseTasksFunc(r.ctx, func(agentturn.KeptTask) bool { return true })
			r.must(err)
		}},
		{name: "the call took its result inline", mode: "inline", run: func(r *lostRig) {
			close(r.release)
			r.start()
		}},
		{name: "the handle was detached", mode: "far", run: func(r *lostRig) {
			_, a := r.start()
			r.far.finish(agenttool.TaskState{Status: agenttool.TaskWorking, Err: agenttool.ErrTaskDetached})
			r.must(a.WaitForTasks(r.ctx))
		}},
		{name: "the record that ends is a process's", mode: "far", run: func(r *lostRig) {
			rec, _ := r.start()
			for _, phase := range []string{agenttool.BackgroundStarted, agenttool.BackgroundEnded} {
				record(r, rec, agenttool.Background{Phase: phase, Kind: "process", ID: "task-1", At: time.Now()})
			}
		}},
		{name: "the model cancelled it, and was told", mode: "far", run: func(r *lostRig) {
			_, a := r.start()
			r.must(a.Tasks()["call_work"].Cancel(agenttool.ContextWithCancelReason(r.ctx, "by the model")))
			r.must(a.WaitForTasks(r.ctx))
		}},
		{name: "the late result is on another branch", mode: "far", run: func(r *lostRig) {
			rec := delivered(r)
			s := r.read()
			r.must(rec.Rebase(mustOpen(r), entry(r, s, output(false))))
			_, err := rec.Annotate(r.ctx, "test:left", "here")
			r.must(err)
		}},
		{name: "the late result is before a compaction", mode: "far", run: func(r *lostRig) {
			delivered(r)
			s := r.read()
			_, err := r.next().Append(r.ctx, r.id, &agentsession.CompactionEntry{FirstKept: s.Leaf(), Summary: openresponses.UserText("summary")})
			r.must(err)
		}},
		{name: "the task ended in the session forked from", mode: "far", noResume: true, run: func(r *lostRig) {
			delivered(r)
			s := r.read()
			ended := entry(r, s, func(e agentsession.Entry) bool {
				c, ok := e.(*agentsession.CustomEntry)
				if !ok || c.NS != agenttool.BackgroundNS {
					return false
				}
				var b agenttool.Background
				return json.Unmarshal(c.Data, &b) == nil && b.Phase == agenttool.BackgroundEnded
			})
			_, fork, err := session.Start(r.ctx, r.next(), agentsession.Header{Base: ended, ParentSession: r.id})
			r.must(err)
			r.id = fork.ID()
		}},
		{name: "a task still open beside one that ended", mode: "far", run: func(r *lostRig) {
			rec, _ := r.start()
			for _, phase := range []string{agenttool.BackgroundStarted, agenttool.BackgroundEnded} {
				record(r, rec, agenttool.Background{Phase: phase, Kind: agenttool.BackgroundKindTask, ID: "task-0", At: time.Now()})
			}
			record(r, rec, agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "task-1", At: time.Now()})
		}},
		{name: "the call is a copy of another session's", mode: "far", run: func(r *lostRig) {
			delivered(r)
			from := r.read()
			_, to, err := session.Start(r.ctx, r.next(), agentsession.Header{})
			r.must(err)
			r.id = to.ID()
			copied := &agentsession.CopiedFrom{Session: from.ID()}
			// The call, its output and its task's records, and no late result.
			for _, e := range from.Path(from.Leaf()) {
				var next agentsession.Entry
				switch e := e.(type) {
				case *agentsession.ItemEntry:
					if _, late := agentsession.LateOf(e.Item); !late && e.Item.ItemType() != openresponses.ItemTypeMessage {
						next = &agentsession.ItemEntry{Item: e.Item, CopiedFrom: copied}
					}
				case *agentsession.CustomEntry:
					if e.NS == agenttool.BackgroundNS {
						next = &agentsession.CustomEntry{NS: e.NS, CallID: e.CallID, Data: e.Data}
					}
				}
				if next != nil {
					_, err := r.next().Append(r.ctx, r.id, next)
					r.must(err)
				}
			}
		}},
		{name: "swept off the path", mode: "far", run: func(r *lostRig) {
			r.start()
			n := r.resume()
			asked := entry(r, n.s, func(e agentsession.Entry) bool {
				ie, ok := e.(*agentsession.ItemEntry)
				return ok && ie.Item.ItemType() == openresponses.ItemTypeMessage
			})
			r.must(n.rec.Rebase(n.s, asked))
			swept, err := n.rec.EndOffPath(r.ctx, n.s, "lost: the session restarted")
			r.must(err)
			if len(swept) != 1 {
				r.t.Fatalf("swept %d, want the task", len(swept))
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLostRig(t, tc.mode)
			r.noResume = tc.noResume
			tc.run(r)
			before := len(r.read().Entries())
			n := r.resume()
			if n.n != 0 || len(n.s.Entries()) != before {
				t.Errorf("the resume handed over %d and wrote %d entries, want nothing", n.n, len(n.s.Entries())-before)
			}
		})
	}
}

// A task a resume finds lost has its late result queued and not yet taken: a
// resume after that adds none.
func TestNoLostResultWhereOneIsQueued(t *testing.T) {
	r := newLostRig(t, "far")
	r.start()
	r.lost = true
	n := r.resume()
	open, err := session.OpenTasks(n.s)
	r.must(err)
	for _, o := range open {
		r.must(n.a.ResumeTaskNamed(r.ctx, o.CallID, o.Tool, o.Started))
	}
	r.must(n.a.WaitForTasks(r.ctx))
	before := len(r.read().Entries())
	again := r.resume()
	if _, queued := lateEntries(again.s); len(queued) != 1 || len(again.s.Entries()) != before {
		t.Errorf("%d late results queued, %d entries written; want the one and nothing new", len(queued), len(again.s.Entries())-before)
	}
}

// mustOpen is the session as the store holds it open, which a rebase takes.
func mustOpen(r *lostRig) *agentsession.Session {
	r.t.Helper()
	s, err := r.next().Open(r.ctx, r.id)
	r.must(err)
	return s
}
