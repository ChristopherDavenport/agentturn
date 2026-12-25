package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// watchModel answers a message "answered " and its text, an event "woke "
// and its id, and a call's output "got " and it. On the message "ask" it
// calls "confirm", a tool of the caller's, and on "finish" it calls
// "done". Its answer to the event "slow" waits for gate, and its answer to
// "cut" and to "slow cut" ends at the output limit.
type watchModel struct{ gate <-chan struct{} }

func (m watchModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	text, call := "", ""
	last := req.Input[len(req.Input)-1]
	switch it := last.(type) {
	case *openresponses.Message:
		switch it.Text() {
		case "ask":
			call = "confirm"
		case "finish":
			call = "done"
		default:
			text = "answered " + it.Text()
		}
	case *openresponses.FunctionCallOutput:
		text = "got " + it.Output.Text
	default:
		if occ, ok := agenttool.EventOf(last); ok {
			if strings.HasPrefix(occ.ID, "slow") {
				<-m.gate
			}
			text = "woke " + occ.ID
		}
	}
	if call != "" {
		w, err := em.FunctionCall("", call)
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
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text(text); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	if strings.HasSuffix(text, "cut") {
		return em.Incomplete(openresponses.IncompleteReasonMaxOutputTokens)
	}
	return em.Complete()
}

// pushSource is an event source the test drives: each id sent is emitted
// as an event, an error or nil sent on end ends the watch with it, and
// stopped is sent to when the watch is stopped.
type pushSource struct {
	ids     chan string
	emitted chan error
	end     chan error
	stopped chan struct{}
}

func (s *pushSource) Watch(ctx context.Context, _ string, sink agenttool.EventSink) error {
	for {
		select {
		case id := <-s.ids:
			s.emitted <- sink.Emit(ctx, agenttool.EventOccurrence{ID: id, Name: "pull_request", Data: json.RawMessage(`{}`)})
		case err := <-s.end:
			return err
		case <-ctx.Done():
			select {
			case s.stopped <- struct{}{}:
			default:
			}
			return ctx.Err()
		}
	}
}

func (s *pushSource) send(t *testing.T, id string) {
	t.Helper()
	select {
	case s.ids <- id:
	case <-time.After(5 * time.Second):
		t.Fatal("the source is not watched")
	}
	if err := <-s.emitted; err != nil {
		t.Fatalf("emit %s: %v", id, err)
	}
}

type watchRig struct {
	h      a2asrv.RequestHandler
	src    *pushSource
	agents chan *agentturn.Agent
	gate   chan struct{}
	// halt has a hook stop every run after its first turn.
	halt bool
}

// ended waits for the agent's watches to have ended.
func ended(t *testing.T, a *agentturn.Agent) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); len(a.Watched()) > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the watch never ended")
		}
	}
}

// noted asserts that the task completed with the line on the watches that
// ended, and no other text, as its status's.
func noted(t *testing.T, task *a2a.Task, line string) {
	t.Helper()
	m := task.Status.Message
	if task.Status.State != a2a.TaskStateCompleted || m == nil || m.Metadata[MetaWatchEnded] != true || len(m.Parts) != 1 || partsText(m.Parts) != line {
		t.Errorf("task = %s %+v, want completed saying %q under %s", task.Status.State, m, line, MetaWatchEnded)
	}
}

// newWatchRig serves an agent whose every task watches the rig's source,
// shown as "github pull_request", with consent.
func newWatchRig(t *testing.T, opts ...Option) *watchRig {
	t.Helper()
	rig := &watchRig{
		src:    &pushSource{ids: make(chan string), emitted: make(chan error, 1), end: make(chan error), stopped: make(chan struct{}, 1)},
		agents: make(chan *agentturn.Agent, 4),
		gate:   make(chan struct{}),
	}
	done := agenttool.NewFunc("done", "ends the run", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		<-rig.gate
		res := agenttool.Text("bye")
		res.Terminate = true
		return res, nil
	})
	cfg := agentturn.Config{Model: watchModel{gate: rig.gate}, Tools: []agenttool.Tool{done}, ToolRecorder: func(context.Context, *agenttool.Record) error { return nil }}
	cfg.ShouldStopAfterTurn = func(context.Context, agentturn.TurnInfo) (bool, error) { return rig.halt, nil }
	watch := func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		err := a.Watch(ctx, agentturn.WatchedSource{ID: "gh", Source: "github pull_request", Src: rig.src, Consent: agenttool.ConsentConfig, MaxFailures: 1})
		rig.agents <- a
		return ctx, nil, err
	}
	rig.h = New(cfg, append([]Option{WithRecorderFor(watch)}, opts...)...).RequestHandler()
	return rig
}

func (r *watchRig) send(t *testing.T, msg *a2a.Message) *a2a.Task {
	t.Helper()
	res, err := r.h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: msg, Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	return res.(*a2a.Task)
}

// poll reads the task until ok says it is as wanted.
func (r *watchRig) poll(t *testing.T, id a2a.TaskID, what string, ok func(*a2a.Task) bool) *a2a.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		task, err := r.h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: id})
		if err == nil && ok(task) {
			return task
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %s never had %s: %+v %v", id, what, task, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// held is the task once it is working under a held status other than
// after, the last seen, nil for none.
func (r *watchRig) held(t *testing.T, id a2a.TaskID, after *a2a.Task) *a2a.Task {
	t.Helper()
	return r.poll(t, id, "a new held status", func(task *a2a.Task) bool {
		m := task.Status.Message
		return task.Status.State == a2a.TaskStateWorking && m != nil && m.Metadata[MetaHeld] != nil &&
			(after == nil || m.ID != after.Status.Message.ID)
	})
}

func answers(task *a2a.Task) []string {
	var out []string
	for _, a := range task.Artifacts {
		out = append(out, partsText(a.Parts))
	}
	return out
}

// TestAWatchHoldsTheTask: under WithHoldForWatches the run an event starts
// is the task's, a new held status follows its answer, and the task ends
// once the watch does, its completed status saying why.
func TestAWatchHoldsTheTask(t *testing.T) {
	for _, tc := range []struct {
		name   string
		end    func(*watchRig)
		reason string
	}{
		{"the source has no more", func(r *watchRig) { r.src.end <- nil }, "ended"},
		{"the source fails", func(r *watchRig) { r.src.end <- errors.New("token s3cret refused") }, "failed"},
		{"the host ends it", func(r *watchRig) { (<-r.agents).EndWatches("8 events answered") }, "8 events answered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newWatchRig(t, WithHoldForWatches())
			id := rig.send(t, userMessage("go")).ID
			first := rig.held(t, id, nil)
			m := first.Status.Message
			if want := map[string]any{"tasks": float64(0), "watches": float64(1)}; !reflect.DeepEqual(m.Metadata[MetaHeld], want) {
				t.Errorf("%s = %#v, want %#v", MetaHeld, m.Metadata[MetaHeld], want)
			}
			if got := partsText(m.Parts); !strings.Contains(got, "is watching 1 event source(s)") {
				t.Errorf("the held status says %q", got)
			}
			rig.src.send(t, "e1")
			second := rig.held(t, id, first)
			if got, want := answers(second), []string{"answered go", "woke e1"}; !slices.Equal(got, want) {
				t.Errorf("artifacts = %q, want %q", got, want)
			}
			tc.end(rig)
			task := finalTask(t, rig.h, id)
			noted(t, task, "The agent no longer watches github pull_request: "+tc.reason+".")
			if got, want := answers(task), []string{"answered go", "woke e1"}; !slices.Equal(got, want) {
				t.Errorf("artifacts = %q, want %q", got, want)
			}
		})
	}
}

// TestAStopAfterTheWatching: why a run stopped, or that its answer was
// cut, is said on the completed status unless the watching outlasted the
// run, whose answer a held status gave.
func TestAStopAfterTheWatching(t *testing.T) {
	for _, tc := range []struct {
		name, message, event string
		key                  string
		told                 bool
		last                 string
	}{
		{"the watching outlasted a stopped run", "go", "", MetaStopped, false, "answered go"},
		{"the watch ended before a stopped run did", "go", "slow", MetaStopped, true, "woke slow"},
		{"the watching outlasted a cut answer", "cut", "", MetaIncomplete, false, "answered cut"},
		{"the watch ended before a cut answer did", "go", "slow cut", MetaIncomplete, true, "woke slow cut"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newWatchRig(t, WithHoldForWatches())
			rig.halt = tc.key == MetaStopped
			id := rig.send(t, userMessage(tc.message)).ID
			rig.held(t, id, nil)
			if tc.event != "" {
				rig.src.send(t, tc.event)
			}
			rig.src.end <- nil
			if tc.event != "" {
				ended(t, <-rig.agents)
				close(rig.gate)
			}
			task := finalTask(t, rig.h, id)
			noted(t, task, "The agent no longer watches github pull_request: ended.")
			if _, told := task.Status.Message.Metadata[tc.key]; told != tc.told {
				t.Errorf("%s set = %v, want %v", tc.key, told, tc.told)
			}
			if got := answers(task); got[len(got)-1] != tc.last {
				t.Errorf("artifacts = %q, want %q last", got, tc.last)
			}
		})
	}
}

// TestATerminatingAnswerIsKeptBesideTheNote: it is in no message of the
// model's, so it becomes an artifact where the status's text is the line
// on the watches.
func TestATerminatingAnswerIsKeptBesideTheNote(t *testing.T) {
	rig := newWatchRig(t, WithHoldForWatches())
	id := rig.send(t, userMessage("finish")).ID
	agent := <-rig.agents
	agent.EndWatches("enough")
	ended(t, agent)
	close(rig.gate)
	task := finalTask(t, rig.h, id)
	noted(t, task, "The agent no longer watches github pull_request: enough.")
	if got, want := answers(task), []string{"bye"}; !slices.Equal(got, want) {
		t.Errorf("artifacts = %q, want %q", got, want)
	}
}

// TestASteerLeftByARunIsSeenBeforeTheTaskWaits: the run's end may have
// used the wake the steer sent, and under a watch no other may come.
func TestASteerLeftByARunIsSeenBeforeTheTaskWaits(t *testing.T) {
	for _, tc := range []struct {
		name string
		// running says a run that takes the steer is going.
		running bool
	}{
		{"no run going", false},
		{"a run that will take it", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newWatchRig(t)
			a := agentturn.New(agentturn.Config{Model: watchModel{gate: rig.gate}, ToolRecorder: func(context.Context, *agenttool.Record) error { return nil }})
			t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
			if err := a.Watch(context.Background(), agentturn.WatchedSource{ID: "gh", Src: rig.src, Consent: agenttool.ConsentConfig}); err != nil {
				t.Fatal(err)
			}
			ends := &runEnds{wake: make(chan struct{}, 1)}
			turns := make(chan struct{}, 4)
			a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
				switch ev := ev.(type) {
				case *agentturn.TurnStart:
					turns <- struct{}{}
				case *agentturn.RunEnd:
					ends.add(ev)
					select {
					case <-ends.wake: // used
					default:
					}
				}
				return nil
			})
			if tc.running {
				rig.src.send(t, "slow")
				<-turns
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			item := openresponses.UserText("also")
			if err := a.Redeliver(ctx, item); err != nil {
				t.Fatal(err)
			}
			rt := &running{agent: a, open: true, steered: []steer{{item: item}}}
			type held struct {
				late     int
				canceled bool
			}
			done := make(chan held, 1)
			go func() {
				late, canceled := new(Executor).hold(ctx, a, rt, ends, true, func(int, int) { t.Error("a held status was written") })
				done <- held{len(late), canceled}
			}()
			want := held{}
			if tc.running {
				want.late = 1
				select {
				case got := <-done:
					t.Fatalf("hold returned %+v while the run that may take the steer was going", got)
				case <-time.After(100 * time.Millisecond):
				}
				close(rig.gate)
			}
			if got := <-done; got != want {
				t.Errorf("hold returned %+v, want %+v", got, want)
			}
		})
	}
}

// seesModel answers "saw" and every message of the user's and event its
// request holds. Asked to "ask", it first calls "confirm".
type seesModel struct{ requests *atomic.Int32 }

func (m seesModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.requests.Add(1)
	saw, ask := "saw", false
	for _, item := range req.Input {
		switch it := item.(type) {
		case *openresponses.Message:
			if it.Role == openresponses.RoleUser {
				saw += " " + it.Text()
				ask = it.Text() == "ask"
			}
		case *openresponses.FunctionCallOutput:
			ask = false
		default:
			if occ, ok := agenttool.EventOf(item); ok {
				saw += " " + occ.ID
			}
		}
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if ask {
		w, err := em.FunctionCall("", "confirm")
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
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text(saw); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

// eagerSource emits the event "early" as soon as it is watched.
type eagerSource struct {
	emitted chan error
	end     chan struct{}
	stopped chan struct{}
	// agents are those that watched it.
	agents chan *agentturn.Agent
}

func (s eagerSource) Watch(ctx context.Context, _ string, sink agenttool.EventSink) error {
	s.emitted <- sink.Emit(ctx, agenttool.EventOccurrence{ID: "early", Name: "pull_request", Data: json.RawMessage(`{}`)})
	select {
	case <-s.end:
		return nil
	case <-ctx.Done():
		s.stopped <- struct{}{}
		return ctx.Err()
	}
}

// newEagerExecutor serves a seesModel whose every agent watches an
// eagerSource, its event handed over before RecorderFor returns.
func newEagerExecutor(opts ...Option) (*Executor, eagerSource, *atomic.Int32) {
	src := eagerSource{emitted: make(chan error, 4), end: make(chan struct{}), stopped: make(chan struct{}, 4), agents: make(chan *agentturn.Agent, 4)}
	requests := &atomic.Int32{}
	cfg := agentturn.Config{Model: seesModel{requests}, ToolRecorder: func(context.Context, *agenttool.Record) error { return nil }}
	watch := func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		if err := a.Watch(ctx, agentturn.WatchedSource{ID: "gh", Src: src, Consent: agenttool.ConsentConfig}); err != nil {
			return nil, nil, err
		}
		src.agents <- a
		return ctx, nil, <-src.emitted
	}
	return New(cfg, append([]Option{WithRecorderFor(watch)}, opts...)...), src, requests
}

// TestAnEventBeforeTheTasksFirstRun is read by that run, with the option
// and without it: it starts no run of its own, which would go unrelayed
// and unstored and refuse the message's.
func TestAnEventBeforeTheTasksFirstRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"holding for watches", []Option{WithHoldForWatches()}},
		{"not", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &MemoryStore{}
			exec, src, _ := newEagerExecutor(append(tc.opts, WithConversationStore(store))...)
			rig := &watchRig{h: exec.RequestHandler()}
			id := rig.send(t, userMessage("go")).ID
			// The source has no more once the prompt's run has answered.
			rig.poll(t, id, "an answer", func(task *a2a.Task) bool {
				return task.Status.State.Terminal() || task.Status.Message != nil && task.Status.Message.Metadata[MetaHeld] != nil
			})
			close(src.end)
			task := finalTask(t, rig.h, id)
			if task.Status.State != a2a.TaskStateCompleted {
				t.Fatalf("task ended %s: %q", task.Status.State, taskText(task))
			}
			if got, want := answers(task), []string{"saw go early"}; !slices.Equal(got, want) {
				t.Errorf("artifacts = %q, want %q", got, want)
			}
			stored, err := store.Load(context.Background(), task.ContextID)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(stored, func(item openresponses.Item) bool {
				bare, _ := agentturn.Unhide(item)
				_, ok := agenttool.EventOf(bare)
				return ok
			}) {
				t.Errorf("the stored conversation has no event: %d items", len(stored))
			}
		})
	}
}

// TestASettlementWatchesNothing: the run a cancel makes to settle a
// task's calls ends what RecorderFor had its agent watch, and no event
// starts a run after it. Its tasks are left as they are.
func TestASettlementWatchesNothing(t *testing.T) {
	exec, src, requests := newEagerExecutor(WithHoldForWatches(), WithParkedFor(-1))
	h := exec.RequestHandler()
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: declaring("confirm", "ask")})
	if err != nil {
		t.Fatal(err)
	}
	task := res.(*a2a.Task)
	if task.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("task = %s %q, want input-required", task.Status.State, taskText(task))
	}
	<-src.stopped // the message's agent's, closed with the question
	<-src.agents
	if _, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: task.ID}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-src.stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the settling agent's watch was left open")
	}
	time.Sleep(100 * time.Millisecond)
	if n := requests.Load(); n != 1 {
		t.Errorf("the model was asked %d times, want once", n)
	}
	settled := <-src.agents
	if err := settled.ResumeTask(context.Background(), "c", nil, agenttool.Background{ID: "t"}); err != nil {
		t.Errorf("ResumeTask on the settling agent: %v, want its tasks open", err)
	}
}

// TestWithoutTheOptionAWatchDoesNotHoldTheTask: the task ends with the
// agent's answer, and the watch with it.
func TestWithoutTheOptionAWatchDoesNotHoldTheTask(t *testing.T) {
	rig := newWatchRig(t)
	task := finalTask(t, rig.h, rig.send(t, userMessage("go")).ID)
	if task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task ended %s", task.Status.State)
	}
	if _, ok := task.Status.Message.Metadata[MetaWatchEnded]; ok {
		t.Errorf("the completed status carries %s", MetaWatchEnded)
	}
	select {
	case <-rig.src.stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the watch was left open")
	}
}

// TestACancelEndsAWatchingTask ends the task canceled, and the watch.
func TestACancelEndsAWatchingTask(t *testing.T) {
	rig := newWatchRig(t, WithHoldForWatches())
	id := rig.send(t, userMessage("go")).ID
	rig.held(t, id, nil)
	if _, err := rig.h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: id}); err != nil {
		t.Fatal(err)
	}
	if task := finalTask(t, rig.h, id); task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task ended %s, want canceled", task.Status.State)
	}
	select {
	case <-rig.src.stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the watch was left open")
	}
}

// TestAMessageIntoAWatchingTask is answered in the task, which goes on
// watching.
func TestAMessageIntoAWatchingTask(t *testing.T) {
	rig := newWatchRig(t, WithHoldForWatches(), WithDeliverWhileBusy())
	task := rig.send(t, userMessage("go"))
	first := rig.held(t, task.ID, nil)
	rig.send(t, a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.TextPart{Text: "also"}))
	second := rig.held(t, task.ID, first)
	rig.src.send(t, "e1")
	third := rig.held(t, task.ID, second)
	if got, want := answers(third), []string{"answered go", "answered also", "woke e1"}; !slices.Equal(got, want) {
		t.Errorf("artifacts = %q, want %q", got, want)
	}
	rig.src.end <- nil
	if task := finalTask(t, rig.h, task.ID); task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task ended %s", task.Status.State)
	}
}

// TestAnEventForAParkedWatchingTask waits for the answer to the task's
// question, and the answer's run reads it.
func TestAnEventForAParkedWatchingTask(t *testing.T) {
	rig := newWatchRig(t, WithHoldForWatches())
	res, err := rig.h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: declaring("confirm", "ask")})
	if err != nil {
		t.Fatal(err)
	}
	task := res.(*a2a.Task)
	if task.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("task = %s, want input-required", task.Status.State)
	}
	rig.src.send(t, "e1")
	rig.send(t, a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.DataPart{Data: map[string]any{"type": "function_call_output", "call_id": waitingOn(t, task), "output": "yes"}}))
	held := rig.held(t, task.ID, nil)
	if got, want := answers(held), []string{"woke e1"}; !slices.Equal(got, want) {
		t.Errorf("artifacts = %q, want %q: the event read by the answer's run", got, want)
	}
	rig.src.end <- nil
	if task := finalTask(t, rig.h, task.ID); task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task ended %s", task.Status.State)
	}
}

// TestATerminatingResultDoesNotWaitOnAWatch: no event starts a run after
// one, so the task ends with it.
func TestATerminatingResultDoesNotWaitOnAWatch(t *testing.T) {
	rig := newWatchRig(t, WithHoldForWatches())
	close(rig.gate)
	task := finalTask(t, rig.h, rig.send(t, userMessage("finish")).ID)
	if task.Status.State != a2a.TaskStateCompleted || taskText(task) != "bye" {
		t.Errorf("task = %s %q, want completed with the terminating output", task.Status.State, taskText(task))
	}
}

// TestAWatchItsSessionClosedIsNotListed as one that ended during the
// task, and one without consent is not either.
func TestAWatchItsSessionClosedIsNotListed(t *testing.T) {
	rig := newWatchRig(t)
	a := agentturn.New(agentturn.Config{Model: watchModel{}, ToolRecorder: func(context.Context, *agenttool.Record) error { return nil }})
	for id, consent := range map[string]string{"with": agenttool.ConsentConfig, "without": ""} {
		if err := a.Watch(context.Background(), agentturn.WatchedSource{ID: id, Src: rig.src, Consent: consent}); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Unwatch(context.Background(), "without"); err != nil {
		t.Fatal(err)
	}
	if err := a.CloseEvents(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := watchEndedText(a); got != "" {
		t.Errorf("watchEndedText = %q, want none", got)
	}
}

func TestHeldText(t *testing.T) {
	for _, tc := range []struct {
		tasks, watches int
		want           []string
	}{
		{1, 0, []string{"is waiting on 1 task it", "that work has ended. Cancel the task to stop it."}},
		{2, 0, []string{"is waiting on 2 tasks", "Cancel the task to stop them."}},
		{0, 1, []string{"is watching 1 event source(s); what it answers next follows. Cancel the task to stop it."}},
		{0, 2, []string{"is watching 2 event source(s);", "Cancel the task to stop them."}},
		{2, 1, []string{"is waiting on 2 tasks it started in the background and watching 1 event source(s);", "Cancel the task to stop them."}},
	} {
		got := heldText(tc.tasks, tc.watches)
		for _, want := range tc.want {
			if !strings.Contains(got, want) {
				t.Errorf("heldText(%d, %d) = %q, want it to say %q", tc.tasks, tc.watches, got, want)
			}
		}
	}
}

func TestTheCardDeclaresTheExtension(t *testing.T) {
	ext := AgentCard(context.Background(), agentturn.Config{Model: watchModel{}}, "", "").Capabilities.Extensions
	if len(ext) != 1 || ext[0].URI != ExtensionURI || ext[0].Required {
		t.Fatalf("extensions = %+v, want this package's, not required", ext)
	}
	for _, key := range []string{MetaHeld, MetaPendingCalls, MetaEscalatedCalls, MetaIncomplete, MetaStopped, MetaWatchEnded} {
		if !strings.Contains(ext[0].Description, key) {
			t.Errorf("the description does not name %s: %q", key, ext[0].Description)
		}
	}
}
