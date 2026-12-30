package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// heldAtTheEnd is a task store that keeps the A2A server at the last event of
// a task's first run, its question saved and the run still the server's, until
// a cancel has read the task: the cancel then meets a run that is over.
type heldAtTheEnd struct {
	taskStore
	saved, read chan struct{}
	first, once sync.Once
}

func (s *heldAtTheEnd) Save(ctx context.Context, task *a2a.Task, ev a2a.Event, prev *a2a.Task, v a2a.TaskVersion) (a2a.TaskVersion, error) {
	version, err := s.taskStore.Save(ctx, task, ev, prev, v)
	if task.Status.State == a2a.TaskStateInputRequired {
		s.first.Do(func() {
			close(s.saved)
			<-s.read
		})
	}
	return version, err
}

func (s *heldAtTheEnd) Get(ctx context.Context, id a2a.TaskID) (*a2a.Task, a2a.TaskVersion, error) {
	select {
	case <-s.saved:
		s.once.Do(func() { close(s.read) })
	default:
	}
	return s.taskStore.Get(ctx, id)
}

// TestACancelThatMeetsAFinishedRun: a2a-go hands a cancel that arrives before
// it has let go of a finished run to that run, whose end is the question it
// stopped for. The caller's word stands: the task is canceled, in the store
// too, and its call settled once.
func TestACancelThatMeetsAFinishedRun(t *testing.T) {
	store, log := &MemoryStore{}, &runLog{}
	tasks := &heldAtTheEnd{saved: make(chan struct{}), read: make(chan struct{})}
	h := New(agentturn.Config{Model: callsThenDone{"remote"}}, WithConversationStore(store), WithCallerTools(remoteTool), WithRecorderFor(log.attach)).
		RequestHandler(a2asrv.WithTaskStore(tasks))
	msg := userMessage("go")
	msg.ContextID = "c1"
	sent := make(chan *a2a.Task, 1)
	go func() {
		res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: msg})
		if err != nil {
			t.Errorf("send: %v", err)
		}
		task, _ := res.(*a2a.Task)
		sent <- task
	}()
	<-tasks.saved
	var id a2a.TaskID
	tasks.mu.Lock()
	for task := range tasks.tasks {
		id = task
	}
	tasks.mu.Unlock()
	got, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: id})
	if err != nil || got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("cancel = %+v, %v, want the task canceled", got, err)
	}
	<-sent
	if task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: id}); err != nil || task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("the task afterwards = %+v, %v", task, err)
	}
	if tr, _ := store.Load(context.Background(), "c1"); len(unanswered(tr)) != 0 || log.count() != 2 {
		t.Errorf("%d calls unanswered after %d runs, want none after the task's and one that settles", len(unanswered(tr)), log.count())
	}
}

// TestACancelOfARunThatHasJustAsked: a cancel that comes once the run stopped
// for the caller's answer, and before the executor let go of it, finds the run
// registered and nothing left in it to stop. Its call is settled all the same,
// so the conversation goes on and does not ask for the answer again.
func TestACancelOfARunThatHasJustAsked(t *testing.T) {
	store, log := &MemoryStore{}, &runLog{}
	// named is the task, once its caller was told of it, and asked is closed
	// when its run stopped for an answer.
	named, asked := make(chan a2a.TaskID, 1), make(chan struct{})
	h := New(agentturn.Config{Model: callsThenDone{"remote"}}, WithConversationStore(store), WithCallerTools(remoteTool),
		WithRecorderFor(func(ctx context.Context, id string, a *agentturn.Agent) (context.Context, func(), error) {
			first := log.count() == 0
			rctx, detach, err := log.attach(ctx, id, a)
			return rctx, func() {
				if first {
					// The run is over and saved, and the record lets go of it only
					// once the cancel has stopped it.
					close(asked)
					<-ctx.Done()
				}
				detach()
			}, err
		})).RequestHandler()
	msg := userMessage("go")
	msg.ContextID = "c1"
	sent := make(chan error, 1)
	go func() {
		first := true
		for ev, err := range h.OnSendMessageStream(context.Background(), &a2a.MessageSendParams{Message: msg}) {
			if err != nil {
				sent <- err
				return
			}
			if first {
				named <- ev.TaskInfo().TaskID
				first = false
			}
		}
		sent <- nil
	}()
	id := <-named
	<-asked
	if got, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: id}); err != nil || got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("cancel = %+v, %v, want the task canceled", got, err)
	}
	if err := <-sent; err != nil {
		t.Errorf("send: %v", err)
	}
	if tr, _ := store.Load(context.Background(), "c1"); len(unanswered(tr)) != 0 {
		t.Errorf("the conversation still holds %d unanswered call(s)", len(unanswered(tr)))
	}
	if waiting, _ := store.LoadWaiting(context.Background(), "c1"); waiting != "" {
		t.Errorf("the conversation still waits on %q", waiting)
	}
	next := userMessage("again")
	next.ContextID = "c1"
	if res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: next}); err != nil || res.(*a2a.Task).Status.State != a2a.TaskStateCompleted {
		t.Errorf("the conversation's next message = %+v, %v, want it run", res, err)
	}
}

// TestAMessageThatMeetsItsTasksCancel: a message on a task whose cancel holds
// the conversation, settling its calls, waits for it and finds the task
// canceled. Refused as on a busy conversation it would fail the task, which
// the cancel is then told it could not cancel.
func TestAMessageThatMeetsItsTasksCancel(t *testing.T) {
	store := &MemoryStore{}
	var exec *Executor
	q := &capture{}
	ran := make(chan error, 1)
	attached := 0
	exec = New(agentturn.Config{Model: callsThenDone{"remote"}}, WithConversationStore(store), WithCallerTools(remoteTool),
		WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
			if attached++; attached == 2 { // the cancel's settlement
				go func() {
					ran <- exec.Execute(context.Background(), &a2asrv.RequestContext{Message: userMessage("wait"), TaskID: "t1", ContextID: "c1"}, q)
				}()
				// Long enough for a refusal, which comes at once, to be seen;
				// one that comes later fails below.
				select {
				case err := <-ran:
					t.Errorf("the message ended while the cancel held the conversation: %v", err)
					ran <- err
				case <-time.After(50 * time.Millisecond):
				}
			}
			return ctx, nil, nil
		}))
	if err := exec.Execute(context.Background(), &a2asrv.RequestContext{Message: userMessage("go"), TaskID: "t1", ContextID: "c1"}, &capture{}); err != nil {
		t.Fatal(err)
	}
	stopped := &capture{}
	if err := exec.Cancel(context.Background(), &a2asrv.RequestContext{TaskID: "t1", ContextID: "c1"}, stopped); err != nil {
		t.Fatal(err)
	}
	if err := <-ran; err != nil {
		t.Errorf("the message = %v, want the task canceled", err)
	}
	for what, c := range map[string]*capture{"the cancel": stopped, "the message": q} {
		if len(c.events) != 1 || c.events[0].(*a2a.TaskStatusUpdateEvent).Status.State != a2a.TaskStateCanceled {
			t.Errorf("%s wrote %+v, want the task canceled", what, c.events)
		}
	}
}

// TestACancelThatNamesAnotherContext: a cancel finds the task's run by the
// task, and waits for it, whatever context it names.
func TestACancelThatNamesAnotherContext(t *testing.T) {
	for _, contextID := range []string{"", "another"} {
		t.Run("context "+contextID, func(t *testing.T) {
			entered := make(chan struct{})
			var over atomic.Bool
			wait := agenttool.NewFunc("wait", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				close(entered)
				<-ctx.Done()
				over.Store(true)
				return agenttool.Result{}, ctx.Err()
			})
			exec := New(agentturn.Config{Model: callsThenDone{"wait"}, Tools: []agenttool.Tool{wait}})
			ran := make(chan error, 1)
			go func() {
				ran <- exec.Execute(context.Background(), &a2asrv.RequestContext{Message: userMessage("go"), TaskID: "t1", ContextID: "c1"}, &capture{})
			}()
			<-entered
			q := &capture{}
			if err := exec.Cancel(context.Background(), &a2asrv.RequestContext{TaskID: "t1", ContextID: contextID}, q); err != nil {
				t.Fatal(err)
			}
			if !over.Load() || len(q.events) != 1 || q.events[0].(*a2a.TaskStatusUpdateEvent).Status.State != a2a.TaskStateCanceled {
				t.Errorf("run over %v, events %+v, want the run stopped and the task canceled once", over.Load(), q.events)
			}
			if err := <-ran; err != nil {
				t.Errorf("the run = %v", err)
			}
		})
	}
}

// cancelsWith is an A2A server that answers each cancel with err, and has the
// task in state.
type cancelsWith struct {
	a2asrv.RequestHandler
	err   error
	state a2a.TaskState
	asked int
}

func (h *cancelsWith) OnCancelTask(context.Context, *a2a.TaskIDParams) (*a2a.Task, error) {
	h.asked++
	return nil, fmt.Errorf("failed to cancel: %w", h.err)
}

func (h *cancelsWith) OnGetTask(_ context.Context, q *a2a.TaskQueryParams) (*a2a.Task, error) {
	return &a2a.Task{ID: q.ID, Status: a2a.TaskStatus{State: h.state}}, nil
}

// TestACancelIsPutToTheServerAFewTimes: a cancel is asked for again only while
// the task goes on, and no more than a few times; the caller is then told that
// the task is not canceled.
func TestACancelIsPutToTheServerAFewTimes(t *testing.T) {
	refused := errors.New("may not")
	for _, tc := range []struct {
		name     string
		err      error
		state    a2a.TaskState
		asked    int
		canceled bool
		is       error
		says     string
	}{
		{"always a run that is ending", a2a.ErrTaskNotCancelable, a2a.TaskStateInputRequired, maxCancelTries, false, a2a.ErrTaskNotCancelable, "the task is not canceled"},
		{"a task that completed", a2a.ErrTaskNotCancelable, a2a.TaskStateCompleted, 1, false, a2a.ErrTaskNotCancelable, "failed to cancel"},
		{"a run that found the task canceled", eventqueue.ErrQueueClosed, a2a.TaskStateCanceled, 1, true, nil, ""},
		{"another error", refused, a2a.TaskStateInputRequired, 1, false, refused, "may not"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := &cancelsWith{err: tc.err, state: tc.state}
			task, err := steering{RequestHandler: server}.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: "t1"})
			if server.asked != tc.asked || (task != nil) != tc.canceled || !errors.Is(err, tc.is) || err != nil && !strings.Contains(err.Error(), tc.says) {
				t.Errorf("asked %d times, %+v, %v", server.asked, task, err)
			}
		})
	}
}

// canceledOnce cancels the task, and checks that it is, once, on the stream of
// its events, and that nothing is left of it. It returns the conversation.
func canceledOnce(t *testing.T, exec *Executor, h a2asrv.RequestHandler, store *MemoryStore, id a2a.TaskID, events <-chan a2a.Event) agentturn.Transcript {
	t.Helper()
	task, err := h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: id})
	if err != nil || task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("cancel = %+v, %v, want the task canceled", task, err)
	}
	canceled := 0
	for ev := range events {
		if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Status.State == a2a.TaskStateCanceled {
			canceled++
		}
	}
	if canceled != 1 {
		t.Errorf("the stream said %d times that the task is canceled, want once", canceled)
	}
	tr, _ := store.Load(context.Background(), task.ContextID)
	if n := len(unanswered(tr)); n != 0 {
		t.Errorf("the conversation holds %d unanswered call(s)", n)
	}
	exec.mu.Lock()
	defer exec.mu.Unlock()
	if len(exec.busy) != 0 || len(exec.parks) != 0 || len(exec.cancels) != 0 {
		t.Errorf("the executor still holds %d conversations, %d parks and %d runs", len(exec.busy), len(exec.parks), len(exec.cancels))
	}
	return tr
}

// events streams msg to h, and gives its events until it ends.
func events(t *testing.T, h a2asrv.RequestHandler, msg *a2a.Message) <-chan a2a.Event {
	out := make(chan a2a.Event, 64)
	go func() {
		defer close(out)
		for ev, err := range h.OnSendMessageStream(as("a-token"), &a2a.MessageSendParams{Message: msg}) {
			if err != nil {
				t.Errorf("the stream: %v", err)
				return
			}
			out <- ev
		}
	}()
	return out
}

var aliceAsks = WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"}))

// TestACancelAsTheTaskIsHandedOn: a cancel between the sender's run and the
// receiver's stops the task, and the receiver's model is not asked; one while
// the receiver works stops the receiver.
func TestACancelAsTheTaskIsHandedOn(t *testing.T) {
	transfer := agenttool.NewFunc("transfer", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "transferred"}, Terminate: true}, nil
	})
	for _, working := range []bool{false, true} {
		t.Run(fmt.Sprintf("the receiver works %v", working), func(t *testing.T) {
			at := make(chan struct{})
			wait := agenttool.NewFunc("wait", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				close(at)
				<-ctx.Done()
				return agenttool.Result{}, ctx.Err()
			})
			model := &countingModel{inner: callsEveryTool{}}
			receiver := agentturn.Config{Name: "receiver", Model: model, Tools: []agenttool.Tool{wait}, BeforeTurn: func(context.Context, agentturn.TurnStartInfo) (openresponses.Items, error) {
				return openresponses.Items{openresponses.DeveloperText("You are the receiver.")}, nil
			}}
			store := &MemoryStore{}
			exec := New(agentturn.Config{Model: callsThenDone{"transfer"}, Tools: []agenttool.Tool{transfer}}, aliceAsks, WithConversationStore(store),
				WithHandoff(func(ctx context.Context, _ *agentturn.RunEnd, _ []*agentturn.ToolEnd) (agentturn.Config, bool) {
					if !working {
						close(at)
						<-ctx.Done()
					}
					return receiver, true
				}))
			h := exec.RequestHandler()
			stream := events(t, h, userMessage("go"))
			id := (<-stream).TaskInfo().TaskID
			<-at
			canceledOnce(t, exec, h, store, id, stream)
			if asked := model.count() > 0; asked != working {
				t.Errorf("the receiver's model was asked %v", asked)
			}
		})
	}
}

// TestACancelOfAHeldTaskIsSaidOnce: a cancel of a task held for its agent's
// background work has ended that work by the time it is answered, and says once
// that the task is canceled.
func TestACancelOfAHeldTaskIsSaidOnce(t *testing.T) {
	model, stopped, store := &worksOnce{}, make(chan struct{}), &MemoryStore{}
	exec := New(agentturn.Config{Model: model, Tools: []agenttool.Tool{backgroundWork(nil, stopped)}, Tasks: true}, aliceAsks, WithConversationStore(store))
	h := exec.RequestHandler()
	stream := events(t, h, userMessage("go"))
	var id a2a.TaskID
	for ev := range stream {
		id = ev.TaskInfo().TaskID
		if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Status.Message != nil && st.Status.Message.Metadata[MetaHeld] != nil {
			break
		}
	}
	canceledOnce(t, exec, h, store, id, stream)
	select {
	case <-stopped:
	default:
		t.Error("the agent's work goes on after the cancel was answered")
	}
	if got := len(model.seen()); got != 2 {
		t.Errorf("the model was asked %d times, want 2: no run follows the work's end", got)
	}
}

// heldBack is a task store that keeps the next save back until free is closed,
// once armed: a message the A2A server let through, and has not handed on.
type heldBack struct {
	taskStore
	armed       atomic.Bool
	holds, free chan struct{}
}

func (s *heldBack) Save(ctx context.Context, task *a2a.Task, ev a2a.Event, prev *a2a.Task, v a2a.TaskVersion) (a2a.TaskVersion, error) {
	if s.armed.CompareAndSwap(true, false) {
		close(s.holds)
		<-s.free
	}
	return s.taskStore.Save(ctx, task, ev, prev, v)
}

// TestAnApprovalAndACancel: an approval the cancel overtakes runs nothing; one
// whose call runs already has that stopped. The task is canceled either way.
func TestAnApprovalAndACancel(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("the call runs %v", running), func(t *testing.T) {
			var ran atomic.Int32
			entered := make(chan struct{})
			deploy := agenttool.NewFunc("deploy", "", json.RawMessage(`{"type":"object"}`), func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				ran.Add(1)
				close(entered)
				<-ctx.Done()
				return agenttool.Result{}, ctx.Err()
			})
			ask := func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
				return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "deploys are asked"}, nil
			}
			tasks := &heldBack{holds: make(chan struct{}), free: make(chan struct{})}
			store, attached := &MemoryStore{}, 0
			exec := New(agentturn.Config{Model: callsThenDone{"deploy"}, Tools: []agenttool.Tool{deploy}, BeforeToolCall: ask}, aliceAsks, WithEscalation(), WithConversationStore(store),
				WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
					if attached++; attached == 2 && !running { // the cancel's settlement
						close(tasks.free)
					}
					return ctx, nil, nil
				}))
			h := exec.RequestHandler(a2asrv.WithTaskStore(tasks))
			res, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: userMessage("go")})
			if err != nil {
				t.Fatal(err)
			}
			task := res.(*a2a.Task)
			tasks.armed.Store(true)
			stream := events(t, h, approval(task, waitingOn(t, task), true))
			<-tasks.holds
			want := int32(0)
			if running {
				close(tasks.free)
				<-entered
				want = 1
			}
			canceledOnce(t, exec, h, store, task.ID, stream)
			if got := ran.Load(); got != want {
				t.Errorf("the call ran %d times, want %d", got, want)
			}
		})
	}
}

// TestAnEndedTasksAgentRunsNoMore: background work that ends once the agent was
// stopped, and before its tasks are closed, has its late result start one more
// run. The agent goes with the task, and that run with it.
func TestAnEndedTasksAgentRunsNoMore(t *testing.T) {
	release, again, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
	model := &countingModel{inner: &worksOnce{}}
	agent := agentturn.New(agentturn.Config{Model: model, Tools: []agenttool.Tool{backgroundWork(release, make(chan struct{}))}, Tasks: true,
		BeforeTurn: func(ctx context.Context, _ agentturn.TurnStartInfo) (openresponses.Items, error) {
			if model.count() == 2 { // the late result's run
				close(again)
				<-ctx.Done()
				close(ended)
				return nil, ctx.Err()
			}
			return nil, nil
		}})
	if _, err := agent.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	agent.Abort()
	close(release)
	<-again
	New(agentturn.Config{Model: model}).closeTasks(context.Background(), agent)
	select {
	case <-ended:
	default:
		t.Error("the agent's run goes on after its task ended")
	}
	if agent.State().Running || model.count() != 2 {
		t.Errorf("running %v, the model asked %d times, want 2", agent.State().Running, model.count())
	}
}

// TestACancelOfATaskThatHasAnswered: a cancel that comes once the task's run has
// ended with an answer, recorded and stored, and before the task says completed,
// finds nothing to stop. The task completes, and the caller is told that it is not
// canceled, as one whose cancel came a moment later is.
func TestACancelOfATaskThatHasAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, log := &MemoryStore{}, &runLog{}
		var h a2asrv.RequestHandler
		var id atomic.Value
		canceled := make(chan error, 1)
		h = New(agentturn.Config{Model: callsThenDone{}}, WithConversationStore(store),
			WithRecorderFor(func(ctx context.Context, contextID string, a *agentturn.Agent) (context.Context, func(), error) {
				rctx, detach, err := log.attach(ctx, contextID, a)
				return rctx, func() {
					// The run is over and stored. The cancel does all it can now.
					go func() {
						_, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: id.Load().(a2a.TaskID)})
						canceled <- err
					}()
					synctest.Wait()
					detach()
				}, err
			})).RequestHandler()
		msg := userMessage("go")
		msg.ContextID = "c1"
		var last a2a.Event
		for ev, err := range h.OnSendMessageStream(context.Background(), &a2a.MessageSendParams{Message: msg}) {
			if err != nil {
				t.Fatal(err)
			}
			id.Store(ev.TaskInfo().TaskID)
			last = ev
		}
		if tr, _ := store.Load(context.Background(), "c1"); len(tr) == 0 || log.last().reason != agentturn.ReasonDone {
			t.Fatalf("the conversation holds %d items after a run that ended %s, want the answer kept", len(tr), log.last().reason)
		}
		if st, ok := last.(*a2a.TaskStatusUpdateEvent); !ok || st.Status.State != a2a.TaskStateCompleted {
			t.Errorf("the stream ended with %+v, want the task completed", last)
		}
		if err := <-canceled; !errors.Is(err, a2a.ErrTaskNotCancelable) {
			t.Errorf("cancel = %v, want %v", err, a2a.ErrTaskNotCancelable)
		}
		if task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: id.Load().(a2a.TaskID)}); err != nil || task.Status.State != a2a.TaskStateCompleted {
			t.Errorf("the task afterwards = %+v, %v", task, err)
		}
	})
}

// saidStates are the states a run or a cancel wrote.
func saidStates(q *capture) (out []a2a.TaskState) {
	for _, ev := range q.events {
		if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
			out = append(out, st.Status.State)
		}
	}
	return out
}

// TestACancelBeforeTheStatusOfATaskThatHasAnswered: the conversation is free
// before the task says completed. A cancel between the two finds no run and
// nothing to settle, and does not say canceled beside it.
func TestACancelBeforeTheStatusOfATaskThatHasAnswered(t *testing.T) {
	exec := New(agentturn.Config{Model: callsThenDone{}})
	cq := &capture{}
	q := &probe{at: func(ev a2a.Event) {
		if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Status.State == a2a.TaskStateCompleted {
			working := &a2a.Task{ID: "t1", ContextID: "c1", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}
			if err := exec.Cancel(context.Background(), &a2asrv.RequestContext{TaskID: "t1", ContextID: "c1", StoredTask: working}, cq); err != nil {
				t.Error(err)
			}
		}
	}}
	if err := exec.Execute(context.Background(), &a2asrv.RequestContext{Message: userMessage("go"), TaskID: "t1", ContextID: "c1"}, q); err != nil {
		t.Fatal(err)
	}
	want := []a2a.TaskState{a2a.TaskStateWorking, a2a.TaskStateCompleted}
	if got := saidStates(&q.capture); !slices.Equal(got, want) || len(cq.events) != 0 {
		t.Errorf("the run wrote %v and the cancel %v, want %v and nothing", got, saidStates(cq), want)
	}
	if len(exec.answered) != 0 {
		t.Errorf("the executor still holds %d tasks that have ended", len(exec.answered))
	}
}

// TestACancelAsTheTasksLastRunEnds: a cancel that finds the run once it is over,
// and before the executor takes the task for ended, has said canceled. The task
// says nothing else, here what its bound on handoffs would have it say.
func TestACancelAsTheTasksLastRunEnds(t *testing.T) {
	transfer := agenttool.NewFunc("transfer", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "transferred"}, Terminate: true}, nil
	})
	cfg := agentturn.Config{Model: alwaysCalls{"transfer"}, Tools: []agenttool.Tool{transfer}}
	store := &MemoryStore{}
	canceled := make(chan error, 1)
	ended := 0
	var exec *Executor
	exec = New(cfg, WithConversationStore(store), WithMaxHandoffs(1),
		WithHandoff(func(context.Context, *agentturn.RunEnd, []*agentturn.ToolEnd) (agentturn.Config, bool) {
			if ended++; ended == 2 {
				said := make(chan struct{})
				go func() {
					q := &probe{at: func(a2a.Event) { close(said) }}
					canceled <- exec.Cancel(context.Background(), &a2asrv.RequestContext{TaskID: "t1", ContextID: "c1"}, q)
				}()
				<-said
			}
			return cfg, true
		}))
	q := &capture{}
	if err := exec.Execute(context.Background(), &a2asrv.RequestContext{Message: userMessage("go"), TaskID: "t1", ContextID: "c1"}, q); err != nil {
		t.Fatal(err)
	}
	if err := <-canceled; err != nil {
		t.Error(err)
	}
	if got := saidStates(q); len(got) == 0 || got[len(got)-1] != a2a.TaskStateCanceled {
		t.Errorf("the run wrote %v, want it to end with %v", got, a2a.TaskStateCanceled)
	}
	if tr, _ := store.Load(context.Background(), "c1"); len(tr) == 0 || len(unanswered(tr)) != 0 {
		t.Errorf("the conversation holds %d items, %d of them unanswered calls", len(tr), len(unanswered(tr)))
	}
}
