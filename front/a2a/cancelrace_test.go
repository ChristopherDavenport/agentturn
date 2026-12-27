package a2a

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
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
