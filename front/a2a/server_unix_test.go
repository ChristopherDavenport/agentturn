//go:build unix

package a2a

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// lateTasks is a FileStore whose tasks' last saves wait a moment for closed, and
// tell whether it came first.
type lateTasks struct {
	*FileStore
	closed chan struct{}
	late   *atomic.Bool
}

func (l lateTasks) Tasks() a2asrv.TaskStore { return lateSaves{l.FileStore.Tasks(), l} }

type lateSaves struct {
	a2asrv.TaskStore
	l lateTasks
}

func (s lateSaves) Save(ctx context.Context, task *a2a.Task, ev a2a.Event, prev *a2a.Task, v a2a.TaskVersion) (a2a.TaskVersion, error) {
	if !underWay(task.Status.State) {
		select {
		case <-s.l.closed:
			s.l.late.Store(true)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return s.TaskStore.Save(ctx, task, ev, prev, v)
}

// TestAServersCloseWaitsForTheTasksEnd pins that a task Close ended has its last
// status in the store once Close has returned, though no request waits for it: a
// store closed next and opened again does not take a server that was stopped for
// one that was killed.
func TestAServersCloseWaitsForTheTasksEnd(t *testing.T) {
	model, dir := waitsForItsEnd{make(chan struct{})}, t.TempDir()
	store := lateTasks{openStore(t, dir), make(chan struct{}), new(atomic.Bool)}
	s := serveUnder(t, (*httptest.Server).Start, agentturn.Config{Model: model}, ServerOptions{}, WithConversationStore(store))
	blocking := false
	res, err := s.client(t).SendMessage(t.Context(), &a2a.MessageSendParams{Message: userMessage("go"), Config: &a2a.MessageSendConfig{Blocking: &blocking}})
	if err != nil {
		t.Fatal(err)
	}
	<-model.entered
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(store.closed)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	got, _, err := openStore(t, dir).Tasks().Get(t.Context(), res.(*a2a.Task).ID)
	if err != nil {
		t.Fatal(err)
	}
	if store.late.Load() || got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("the task is %s %q, saved after Close returned: %v; want it canceled, before", got.Status.State, taskText(got), store.late.Load())
	}
}

// heldTasks is a FileStore whose tasks are not saved as input-required before
// release is closed; saving is sent to as one is about to be.
type heldTasks struct {
	*FileStore
	saving, release chan struct{}
}

func (h heldTasks) Tasks() a2asrv.TaskStore { return heldSaves{h.FileStore.Tasks(), h} }

type heldSaves struct {
	a2asrv.TaskStore
	h heldTasks
}

func (s heldSaves) Save(ctx context.Context, task *a2a.Task, ev a2a.Event, prev *a2a.Task, v a2a.TaskVersion) (a2a.TaskVersion, error) {
	if task.Status.State == a2a.TaskStateInputRequired {
		s.h.saving <- struct{}{}
		<-s.h.release
	}
	return s.TaskStore.Save(ctx, task, ev, prev, v)
}

// TestAServersCloseWithAStreamOnAWaitingTask pins that Close returns nil, with
// all of a task saved, while a caller holds a stream it resubscribed with on a
// task that comes to wait for it, whether or not the agent is parked for the
// answer.
func TestAServersCloseWithAStreamOnAWaitingTask(t *testing.T) {
	for name, opts := range map[string][]Option{"the run over": nil, "the agent parked": {WithParkedFor(time.Minute)}} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			store := heldTasks{openStore(t, dir), make(chan struct{}, 1), make(chan struct{})}
			refund := agenttool.NewFunc("issue_refund", "moves money", json.RawMessage(`{"type":"object"}`),
				func(context.Context, agenttool.Call) (agenttool.Result, error) { return agenttool.Text("done"), nil })
			var attached, detached atomic.Int32
			record := func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
				attached.Add(1)
				return ctx, func() { detached.Add(1) }, nil
			}
			resubscribed := make(chan struct{})
			s := serveUnder(t, func(srv *httptest.Server) {
				next := srv.Config.Handler
				srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("Accept") == "text/event-stream" {
						defer close(resubscribed)
					}
					next.ServeHTTP(w, r)
				})
				srv.Start()
			}, agentturn.Config{Model: &worksThenAsks{calls: []string{"issue_refund"}}, Tools: []agenttool.Tool{refund}, BeforeToolCall: holds("issue_refund", "a person approves refunds")},
				ServerOptions{}, append(opts, WithEscalation(), WithConversationStore(store), WithRecorderFor(record))...)
			client := s.client(t)
			blocking := false
			res, err := client.SendMessage(t.Context(), &a2a.MessageSendParams{Message: userMessage("go"), Config: &a2a.MessageSendConfig{Blocking: &blocking}})
			if err != nil {
				t.Fatal(err)
			}
			id := res.(*a2a.Task).ID
			<-store.saving
			var last a2a.TaskState
			streamed := make(chan error, 1)
			go func() {
				for ev, err := range client.ResubscribeToTask(context.Background(), &a2a.TaskIDParams{ID: id}) {
					if err != nil {
						streamed <- err
						return
					}
					if u, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
						last = u.Status.State
					}
				}
				streamed <- nil
			}()
			// The stream is the server's, and the task's to answer, before
			// Close is called.
			time.Sleep(100 * time.Millisecond)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			closed := make(chan error, 1)
			go func() { closed <- s.Close(ctx) }()
			select {
			case err := <-closed:
				t.Fatalf("Close returned %v before the task was saved", err)
			case <-time.After(100 * time.Millisecond):
			}
			close(store.release)
			if err := <-closed; err != nil {
				t.Fatalf("Close = %v", err)
			}
			if a, d := attached.Load(), detached.Load(); a != d {
				t.Errorf("after Close, %d records attached and %d detached", a, d)
			}
			select {
			case <-resubscribed:
			case <-time.After(time.Second):
				t.Error("the stream's request was not answered")
			}
			if err := <-streamed; err != nil || last != a2a.TaskStateInputRequired {
				t.Errorf("the stream ended %v, at %q", err, last)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			got, _, err := openStore(t, dir).Tasks().Get(t.Context(), id)
			if err != nil || got.Status.State != a2a.TaskStateInputRequired {
				t.Errorf("the task saved = %+v, %v, want input-required", got, err)
			}
		})
	}
}
