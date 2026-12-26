package a2a

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// tapped is an executor whose queues keep what Tell writes to them, or,
// with fail set, refuse it, or, with stall set, say so there and block
// until the write's context ends.
type tapped struct {
	*Executor
	fail  error
	stall chan struct{}
	mu    sync.Mutex
	told  []string
}

func (x *tapped) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	return x.Executor.Execute(ctx, rc, tappedQueue{q, x})
}

func (x *tapped) messages() []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	return append([]string(nil), x.told...)
}

type tappedQueue struct {
	eventqueue.Queue
	x *tapped
}

func (q tappedQueue) Write(ctx context.Context, ev a2a.Event) error {
	if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Status.State == a2a.TaskStateWorking && st.Status.Message != nil && st.Status.Message.Metadata[MetaMessage] == true {
		if q.x.fail != nil {
			return q.x.fail
		}
		if q.x.stall != nil {
			q.x.stall <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		q.x.mu.Lock()
		q.x.told = append(q.x.told, partsText(st.Status.Message.Parts))
		q.x.mu.Unlock()
	}
	return q.Queue.Write(ctx, ev)
}

// callsSay calls "say" n times in one response, and then answers "done".
type callsSay int

func (n callsSay) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if _, asked := req.Input[len(req.Input)-1].(*openresponses.Message); asked {
		for range n {
			w, err := em.FunctionCall("", "say")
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
	for _, chunk := range []string{"d", "o", "n", "e"} {
		if err := w.Text(chunk); err != nil {
			return err
		}
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func sayTool(say func(context.Context) (agenttool.Result, error)) agenttool.Tool {
	return agenttool.NewFunc("say", "says", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return say(ctx)
	})
}

const hello = "halfway"

// TestTellsBesideAnAnswerStopAtTheLimit: two background tasks tell at once
// while the agent answers, and the task takes 32 messages.
func TestTellsBesideAnAnswerStopAtTheLimit(t *testing.T) {
	var mu sync.Mutex
	var refused []error
	say := sayTool(func(ctx context.Context) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(ctx context.Context) (agenttool.Result, error) {
			for range 20 {
				if err := Tell(ctx, hello); err != nil {
					mu.Lock()
					refused = append(refused, err)
					mu.Unlock()
				}
			}
			return agenttool.Text("said"), nil
		})
	})
	x := &tapped{Executor: New(agentturn.Config{Model: callsSay(2), Tools: []agenttool.Tool{say}, Tasks: true})}
	task := sendTask(t, a2asrv.NewHandler(x), userMessage("go"))
	if task.Status.State != a2a.TaskStateCompleted || !strings.Contains(taskText(task), "done") {
		t.Fatalf("task = %s %q", task.Status.State, taskText(task))
	}
	mu.Lock()
	defer mu.Unlock()
	if got := len(x.messages()); got != 32 || len(refused) != 8 {
		t.Fatalf("%d messages written and %d refused, want 32 and 8", got, len(refused))
	}
	if err := refused[0]; errors.Is(err, ErrNoListener) || !strings.Contains(err.Error(), "the limit") {
		t.Errorf("past the limit: %v", err)
	}
}

// TestAFailedWriteOfAMessageIsItsCallersAlone: the call has the error and
// the run goes on to its answer.
func TestAFailedWriteOfAMessageIsItsCallersAlone(t *testing.T) {
	broken := errors.New("queue broken")
	got := make(chan error, 1)
	say := sayTool(func(ctx context.Context) (agenttool.Result, error) {
		got <- Tell(ctx, hello)
		return agenttool.Text("said"), nil
	})
	x := &tapped{Executor: New(agentturn.Config{Model: callsSay(1), Tools: []agenttool.Tool{say}}), fail: broken}
	task := sendTask(t, a2asrv.NewHandler(x), userMessage("go"))
	if task.Status.State != a2a.TaskStateCompleted || taskText(task) != "done" {
		t.Errorf("task = %s %q, want the run's answer", task.Status.State, taskText(task))
	}
	if err := <-got; !errors.Is(err, broken) {
		t.Errorf("Tell = %v, want the write's error", err)
	}
}

// TestTellReachesOnlyACallerThatListens: a background task of an agent
// parked for its caller's answer, or of a task that ended, is refused, and
// the same context works again once the agent is resumed.
func TestTellReachesOnlyACallerThatListens(t *testing.T) {
	contexts := make(chan context.Context, 1)
	release := make(chan struct{})
	work := agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(ctx context.Context) (agenttool.Result, error) {
			contexts <- ctx
			select {
			case <-release:
				return agenttool.Text("worked"), nil
			case <-ctx.Done():
				return agenttool.Result{}, ctx.Err()
			}
		})
	})
	x := &tapped{Executor: New(agentturn.Config{Model: &worksThenAsks{calls: []string{"work", "remote"}}, Tools: []agenttool.Tool{work}, Tasks: true})}
	t.Cleanup(func() { _ = x.Close(context.Background()) })
	h := a2asrv.NewHandler(x)
	asked := sendTask(t, h, declaring("remote", "go"))
	if asked.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("task = %s, want input-required", asked.Status.State)
	}
	ctx := <-contexts
	if err := Tell(ctx, hello); !errors.Is(err, ErrNoListener) {
		t.Errorf("while the agent is parked: %v", err)
	}
	call := asked.Status.Message.Metadata[MetaPendingCalls].([]any)[0]
	answer := a2a.NewMessageForTask(a2a.MessageRoleUser, asked, a2a.DataPart{Data: map[string]any{"type": "function_call_output", "call_id": call, "output": "ran"}})
	if _, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: answer, Config: nonBlocking}); err != nil {
		t.Fatal(err)
	}
	state := func(ok func(a2a.TaskStatus) bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: asked.ID})
			if err == nil && ok(task.Status) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("task = %+v, %v", task, err)
			}
		}
	}
	// Held for the work: the answered run is going.
	state(func(s a2a.TaskStatus) bool { return s.Message != nil && s.Message.Metadata[MetaHeld] != nil })
	if err := Tell(ctx, hello); err != nil {
		t.Errorf("after the resume: %v", err)
	}
	if err := Tell(ctx, " \n"); err == nil {
		t.Error("a blank message was taken")
	}
	close(release)
	state(func(s a2a.TaskStatus) bool { return s.State == a2a.TaskStateCompleted })
	if err := Tell(ctx, hello); !errors.Is(err, ErrNoListener) {
		t.Errorf("after the task ended: %v", err)
	}
	if err := Tell(context.Background(), hello); !errors.Is(err, ErrNoListener) {
		t.Errorf("outside a served agent: %v", err)
	}
	if got := x.messages(); len(got) != 1 {
		t.Errorf("messages written = %q, want the one told while the caller listened", got)
	}
}

// TestAMessageNobodyReadsDoesNotHoldTheExecution: a background task's write
// blocks, and ends with the execution's context, so Execute returns.
func TestAMessageNobodyReadsDoesNotHoldTheExecution(t *testing.T) {
	got := make(chan error, 1)
	say := sayTool(func(ctx context.Context) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(ctx context.Context) (agenttool.Result, error) {
			got <- Tell(ctx, hello)
			return agenttool.Text("said"), nil
		})
	})
	x := &tapped{Executor: New(agentturn.Config{Model: callsSay(1), Tools: []agenttool.Tool{say}, Tasks: true}), stall: make(chan struct{}, 1)}
	q, err := eventqueue.NewInMemoryManager().GetOrCreate(context.Background(), "t1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- x.Execute(ctx, &a2asrv.RequestContext{Message: userMessage("go"), TaskID: "t1", ContextID: "c1"}, q)
	}()
	<-x.stall
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Execute is held by a message nobody reads")
	}
	if err := <-got; !errors.Is(err, context.Canceled) {
		t.Errorf("Tell = %v, want the execution's end", err)
	}
}

// TestTellRacingACancel: a background task tells while the task is canceled.
func TestTellRacingACancel(t *testing.T) {
	telling, done := make(chan context.Context, 1), make(chan struct{})
	say := sayTool(func(ctx context.Context) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(ctx context.Context) (agenttool.Result, error) {
			defer close(done)
			telling <- ctx
			// Past the limit too, until nobody listens or the agent's
			// tasks are closed.
			for ctx.Err() == nil && !errors.Is(Tell(ctx, hello), ErrNoListener) {
				time.Sleep(100 * time.Microsecond)
			}
			return agenttool.Text("said"), nil
		})
	})
	h := a2asrv.NewHandler(New(agentturn.Config{Model: callsSay(1), Tools: []agenttool.Tool{say}, Tasks: true}))
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("go"), Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	ctx := <-telling
	id := res.(*a2a.Task).ID
	if _, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: id}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the telling never ended")
	}
	task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: id})
	if err != nil || task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task = %+v, %v, want canceled", task, err)
	}
	if err := Tell(ctx, hello); !errors.Is(err, ErrNoListener) {
		t.Errorf("after the cancel: %v", err)
	}
}

// tellsWhenWoken calls "work", where it has it, for a message, and "say" in
// the run a late result or an event starts.
type tellsWhenWoken struct{}

func (tellsWhenWoken) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	last := req.Input[len(req.Input)-1]
	call := ""
	if out, ok := last.(*openresponses.FunctionCallOutput); ok {
		if _, late := openresponses.ItemLate(out); late {
			call = "say"
		}
	} else if _, woken := agenttool.EventOf(last); woken {
		call = "say"
	} else if len(req.Tools) > 1 {
		call = "work"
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
	if err := w.Text("ok"); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

// TestTellFromARunTheAgentStarts: a late result's run, and the run of an
// event of a source RecorderFor watches, on the context it was given.
func TestTellFromARunTheAgentStarts(t *testing.T) {
	for _, woken := range []string{"a late result", "an event"} {
		t.Run(woken, func(t *testing.T) {
			got := make(chan error, 1)
			tools := []agenttool.Tool{sayTool(func(ctx context.Context) (agenttool.Result, error) {
				got <- Tell(ctx, hello)
				return agenttool.Text("said"), nil
			})}
			src := &pushSource{ids: make(chan string), emitted: make(chan error, 1), end: make(chan error), stopped: make(chan struct{}, 1)}
			var opts []Option
			if woken == "an event" {
				opts = []Option{WithHoldForWatches(), WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
					return ctx, nil, a.Watch(ctx, agentturn.WatchedSource{ID: "gh", Src: src, Consent: agenttool.ConsentConfig})
				})}
			} else {
				tools = append(tools, agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
					return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(context.Context) (agenttool.Result, error) {
						time.Sleep(50 * time.Millisecond)
						return agenttool.Text("worked"), nil
					})
				}))
			}
			// A watch has consent to start a run only where it is recorded.
			cfg := agentturn.Config{Model: tellsWhenWoken{}, Tools: tools, Tasks: true, ToolRecorder: func(context.Context, *agenttool.Record) error { return nil }}
			h := a2asrv.NewHandler(New(cfg, opts...))
			res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("go"), Config: nonBlocking})
			if err != nil {
				t.Fatal(err)
			}
			if woken == "an event" {
				// Once the message's own run is over, so the event starts one.
				for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
					task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: res.(*a2a.Task).ID})
					if err == nil && task.Status.Message != nil && task.Status.Message.Metadata[MetaHeld] != nil {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("the task was never held: %+v, %v", task, err)
					}
				}
				src.send(t, "e1")
			}
			select {
			case err := <-got:
				if err != nil {
					t.Errorf("Tell = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the agent never told")
			}
			_, _ = h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: res.(*a2a.Task).ID})
		})
	}
}
