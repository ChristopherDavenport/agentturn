package a2a

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// pushed is an event source the test drives: each id sent is an event, and
// closing it ends the watch.
type pushed chan string

func (p pushed) Watch(ctx context.Context, _ string, sink agenttool.EventSink) error {
	for {
		select {
		case id, ok := <-p:
			if !ok {
				return nil
			}
			if err := sink.Emit(ctx, agenttool.EventOccurrence{ID: id, Name: "pull_request", Data: json.RawMessage(`{}`)}); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// wakesModel is a served agent's model: it answers an event "woke " and its
// id, and anything else "watching now".
type wakesModel struct{}

func (wakesModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	text := "watching now"
	if occ, ok := agenttool.EventOf(req.Input[len(req.Input)-1]); ok {
		text = "woke " + occ.ID
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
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
	return em.Complete()
}

// TestACallToAWatchingAgent, over the in-process join: the call returns
// with the task of an agent that watches, what the agent answers to each
// event arrives as a report, and the late result is the server's line that
// the watching ended.
func TestACallToAWatchingAgent(t *testing.T) {
	src := make(pushed)
	record := func(context.Context, *agenttool.Record) error { return nil }
	cfg := agentturn.Config{Name: "Watcher", Model: wakesModel{}, ToolRecorder: record}
	exec := fronta2a.New(cfg, fronta2a.WithHoldForWatches(), fronta2a.WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		return ctx, nil, a.Watch(ctx, agentturn.WatchedSource{ID: "gh", Source: "github pull_request", Src: src, Consent: agenttool.ConsentConfig})
	}))
	card := fronta2a.AgentCard(context.Background(), cfg, "", "")
	exposeOn(t, true, InProcessJSONRPC(exec.RequestHandler()), card)
	client, err := dial(card, a2aclient.WithInterceptors(ObserveEndpoint()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })

	a := agentturn.New(agentturn.Config{
		Model:        callerModel{},
		Tools:        []agenttool.Tool{New(client, card, WithName("worker"), WithPollInterval(MinPollInterval))},
		Tasks:        true,
		Events:       true,
		Consent:      func(context.Context, agentturn.ConsentCall) string { return agenttool.ConsentPerson },
		ToolRecorder: record,
	})
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	reports := make(chan map[string]string, 8)
	a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if end, ok := ev.(*agentturn.ItemEnd); ok {
			bare, _ := agentturn.Unhide(end.Item)
			if occ, ok := agenttool.EventOf(bare); ok {
				reports <- stringMembers(t, occ.Data)
			}
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	end, err := a.Prompt(ctx, openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	callID, out := outputOf(end.Items)
	if !strings.HasPrefix(out, "watching now") || !strings.Contains(out, "is watching for events; what it answers to one arrives as it comes; cancelling this call's task stops it.]") {
		t.Errorf("the call's output = %q, want the answer so far and that the agent watches", out)
	}
	task := a.Tasks()[callID]
	if task == nil {
		t.Fatalf("the agent holds tasks %v, want the call's", a.Tasks())
	}
	t.Cleanup(func() {
		_ = task.Cancel(context.Background())
		<-task.Done()
	})
	if st, _ := task.State(ctx); st.Message != "watching for events" {
		t.Errorf("the task's message = %q", st.Message)
	}
	for _, id := range []string{"e1", "e2"} {
		src <- id
		select {
		case data := <-reports:
			if data["text"] != "woke "+id {
				t.Errorf("report = %v, want what the agent answered to %s", data, id)
			}
		case <-ctx.Done():
			t.Fatalf("no report of %s", id)
		}
	}
	close(src)
	select {
	case <-task.Done():
	case <-ctx.Done():
		t.Fatal("the task never ended")
	}
	st, _ := task.State(ctx)
	if want := "The agent no longer watches github pull_request: ended."; st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != want {
		t.Errorf("the task ended %s with %+v, want completed saying %s", st.Status, st.Result, want)
	}
}

// heldSeen is an executor that says of each held status it writes.
type heldSeen struct {
	a2asrv.AgentExecutor
	held chan struct{}
}

func (e heldSeen) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	return e.AgentExecutor.Execute(ctx, reqCtx, heldQueue{q, e.held})
}

type heldQueue struct {
	eventqueue.Queue
	held chan struct{}
}

func (q heldQueue) Write(ctx context.Context, ev a2a.Event) error {
	err := q.Queue.Write(ctx, ev)
	if s, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && s.Status.Message != nil && s.Status.Message.Metadata[fronta2a.MetaHeld] != nil {
		q.held <- struct{}{}
	}
	return err
}

// TestACallThatNeverHandsBackAWatchingAgent gets the whole answer, from
// the artifacts, and after it the completed status's note.
func TestACallThatNeverHandsBackAWatchingAgent(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"blocking", []Option{WithBlocking()}},
		{"no tasks on the call's context", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := make(pushed)
			cfg := agentturn.Config{Name: "Watcher", Model: wakesModel{}, ToolRecorder: func(context.Context, *agenttool.Record) error { return nil }}
			exec := fronta2a.New(cfg, fronta2a.WithHoldForWatches(), fronta2a.WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
				return ctx, nil, a.Watch(ctx, agentturn.WatchedSource{ID: "gh", Source: "github", Src: src, Consent: agenttool.ConsentConfig})
			}))
			served := heldSeen{exec, make(chan struct{}, 8)}
			client, card := serve(t, served, fronta2a.AgentCard(context.Background(), cfg, "", ""))
			tool := New(client, card, append([]Option{WithName("worker")}, tc.opts...)...)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			t.Cleanup(cancel)
			type ended struct {
				res agenttool.Result
				err error
			}
			done := make(chan ended, 1)
			go func() {
				res, err := tool.Execute(ctx, agenttool.Call{ID: "c", Args: json.RawMessage(`{"input":"go"}`)})
				done <- ended{res, err}
			}()
			held := func() {
				t.Helper()
				select {
				case <-served.held:
				case <-ctx.Done():
					t.Fatal("the task was never held")
				}
			}
			held()
			src <- "e1"
			held()
			close(src)
			e := <-done
			want := "watching now\n\nwoke e1\n\nThe agent no longer watches github: ended."
			if e.err != nil || e.res.Output.Text != want {
				t.Errorf("the call = %q, %v; want %q", e.res.Output.Text, e.err, want)
			}
		})
	}
}

// holds serves a task that says it is held, on what the MetaHeld object
// says, and then completes.
type holds map[string]any

func (h holds) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "held"})
	msg.SetMeta(fronta2a.MetaHeld, map[string]any(h))
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, msg)); err != nil {
		return err
	}
	done := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateCompleted, nil)
	done.Final = true
	return q.Write(ctx, done)
}

func (holds) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error { return nil }

// TestWhatAHandedBackCallSaysItsTaskWaitsOn, by the two counts.
func TestWhatAHandedBackCallSaysItsTaskWaitsOn(t *testing.T) {
	for _, tc := range []struct {
		name string
		held holds
		want string
	}{
		{"tasks", holds{"tasks": float64(1)}, "waits on work it started in the background. Its answer will follow as this call's late result; cancelling"},
		{"watches", holds{"tasks": float64(0), "watches": float64(2)}, " is watching for events; what it answers to one arrives as it comes; cancelling"},
		{"both", holds{"tasks": float64(1), "watches": float64(1)}, "waits on work it started in the background and is watching for events; what it answers to one arrives as it comes; cancelling"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, card := serve(t, tc.held, nil)
			a := agentturn.New(agentturn.Config{Model: relays{tool: "worker"}, Tools: []agenttool.Tool{New(client, card, WithName("worker"))}, Tasks: true})
			t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			end, err := a.Prompt(ctx, openresponses.UserText("go"))
			if err != nil {
				t.Fatal(err)
			}
			if _, out := outputOf(end.Items); !strings.Contains(out, tc.want) {
				t.Errorf("the call's output = %q, want it to say %q", out, tc.want)
			}
			if err := a.WaitForTasks(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestACompletedStatusThatIsANote: under MetaWatchEnded the status's text
// follows the answer from the artifacts and is not taken for it.
func TestACompletedStatusThatIsANote(t *testing.T) {
	const line = "The agent no longer watches a: ended."
	for _, tc := range []struct {
		name   string
		marker any
		// reported says the answer was given by a report before the end.
		reported bool
		want     string
	}{
		{"never reported", true, false, "answer\n\n" + line},
		{"all reported", true, true, line},
		{"no marker", nil, false, line},
		{"not the marker", "yes", false, line},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := a2a.NewMessage(a2a.MessageRoleAgent, a2a.TextPart{Text: line})
			status.SetMeta(fronta2a.MetaWatchEnded, tc.marker)
			o := &outcome{state: a2a.TaskStateCompleted, status: status, artifacts: []*a2a.Artifact{{ID: "1", Parts: a2a.ContentParts{a2a.TextPart{Text: "answer"}}}}}
			if tc.reported {
				o.markReported()
			}
			res, err := o.result()
			if err != nil {
				t.Fatal(err)
			}
			if res.Output.Text != tc.want {
				t.Errorf("result = %q, want %q", res.Output.Text, tc.want)
			}
		})
	}
}
