package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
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

// takes makes the call under ctx where tasks are taken, with an inbox.
func (f *following) takes(ctx context.Context) *following {
	var local agenttool.LocalTasks
	ctx = agenttool.ContextWithEvents(agenttool.ContextWithTasks(ctx, &local), f.sink)
	go func() {
		defer close(f.done)
		f.res, f.err = f.tool.Execute(ctx, agenttool.Call{ID: "c1", Args: followArgs, OnUpdate: f.update})
	}()
	return f
}

// taken is the task the call returned, the agent having said nothing.
func (f *following) taken() agenttool.Task {
	f.t.Helper()
	if _, err := f.end(); err != nil || f.res.Task == nil {
		f.t.Fatalf("result = %+v, %v, want the task handed back", f.res, err)
	}
	return f.res.Task
}

// atOnceText is what a call handed back as soon as its task was named says.
func atOnceText(id string) string {
	return fmt.Sprintf("[agent %q has the message and is working on it: task %q. Its answer follows by itself as this call's late result; cancelling this call's task stops it.]", "Remote", id)
}

// saidNothingLost fails if the result or the task says a connection was lost.
func saidNothingLost(t *testing.T, res agenttool.Result) {
	t.Helper()
	if want := atOnceText(res.Task.ID()); res.Output.Text != want {
		t.Errorf("text = %q, want %q", res.Output.Text, want)
	}
	st, err := res.Task.State(context.Background())
	if want := "followed in the background: the agent has the message and is working on it"; err != nil || st.Message != want {
		t.Errorf("state = %+v, %v, want %q", st, err, want)
	}
}

func completedWith(t *testing.T, task agenttool.Task, want string) {
	t.Helper()
	if st := ended(t, task); st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != want {
		t.Errorf("task = %+v, result %+v, want %q", st, st.Result, want)
	}
}

func TestHandBackReturnsWhileTheAgentWorks(t *testing.T) {
	f := newFollowing(t, WithHandBack()).takes(context.Background())
	task := f.taken()
	id := f.res.Details.(TaskInfo).TaskID
	if id == "" || task.ID() != string(id) || state(t, f.tool.client, id) != a2a.TaskStateWorking {
		t.Errorf("task %q, details %+v, want the working A2A task", task.ID(), f.res.Details)
	}
	saidNothingLost(t, f.res)
	f.art("m1", "the answer")
	f.complete()
	completedWith(t, task, "the answer")
}

// atOnce is an agent whose first event is its whole answer: a message, or a
// task's final status.
type atOnce struct{ message bool }

func (s atOnce) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	if s.message {
		return q.Write(ctx, a2a.NewMessage(a2a.MessageRoleAgent, a2a.TextPart{Text: "hi"}))
	}
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "hi"}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (atOnce) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error { return nil }

func TestHandBackOfAnAnswerGivenAtOnceIsNoTask(t *testing.T) {
	for _, tc := range []struct {
		name               string
		message, streaming bool
	}{
		{"a message", true, true},
		{"a message, not streamed", true, false},
		{"a final first event", false, true},
		{"a final first event, not streamed", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, card := serve(t, atOnce{tc.message}, &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: tc.streaming}})
			var local agenttool.LocalTasks
			res, err := New(client, card, WithHandBack()).Execute(agenttool.ContextWithTasks(context.Background(), &local), agenttool.Call{ID: "c1", Args: followArgs})
			if err != nil || res.Task != nil || res.Output.Text != "hi" {
				t.Errorf("result = %+v, %v, want the answer and no task", res, err)
			}
		})
	}
}

// asksPlainly is an agent that sends no held status: it says something, asks
// for a colour once release closes, and paints with the reply.
type asksPlainly struct{ release <-chan struct{} }

func (s asksPlainly) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	say := func(state a2a.TaskState, text string) error {
		var msg *a2a.Message
		if text != "" {
			msg = a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: text})
		}
		ev := a2a.NewStatusUpdateEvent(rc, state, msg)
		ev.Final = state != a2a.TaskStateWorking
		return q.Write(ctx, ev)
	}
	if rc.StoredTask != nil {
		// Not a status first: the stored task still shows the question.
		if err := q.Write(ctx, a2a.NewArtifactEvent(rc, a2a.TextPart{Text: "mixing"})); err != nil {
			return err
		}
		if err := say(a2a.TaskStateWorking, ""); err != nil {
			return err
		}
		return say(a2a.TaskStateCompleted, "painted "+partsText(rc.Message.Parts))
	}
	if err := q.Write(ctx, a2a.NewSubmittedTask(rc, rc.Message)); err != nil {
		return err
	}
	if err := q.Write(ctx, a2a.NewArtifactEvent(rc, a2a.TextPart{Text: "some say red"})); err != nil {
		return err
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return say(a2a.TaskStateInputRequired, "which colour?")
}

func (asksPlainly) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error {
	return nil
}

func TestAQuestionAfterTheHandBackIsRepliedToOnItsTask(t *testing.T) {
	t.Run("streamed", func(t *testing.T) { questionThenReply(t, true) })
	t.Run("not streamed", func(t *testing.T) { questionThenReply(t, false) })
}

func questionThenReply(t *testing.T, streaming bool) {
	release := make(chan struct{})
	client, card := serve(t, asksPlainly{release}, &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: streaming}})
	tool := New(client, card, WithHandBack(), WithPollInterval(MinPollInterval))
	var local agenttool.LocalTasks
	begun, err := tool.Execute(agenttool.ContextWithTasks(context.Background(), &local), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"paint"}`)})
	if err != nil || begun.Task == nil {
		t.Fatalf("result = %+v, %v, want a task", begun, err)
	}
	first := begun.Task
	close(release)
	st := ended(t, first)
	if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.HasSuffix(st.Result.Output.Text, "\n  | which colour?") {
		t.Fatalf("task = %+v, result %+v, want completed on the question", st, st.Result)
	}
	// What the agent made before the send was answered comes with that answer,
	// and what it made after with the end: once, in one or the other.
	if said := begun.Output.Text + st.Result.Output.Text; strings.Count(said, "some say red") != 1 {
		t.Fatalf("the call gave %q, want the artifact once", said)
	}
	res, err := tool.Execute(agenttool.ContextWithTasks(context.Background(), &local), agenttool.Call{ID: "c2", Args: json.RawMessage(`{"input":"blue"}`)})
	if err != nil {
		t.Fatal(err)
	}
	said := res.Output.Text
	if res.Task != nil {
		if res.Task.ID() != first.ID() {
			t.Errorf("task = %s, want %s", res.Task.ID(), first.ID())
		}
		st := ended(t, res.Task)
		if st.Status != agenttool.TaskCompleted || st.Result == nil {
			t.Fatalf("task = %+v", st)
		}
		said += st.Result.Output.Text
	} else if streaming {
		t.Errorf("result = %+v, want the task handed back", res)
	}
	// What the first call gave is not given again, and what the reply got is
	// given once.
	if strings.Contains(said, "some say red") || strings.Contains(said, "which colour?") || strings.Count(said, "mixing") != 1 || strings.Count(said, "painted blue") != 1 {
		t.Errorf("the reply got %q", said)
	}
}

func TestAnEscalationAfterTheHandBackIsAQuestionOfTheTask(t *testing.T) {
	release := make(chan struct{})
	client, card := serve(t, escalatingLater{askingLater{release: release}}, nil)
	// No WithTaskPermissions: the hand-back implies it.
	task := handed(t, New(client, card, WithHandBack(), WithAskCaller(), WithPollInterval(MinPollInterval)))
	close(release)
	key, _ := question(t, task)
	if call, ok := task.(agentturn.PermissionTask).Permission(key); !ok || call.CallID != "r1" {
		t.Errorf("permission = %+v, %v", call, ok)
	}
	if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), key, approve); err != nil {
		t.Fatal(err)
	}
	if st := ended(t, task); st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, `"approve":true`) {
		t.Errorf("task = %+v", st)
	}
}

func TestCancellingATaskHandedBackAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"subsession", []Option{WithHandBack()}},
		{"peer", []Option{WithHandBack(), WithoutCancelOnAbort()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFollowing(t, tc.opts...).takes(context.Background())
			task := f.taken()
			if err := task.Cancel(context.Background()); err != nil {
				t.Fatal(err)
			}
			if st := ended(t, task); st.Status != agenttool.TaskCancelled {
				t.Errorf("task = %+v, want cancelled", st)
			}
			waitFor(t, "tasks/cancel", func() bool { return f.agent.cancels.Load() == 1 })
		})
	}
}

func TestTheCallsContextDoesNotEndATaskHandedBackAtOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := newFollowing(t, WithHandBack()).takes(ctx)
	task := f.taken()
	cancel()
	f.art("m1", "later")
	f.complete()
	completedWith(t, task, "later")
	if n := f.agent.cancels.Load(); n != 0 {
		t.Errorf("tasks/cancel sent %d times", n)
	}
}

// releasedAgent works until release closes, and then answers "done".
type releasedAgent struct{ release <-chan struct{} }

func (s releasedAgent) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(rc, a2a.TaskStateWorking, nil)); err != nil {
		return err
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := q.Write(ctx, a2a.NewArtifactEvent(rc, a2a.TextPart{Text: "done"})); err != nil {
		return err
	}
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCompleted, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

func (releasedAgent) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error {
	return nil
}

// TestHandBackFromAnAgentThatDoesNotStream: message/send is told not to
// block, and the answer comes by tasks/get.
func TestHandBackFromAnAgentThatDoesNotStream(t *testing.T) {
	release := make(chan struct{})
	client, card := serve(t, releasedAgent{release}, &a2a.AgentCard{Name: "Remote"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var local agenttool.LocalTasks
	res, err := New(client, card, WithHandBack(), WithPollInterval(MinPollInterval)).Execute(agenttool.ContextWithTasks(ctx, &local), agenttool.Call{ID: "c1", Args: followArgs})
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v, %v, want the task handed back", res, err)
	}
	saidNothingLost(t, res)
	close(release)
	completedWith(t, res.Task, "done")
}

func TestHandBackDoesNothingWhereNoTaskIsTaken(t *testing.T) {
	var local agenttool.LocalTasks
	taking := agenttool.ContextWithTasks(context.Background(), &local)
	for _, tc := range []struct {
		name      string
		ctx       context.Context
		streaming bool
		opts      []Option
	}{
		{"no tasks", context.Background(), true, nil},
		{"no tasks, not streamed", context.Background(), false, nil},
		{"blocking", taking, true, []Option{WithBlocking()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			client, card := serve(t, releasedAgent{release}, &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: tc.streaming}})
			tool := New(client, card, append(tc.opts, WithHandBack())...)
			var res agenttool.Result
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				res, err = tool.Execute(tc.ctx, agenttool.Call{ID: "c1", Args: followArgs})
			}()
			select {
			case <-done:
				t.Fatalf("the call did not wait: %+v, %v", res, err)
			case <-time.After(200 * time.Millisecond):
			}
			close(release)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the call did not end")
			}
			if err != nil || res.Task != nil || res.Output.Text != "done" {
				t.Errorf("result = %+v, %v", res, err)
			}
		})
	}
}

func TestATaskHandedBackAtOnceIsFoundAgain(t *testing.T) {
	f := newFollowing(t, WithHandBack()).takes(context.Background())
	first := f.taken()
	found, err := agenttool.ResumeTaskOf(context.Background(), f.tool, agenttool.Background{ID: first.ID()})
	if err != nil || found.ID() != first.ID() {
		t.Fatalf("found = %v, %v", found, err)
	}
	f.art("m1", "the answer")
	f.complete()
	completedWith(t, found, "the answer")
	completedWith(t, first, "the answer")
}

// saysThenWorks says it is looking, calls work, and then answers with the
// user's messages it was sent.
type saysThenWorks struct{}

func (saysThenWorks) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	for _, item := range req.Input {
		if _, ok := item.(*openresponses.FunctionCallOutput); ok {
			return worksThenReads{}.CreateStream(ctx, req, sink)
		}
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	m, err := em.Message(openresponses.PhaseCommentary)
	if err != nil {
		return err
	}
	if err := m.Text("looking"); err != nil {
		return err
	}
	if err := m.Close(); err != nil {
		return err
	}
	w, err := em.FunctionCall("", "work")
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

// TestATaskHandedBackAtOnceIsSteered: Steer reaches the working agent by the
// task's ID.
func TestATaskHandedBackAtOnceIsSteered(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	work := agenttool.New("work", "works until released", func(ctx context.Context, _ struct{}) (string, error) {
		close(entered)
		<-release
		return "worked", nil
	})
	exec := fronta2a.New(agentturn.Config{Name: "Worker", Model: saysThenWorks{}, Tools: []agenttool.Tool{work}}, fronta2a.WithDeliverWhileBusy())
	card := &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	expose(t, a2asrv.NewJSONRPCHandler(exec.RequestHandler()), card)
	client, err := dial(card, a2aclient.WithInterceptors(ObserveEndpoint()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	releaseWork := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseWork)
	var local agenttool.LocalTasks
	res, err := New(client, card, WithHandBack()).Execute(agenttool.ContextWithTasks(context.Background(), &local), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"lint the repo"}`)})
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v, %v, want the task handed back", res, err)
	}
	saidNothingLost(t, res)
	<-entered
	if _, err := Steer(context.Background(), client, TaskInfo{TaskID: a2a.TaskID(res.Task.ID())}, a2a.TextPart{Text: "also check the cache"}); err != nil {
		t.Fatalf("steer: %v", err)
	}
	releaseWork()
	completedWith(t, res.Task, "read: lint the repo | also check the cache")
}
