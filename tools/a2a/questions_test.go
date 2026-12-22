package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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

// askingLater is a remote agent that holds its task open and then asks
// for a colour, and paints with the answer. It asks
// only once release closes, after the held status.
type askingLater struct{ release <-chan struct{} }

func (r askingLater) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	if reqCtx.StoredTask != nil {
		ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "painted " + partsText(reqCtx.Message.Parts)}))
		ev.Final = true
		return q.Write(ctx, ev)
	}
	if err := q.Write(ctx, a2a.NewSubmittedTask(reqCtx, reqCtx.Message)); err != nil {
		return err
	}
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "held"})
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, held)); err != nil {
		return err
	}
	select {
	case <-r.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateInputRequired, a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "which colour?"}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (askingLater) Cancel(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

// handed calls tool where tasks are taken and returns the task it hands
// back.
func handed(t *testing.T, tool agenttool.Tool) agenttool.Task {
	t.Helper()
	var local agenttool.LocalTasks
	ctx := agenttool.ContextWithTasks(context.Background(), &local)
	res, err := tool.Execute(ctx, agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"paint"}`)})
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	return res.Task
}

// question waits, on Changed, for task to ask.
func question(t *testing.T, task agenttool.Task) (string, agenttool.Elicitation) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		changed := task.(agenttool.TaskNotifier).Changed()
		st, err := task.State(context.Background())
		if err != nil || st.Status.Terminal() {
			t.Fatalf("state = %+v err = %v, want a question", st, err)
		}
		if st.Status == agenttool.TaskInputRequired {
			for k, q := range st.Questions {
				return k, q
			}
		}
		select {
		case <-changed:
		case <-timeout:
			t.Fatal("the task asked nothing")
		}
	}
}

func ended(t *testing.T, task agenttool.Task) agenttool.TaskState {
	t.Helper()
	select {
	case <-task.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the task did not end")
	}
	st, _ := task.State(context.Background())
	return st
}

func TestAHandedBackTaskEndsOnAQuestionItCannotCarry(t *testing.T) {
	release := make(chan struct{})
	close(release)
	client, card := serve(t, askingLater{release: release}, nil)
	task := handed(t, New(client, card, WithTaskPermissions(), WithPollInterval(MinPollInterval)))
	st := ended(t, task)
	var ire *InputRequiredError
	if st.Status != agenttool.TaskFailed || !errors.As(st.Err, &ire) || ire.Message != "which colour?" || len(st.Questions) != 0 {
		t.Errorf("task = %+v, want failed input-required at once", st)
	}
}

func TestAnAfterHandOffHookAnswersBesideTaskPermissions(t *testing.T) {
	release := make(chan struct{})
	client, card := serve(t, askingLater{release: release}, nil)
	listed := make(chan int, 1)
	var task agenttool.Task
	ready := make(chan struct{})
	hook := func(ctx context.Context, _ TaskInfo, _ *a2a.Message) ([]a2a.Part, error) {
		<-ready
		st, _ := task.State(ctx)
		listed <- len(st.Questions)
		return []a2a.Part{a2a.TextPart{Text: "green"}}, nil
	}
	task = handed(t, New(client, card, WithTaskPermissions(), WithInputRequiredAfterHandOff(), WithInputRequired(hook)))
	close(ready)
	close(release)
	st := ended(t, task)
	if st.Status != agenttool.TaskCompleted || st.Result.Output.Text != "painted green" {
		t.Fatalf("task = %+v, want the hook's answer", st)
	}
	if n := <-listed; n != 0 {
		t.Errorf("the task listed %d questions beside the hook", n)
	}
}

// TestAnAnswerTakenAsTheAskEndsIsUsed: Answer returned nil, so the ask
// does not drop what it was given.
func TestAnAnswerTakenAsTheAskEndsIsUsed(t *testing.T) {
	task := newRemoteTask("t", nil, "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan error, 1)
	var answer agenttool.Answer
	go func() {
		var err error
		answer, err = task.ask(ctx, agenttool.Elicitation{Message: "?"})
		got <- err
	}()
	question(t, task)
	task.mu.Lock()
	cancel()
	time.Sleep(50 * time.Millisecond) // the ask is in its ctx.Done branch
	// What Answer does under the lock.
	task.waiting["q1"] <- agenttool.Answer{Action: agenttool.ActionAccept}
	delete(task.waiting, "q1")
	delete(task.questions, "q1")
	task.mu.Unlock()
	if err := <-got; err != nil || answer.Action != agenttool.ActionAccept {
		t.Errorf("ask = %+v, %v; want the answer", answer, err)
	}
}

// escalatingLater holds its task open and then escalates a call to its
// caller, and answers with the approval it is sent.
type escalatingLater struct{ askingLater }

func (r escalatingLater) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	if reqCtx.StoredTask != nil {
		var got []byte
		for _, p := range reqCtx.Message.Parts {
			if d, ok := p.(a2a.DataPart); ok {
				got, _ = json.Marshal(d.Data)
			}
		}
		ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: string(got)}))
		ev.Final = true
		return q.Write(ctx, ev)
	}
	if err := q.Write(ctx, a2a.NewSubmittedTask(reqCtx, reqCtx.Message)); err != nil {
		return err
	}
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "held"})
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, held)); err != nil {
		return err
	}
	select {
	case <-r.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: "may I?"})
	msg.SetMeta(fronta2a.MetaEscalatedCalls, []any{map[string]any{"call_id": "r1", "name": "refund", "arguments": `{"sum":5}`, "reason": "a person approves refunds"}})
	ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateInputRequired, msg)
	ev.Final = true
	return q.Write(ctx, ev)
}

func TestAnEscalatedPermissionOfAHandedBackTaskIsAskedAsOne(t *testing.T) {
	for _, tc := range []struct {
		action agenttool.Action
		want   string
	}{
		{agenttool.ActionAccept, `"approve":true`},
		{agenttool.ActionDecline, `"approve":false`},
	} {
		t.Run(string(tc.action), func(t *testing.T) {
			release := make(chan struct{})
			client, card := serve(t, escalatingLater{askingLater{release: release}}, nil)
			tool := New(client, card, WithName("worker"), WithTaskPermissions(), WithAskCaller(), WithPollInterval(MinPollInterval))
			asked := make(chan agentturn.AskedCall, 1)
			a := agentturn.New(agentturn.Config{Model: relays{tool: "worker"}, Tools: []agenttool.Tool{tool}, Tasks: true, AskTaskQuestions: true,
				ToolElicitor: func(ctx context.Context, _ agenttool.Elicitation) (agenttool.Answer, error) {
					call, _ := agentturn.AskedCallFrom(ctx)
					asked <- call
					return agenttool.Answer{Action: tc.action}, nil
				}})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			defer func() { _, _ = a.CloseTasks(ctx) }()
			end, err := a.Prompt(ctx, openresponses.UserText("go"))
			if err != nil {
				t.Fatal(err)
			}
			callID, _ := outputOf(end.Items)
			task := a.Tasks()[callID]
			close(release)
			if err := a.WaitForTasks(ctx); err != nil {
				t.Fatal(err)
			}
			call := <-asked
			if call.CallID != "r1" || call.Name != "refund" || call.Callee == "" || call.Decision == nil || call.Decision.Action != agentturn.Defer || call.Decision.Reason != "a person approves refunds" {
				t.Errorf("asked = %+v", call)
			}
			st, _ := task.State(ctx)
			if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, tc.want) {
				t.Errorf("task = %+v, want %s", st, tc.want)
			}
		})
	}
}

// permitted serves an agent that escalates a call after the hand-off once
// release closes, and returns the task handed back for it.
func permitted(t *testing.T, release chan struct{}, opts ...Option) (*a2aclient.Client, agenttool.Tool, agenttool.Task) {
	t.Helper()
	client, card := serve(t, escalatingLater{askingLater{release: release}}, nil)
	tool := New(client, card, append([]Option{WithTaskPermissions(), WithAskCaller()}, opts...)...)
	return client, tool, handed(t, tool)
}

var approve = agenttool.Answer{Action: agenttool.ActionAccept}

func TestAPermissionTheRemoteTaskLeavesIsWithdrawn(t *testing.T) {
	release := make(chan struct{})
	close(release)
	client, _, task := permitted(t, release, WithPollInterval(MinPollInterval))
	question(t, task)
	changed := task.(agenttool.TaskNotifier).Changed()
	if _, err := client.CancelTask(context.Background(), &a2a.TaskIDParams{ID: a2a.TaskID(task.ID())}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("Changed did not wake")
	}
	if st := ended(t, task); st.Status != agenttool.TaskFailed || len(st.Questions) != 0 {
		t.Errorf("task = %+v, want failed", st)
	}
}

// TestAnApprovalAsTheRemoteTaskMovesOnIsRefused: the remote task left the
// question before its answer was sent, and Answer says so.
func TestAnApprovalAsTheRemoteTaskMovesOnIsRefused(t *testing.T) {
	release := make(chan struct{})
	close(release)
	// No poll sees the move before the answer.
	client, _, task := permitted(t, release, WithPollInterval(time.Hour))
	key, _ := question(t, task)
	if _, err := client.CancelTask(context.Background(), &a2a.TaskIDParams{ID: a2a.TaskID(task.ID())}); err != nil {
		t.Fatal(err)
	}
	if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), key, approve); !errors.Is(err, errQuestionGone) {
		t.Errorf("answer err = %v, want the question gone", err)
	}
	ended(t, task)
}

func TestCancellingATaskWithAnOpenPermission(t *testing.T) {
	release := make(chan struct{})
	close(release)
	_, _, task := permitted(t, release)
	question(t, task)
	if err := task.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := ended(t, task); st.Status != agenttool.TaskCancelled || len(st.Questions) != 0 {
		t.Errorf("task = %+v, want cancelled", st)
	}
}

func TestAResumedTaskCarriesItsPermission(t *testing.T) {
	release := make(chan struct{})
	close(release)
	_, tool, first := permitted(t, release, WithPollInterval(MinPollInterval))
	question(t, first)
	// The process that held first ends; a new handle finds the task.
	task, err := agenttool.ResumeTaskOf(context.Background(), tool, agenttool.Background{ID: first.ID()})
	if err != nil {
		t.Fatal(err)
	}
	key, _ := question(t, task)
	if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), key, approve); err != nil {
		t.Fatal(err)
	}
	if st := ended(t, task); st.Status != agenttool.TaskCompleted || !strings.Contains(st.Result.Output.Text, `"approve":true`) {
		t.Errorf("task = %+v", st)
	}
	_ = first.Cancel(context.Background())
}

// state is the remote task's state.
func state(t *testing.T, c *a2aclient.Client, id a2a.TaskID) a2a.TaskState {
	t.Helper()
	task, err := c.GetTask(context.Background(), &a2a.TaskQueryParams{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return task.Status.State
}

// asked calls tool where tasks are taken and returns the handed task's
// successful end on the peer's question.
func asked(t *testing.T, ctx context.Context, tool agenttool.Tool, args string) (a2a.TaskID, string) {
	t.Helper()
	var local agenttool.LocalTasks
	res, err := tool.Execute(agenttool.ContextWithTasks(ctx, &local), agenttool.Call{ID: "c1", Args: json.RawMessage(args)})
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	st := ended(t, res.Task)
	if st.Status != agenttool.TaskCompleted || st.Result == nil {
		t.Fatalf("task = %+v, want completed on the question", st)
	}
	return a2a.TaskID(res.Task.ID()), st.Result.Output.Text
}

func reply(t *testing.T, ctx context.Context, tool agenttool.Tool, args string) agenttool.Result {
	t.Helper()
	res, err := tool.Execute(ctx, agenttool.Call{ID: "c2", Args: json.RawMessage(args)})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func asking2(t *testing.T, opts ...Option) (*a2aclient.Client, agenttool.Tool) {
	t.Helper()
	release := make(chan struct{})
	close(release)
	client, card := serve(t, askingLater{release: release}, nil)
	return client, New(client, card, append([]Option{WithName("painter"), WithoutCancelOnAbort(), WithPollInterval(MinPollInterval)}, opts...)...)
}

func TestAPeersLateQuestionIsTheTasksOutput(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{{"streaming", nil}, {"a context id", []Option{WithContextID("c-1")}}} {
		t.Run(tc.name, func(t *testing.T) {
			client, tool := asking2(t, tc.opts...)
			id, text := asked(t, context.Background(), tool, `{"input":"paint"}`)
			const want = "which colour?\n\n[agent \"Remote\" ended its turn waiting for a reply. To reply, call painter again with your reply as the input.]"
			if !strings.HasSuffix(text, want) {
				t.Errorf("output = %q", text)
			}
			if s := state(t, client, id); s != a2a.TaskStateInputRequired {
				t.Fatalf("remote task = %s, want it left waiting", s)
			}
			res := reply(t, context.Background(), tool, `{"input":"teal"}`)
			if res.Output.Text != "painted teal" || res.Details.(TaskInfo).TaskID != id {
				t.Errorf("reply = %+v", res)
			}
			// Spent: the next call is a new task.
			again, _ := asked(t, context.Background(), tool, `{"input":"paint"}`)
			if again == id {
				t.Error("a later call went to the spent task")
			}
		})
	}
}

func TestAWaitingTaskIsItsConversations(t *testing.T) {
	client, tool := asking2(t, WithConversations())
	one := ContextWithConversationScope(context.Background(), "one")
	two := ContextWithConversationScope(context.Background(), "two")
	id, text := asked(t, one, tool, `{"input":"paint","conversation":"walls"}`)
	if !strings.HasSuffix(text, `with your reply as the input and conversation "walls".]`) {
		t.Errorf("output = %q", text)
	}
	other, _ := asked(t, two, tool, `{"input":"paint","conversation":"walls"}`)
	unnamed, _ := asked(t, one, tool, `{"input":"paint"}`)
	if other == id || unnamed == id {
		t.Fatalf("another caller's or conversation's call went to the task")
	}
	if res := reply(t, one, tool, `{"input":"red","conversation":"walls"}`); res.Output.Text != "painted red" || res.Details.(TaskInfo).TaskID != id {
		t.Errorf("reply = %+v", res)
	}
	ForgetConversationScope(tool, "two")
	if s := state(t, client, other); s != a2a.TaskStateCanceled {
		t.Errorf("a forgotten scope's task = %s", s)
	}
	if s := state(t, client, unnamed); s != a2a.TaskStateInputRequired {
		t.Errorf("another scope's task = %s", s)
	}
}

func TestAWaitingTaskIsCancelled(t *testing.T) {
	t.Run("on close", func(t *testing.T) {
		client, tool := asking2(t)
		id, _ := asked(t, context.Background(), tool, `{"input":"paint"}`)
		if err := tool.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
		if s := state(t, client, id); s != a2a.TaskStateCanceled {
			t.Errorf("remote task = %s", s)
		}
	})
	t.Run("after the expiry", func(t *testing.T) {
		client, tool := asking2(t, WithWaitingExpiry(100*time.Millisecond))
		id, _ := asked(t, context.Background(), tool, `{"input":"paint"}`)
		deadline := time.Now().Add(10 * time.Second)
		for state(t, client, id) != a2a.TaskStateCanceled {
			if time.Now().After(deadline) {
				t.Fatal("not cancelled")
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
}

func TestAWaitingTaskThatIsGoneIsANewOne(t *testing.T) {
	_, tool := asking2(t)
	r := tool.(*remote)
	r.remember(convKey{}, &waiting{id: "no-such-task", contextID: "gone", ctx: context.Background()})
	var local agenttool.LocalTasks
	res, err := tool.Execute(agenttool.ContextWithTasks(context.Background(), &local), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"paint"}`)})
	if err != nil || res.Task == nil || res.Task.ID() == "no-such-task" {
		t.Fatalf("result = %+v err = %v", res, err)
	}
	ended(t, res.Task)
}

// TestQuestionsAsResultsInsideTheCall: under the option a question met in
// the call is its result and the next call replies, whatever the relation;
// without it the call fails as it did.
func TestQuestionsAsResultsInsideTheCall(t *testing.T) {
	client, card := serve(t, asking{}, nil)
	plain := New(client, card)
	var ire *InputRequiredError
	if _, err := plain.Execute(context.Background(), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"paint"}`)}); !errors.As(err, &ire) {
		t.Fatalf("err = %v", err)
	}
	for _, mode := range [][]Option{nil, {WithBlocking()}} {
		tool := New(client, card, append([]Option{WithName("painter"), WithQuestionsAsResults()}, mode...)...)
		res := reply(t, context.Background(), tool, `{"input":"paint"}`)
		if !strings.HasPrefix(res.Output.Text, "which colour?\n\n[agent ") {
			t.Fatalf("result = %q", res.Output.Text)
		}
		id := res.Details.(TaskInfo).TaskID
		if res := reply(t, context.Background(), tool, `{"input":"plum"}`); res.Output.Text != "painted plum" || res.Details.(TaskInfo).TaskID != id {
			t.Errorf("reply = %+v", res)
		}
	}
}
