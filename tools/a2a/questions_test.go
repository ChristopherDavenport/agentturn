package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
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

func TestAHandedBackTaskCarriesItsQuestion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer agenttool.Answer
		want   string // the result, "" for a task that ends input-required
	}{
		{"accept", agenttool.Answer{Action: agenttool.ActionAccept, Content: json.RawMessage(`{"answer":"blue"}`)}, "painted blue"},
		{"decline", agenttool.Answer{Action: agenttool.ActionDecline}, ""},
		{"cancel", agenttool.Answer{Action: agenttool.ActionCancel}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			client, card := serve(t, askingLater{release: release}, nil)
			task := handed(t, New(client, card, WithTaskQuestions(), WithPollInterval(MinPollInterval)))
			changed := task.(agenttool.TaskNotifier).Changed()
			close(release)
			select {
			case <-changed:
			case <-time.After(10 * time.Second):
				t.Fatal("Changed did not wake")
			}
			key, q := question(t, task)
			if q.Message != "which colour?" || len(q.Schema) == 0 {
				t.Errorf("question = %+v", q)
			}
			if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), "no such key", tc.answer); err != nil {
				t.Fatal(err)
			}
			if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), key, tc.answer); err != nil {
				t.Fatal(err)
			}
			st := ended(t, task)
			var ire *InputRequiredError
			if tc.want == "" {
				if !errors.As(st.Err, &ire) || st.Status != agenttool.TaskFailed || len(st.Questions) != 0 {
					t.Errorf("task = %+v, want failed input-required", st)
				}
				return
			}
			if st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != tc.want {
				t.Errorf("task = %+v, want %q", st, tc.want)
			}
		})
	}
}

func TestCancellingATaskWithAnOpenQuestion(t *testing.T) {
	release := make(chan struct{})
	close(release)
	client, card := serve(t, askingLater{release: release}, nil)
	task := handed(t, New(client, card, WithTaskQuestions()))
	question(t, task)
	if err := task.Cancel(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := ended(t, task); st.Status != agenttool.TaskCancelled || len(st.Questions) != 0 {
		t.Errorf("task = %+v, want cancelled", st)
	}
}

func TestAResumedTaskCarriesItsQuestion(t *testing.T) {
	release := make(chan struct{})
	close(release)
	client, card := serve(t, askingLater{release: release}, nil)
	tool := New(client, card, WithTaskQuestions(), WithPollInterval(MinPollInterval))
	first := handed(t, tool)
	question(t, first)
	// The process that held first ends; a new handle finds the task.
	task, err := agenttool.ResumeTaskOf(context.Background(), tool, agenttool.Background{ID: first.ID()})
	if err != nil {
		t.Fatal(err)
	}
	key, _ := question(t, task)
	if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), key, agenttool.Answer{Action: agenttool.ActionAccept, Content: json.RawMessage(`{"answer":"red"}`)}); err != nil {
		t.Fatal(err)
	}
	if st := ended(t, task); st.Status != agenttool.TaskCompleted || st.Result.Output.Text != "painted red" {
		t.Errorf("task = %+v", st)
	}
	_ = first.Cancel(context.Background())
}

func TestWithoutTaskQuestionsAHandedBackTaskFails(t *testing.T) {
	release := make(chan struct{})
	close(release)
	client, card := serve(t, askingLater{release: release}, nil)
	task := handed(t, New(client, card, WithPollInterval(MinPollInterval)))
	st := ended(t, task)
	var ire *InputRequiredError
	if st.Status != agenttool.TaskFailed || !errors.As(st.Err, &ire) || ire.Message != "which colour?" || len(st.Questions) != 0 {
		t.Errorf("task = %+v, want failed input-required at once", st)
	}
}

func TestAnAfterHandOffHookAnswersBesideTaskQuestions(t *testing.T) {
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
	task = handed(t, New(client, card, WithTaskQuestions(), WithInputRequiredAfterHandOff(), WithInputRequired(hook)))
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

// TestAQuestionTheRemoteTaskLeavesIsWithdrawn: the remote task is read
// while its question waits, so one cancelled, or answered by another, is
// seen without an answer from here.
func TestAQuestionTheRemoteTaskLeavesIsWithdrawn(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave func(context.Context, *a2aclient.Client, a2a.TaskID) error
		want  agenttool.TaskStatus
	}{
		{"cancelled there", func(ctx context.Context, c *a2aclient.Client, id a2a.TaskID) error {
			_, err := c.CancelTask(ctx, &a2a.TaskIDParams{ID: id})
			return err
		}, agenttool.TaskFailed},
		{"answered there", func(ctx context.Context, c *a2aclient.Client, id a2a.TaskID) error {
			first, err := c.GetTask(ctx, &a2a.TaskQueryParams{ID: id})
			if err != nil {
				return err
			}
			_, err = c.SendMessage(ctx, &a2a.MessageSendParams{Message: a2a.NewMessageForTask(a2a.MessageRoleUser, first, a2a.TextPart{Text: "pink"})})
			return err
		}, agenttool.TaskCompleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			close(release)
			client, card := serve(t, askingLater{release: release}, nil)
			task := handed(t, New(client, card, WithTaskQuestions(), WithPollInterval(MinPollInterval)))
			question(t, task)
			changed := task.(agenttool.TaskNotifier).Changed()
			if err := tc.leave(context.Background(), client, a2a.TaskID(task.ID())); err != nil {
				t.Fatal(err)
			}
			select {
			case <-changed:
			case <-time.After(10 * time.Second):
				t.Fatal("Changed did not wake")
			}
			if st := ended(t, task); st.Status != tc.want || len(st.Questions) != 0 {
				t.Errorf("task = %+v, want %s", st, tc.want)
			}
		})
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

// TestACallToAWaitingConversationAnswersIt: the caller's next message to
// the conversation is the answer the handed-back task waits for.
func TestACallToAWaitingConversationAnswersIt(t *testing.T) {
	release := make(chan struct{})
	close(release)
	client, card := serve(t, askingLater{release: release}, nil)
	tool := New(client, card, WithContextID("conversation-1"), WithTaskQuestions(), WithPollInterval(MinPollInterval))
	task := handed(t, tool)
	question(t, task)
	changed := task.(agenttool.TaskNotifier).Changed()
	res, err := tool.Execute(context.Background(), agenttool.Call{ID: "c2", Args: json.RawMessage(`{"input":"teal"}`)})
	if err != nil || res.Task != nil || !strings.Contains(res.Output.Text, task.ID()) {
		t.Fatalf("result = %+v err = %v, want the message taken as the answer", res, err)
	}
	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("Changed did not wake")
	}
	if st, _ := task.State(context.Background()); len(st.Questions) != 0 {
		t.Errorf("questions = %v after the call answered", st.Questions)
	}
	if st := ended(t, task); st.Status != agenttool.TaskCompleted || st.Result.Output.Text != "painted teal" {
		t.Errorf("task = %+v", st)
	}
}
