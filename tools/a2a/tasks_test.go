package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// relays calls its tool with a user message's text, answers a call's
// output with "first: " and the output, and a late output with "late: "
// and its last line.
type relays struct{ tool string }

func (m relays) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	say := func(text string) error {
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
	switch it := req.Input[len(req.Input)-1].(type) {
	case *openresponses.FunctionCallOutput:
		if _, late := openresponses.ItemLate(it); late {
			return say("late: " + it.Output.Text[strings.LastIndex(it.Output.Text, "\n")+1:])
		}
		return say("first: " + it.Output.Text)
	case *openresponses.Message:
		text := it.Text()
		w, err := em.FunctionCall("", m.tool)
		if err != nil {
			return err
		}
		args, _ := json.Marshal(Args{Input: text})
		if err := w.Arguments(string(args)); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
	}
	return em.Complete()
}

// servedWorker is a remote agent, served by front/a2a, whose tool
// "work" answers "started" at once and "the answer is 42" from the
// background once release closes; stopped is closed when that work is
// cancelled instead. The returned tool calls it.
func servedWorker(t *testing.T, release <-chan struct{}, stopped chan<- struct{}, opts ...Option) agenttool.Tool {
	t.Helper()
	work := agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		started := agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}}
		return agenttool.RunAsTask(ctx, started, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-release:
				return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "the answer is 42"}}, nil
			case <-ctx.Done():
				close(stopped)
				return agenttool.Result{}, ctx.Err()
			}
		})
	})
	cfg := agentturn.Config{Name: "Worker", Description: "Works.", Model: relays{tool: "work"}, Tools: []agenttool.Tool{work}, Tasks: true}
	client, card := serve(t, fronta2a.New(cfg), fronta2a.AgentCard(context.Background(), cfg, "", ""))
	return New(client, card, append([]Option{WithName("worker"), WithPollInterval(MinPollInterval)}, opts...)...)
}

func lastText(items agentturn.Transcript) string {
	for i := len(items) - 1; i >= 0; i-- {
		if m, ok := items[i].(*openresponses.Message); ok && m.Role == openresponses.RoleAssistant {
			return m.Text()
		}
	}
	return ""
}

func outputOf(items agentturn.Transcript) (callID, text string) {
	for _, it := range items {
		if out, ok := it.(*openresponses.FunctionCallOutput); ok {
			return out.CallID, out.Output.Text
		}
	}
	return "", ""
}

// TestACallHandsBackAHeldTask pins the mirror of front/a2a's hold: where
// the harness takes tasks, a call whose remote task says it is held
// open for work its agent left running returns with the agent's answer
// so far and hands the A2A task back as its own task, under the A2A
// task's ID; the task's end is the call's late result, with the remote
// agent's last answer.
func TestACallHandsBackAHeldTask(t *testing.T) {
	release, stopped := make(chan struct{}), make(chan struct{})
	a := agentturn.New(agentturn.Config{Model: relays{tool: "worker"}, Tools: []agenttool.Tool{servedWorker(t, release, stopped)}, Tasks: true})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	end, err := a.Prompt(ctx, openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	callID, out := outputOf(end.Items)
	// The agent is named by its card, not by the tool's own name.
	if !strings.HasPrefix(out, "first: started") || !strings.Contains(out, `[agent "Worker" is still working`) {
		t.Fatalf("the call's output = %q, want the agent's answer so far and that the agent, by its name, is still working", out)
	}
	task := a.Tasks()[callID]
	if task == nil {
		t.Fatalf("the agent holds tasks %v, want the call's", a.Tasks())
	}
	if !strings.Contains(out, fmt.Sprintf("its task %q waits", task.ID())) {
		t.Errorf("the call's output %q does not name the task %s, quoted", out, task.ID())
	}
	if st, _ := task.State(ctx); st.Status != agenttool.TaskWorking {
		t.Errorf("the task is %s, want working", st.Status)
	}
	close(release)
	if err := a.WaitForTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := lastText(a.State().Transcript); got != "late: late: the answer is 42" {
		t.Errorf("the run the late result started answered %q, want the remote agent's last answer relayed", got)
	}
	if st, _ := task.State(ctx); st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != "late: the answer is 42" {
		t.Errorf("the task ended %+v, want completed with the remote agent's last answer", st)
	}
}

// TestCancellingAHandedBackTaskCancelsTheRemoteTask: the harness's
// cancel of the call's task sends tasks/cancel, which ends the work the
// remote agent left running.
func TestCancellingAHandedBackTaskCancelsTheRemoteTask(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{name: "a subsession"},
		{name: "a peer", opts: []Option{WithoutCancelOnAbort()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release, stopped := make(chan struct{}), make(chan struct{})
			defer close(release)
			a := agentturn.New(agentturn.Config{Model: relays{tool: "worker"}, Tools: []agenttool.Tool{servedWorker(t, release, stopped, tc.opts...)}, Tasks: true})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			end, err := a.Prompt(ctx, openresponses.UserText("go"))
			if err != nil {
				t.Fatal(err)
			}
			callID, _ := outputOf(end.Items)
			task := a.Tasks()[callID]
			if task == nil {
				t.Fatalf("the agent holds tasks %v, want the call's", a.Tasks())
			}
			if err := task.Cancel(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case <-stopped:
			case <-ctx.Done():
				t.Fatal("the remote agent's work was left running")
			}
			if err := a.WaitForTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if st, _ := task.State(ctx); st.Status != agenttool.TaskCancelled {
				t.Errorf("the task ended %+v, want cancelled", st)
			}
		})
	}
}

// TestACallBlocksOnAHeldTaskWithoutTasks: where the harness takes no
// tasks the call waits for the remote task's end as before, and its
// output is the remote agent's last answer, not the status that said
// what the task waited on.
func TestACallBlocksOnAHeldTaskWithoutTasks(t *testing.T) {
	release, stopped := make(chan struct{}), make(chan struct{})
	remote := servedWorker(t, release, stopped)
	time.AfterFunc(300*time.Millisecond, func() { close(release) })
	var out string
	for ev := range agentturn.Run(context.Background(), nil, openresponses.Items{openresponses.UserText("go")}, agentturn.Config{Model: relays{tool: "worker"}, Tools: []agenttool.Tool{remote}}) {
		if e, ok := ev.(*agentturn.ToolEnd); ok {
			if e.Err != nil {
				t.Fatal(e.Err)
			}
			out = e.Result.Output.Text
		}
	}
	if out != "late: the answer is 42" {
		t.Errorf("the call's output = %q, want the remote agent's last answer", out)
	}
}

// TestAHandedBackTaskIsFoundAgain: the tool resumes its tasks by the A2A
// task's ID, following one with tasks/get to its end, and says a task
// the remote agent does not have is lost.
func TestAHandedBackTaskIsFoundAgain(t *testing.T) {
	release, stopped := make(chan struct{}), make(chan struct{})
	remote := servedWorker(t, release, stopped)
	a := agentturn.New(agentturn.Config{Model: relays{tool: "worker"}, Tools: []agenttool.Tool{remote}, Tasks: true})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	end, err := a.Prompt(ctx, openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	callID, _ := outputOf(end.Items)
	task := a.Tasks()[callID]
	if task == nil {
		t.Fatalf("the agent holds tasks %v, want the call's", a.Tasks())
	}
	if !agenttool.IsTaskResumer(remote) {
		t.Fatal("the tool does not resume its tasks")
	}
	// Another process, which has only the record's task ID.
	again, err := agenttool.ResumeTaskOf(ctx, remote, agenttool.Background{ID: task.ID()})
	if err != nil {
		t.Fatal(err)
	}
	if st, _ := again.State(ctx); st.Status != agenttool.TaskWorking {
		t.Errorf("the task found again is %s, want working", st.Status)
	}
	close(release)
	select {
	case <-again.Done():
	case <-ctx.Done():
		t.Fatal("the task found again never ended")
	}
	if st, _ := again.State(ctx); st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != "late: the answer is 42" {
		t.Errorf("the task found again ended %+v, want completed with the remote agent's last answer", st)
	}
	// A process that comes back after the task has ended reads its answer too.
	ended, err := agenttool.ResumeTaskOf(ctx, remote, agenttool.Background{ID: task.ID()})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-ended.Done():
	case <-ctx.Done():
		t.Fatal("the task found ended never ended")
	}
	if st, _ := ended.State(ctx); st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != "late: the answer is 42" {
		t.Errorf("the task found ended is %+v, want completed with the remote agent's last answer", st)
	}
	if _, err := agenttool.ResumeTaskOf(ctx, remote, agenttool.Background{ID: string(a2a.NewTaskID())}); !errors.Is(err, agenttool.ErrTaskLost) {
		t.Errorf("a task the remote agent does not have: err %v, want it lost", err)
	}
	if err := a.WaitForTasks(ctx); err != nil {
		t.Fatal(err)
	}
}

// artifactOnly is an agent that answers in an artifact and completes its
// task with no status message.
type artifactOnly struct{}

func (artifactOnly) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, nil)); err != nil {
		return err
	}
	if err := q.Write(ctx, a2a.NewArtifactEvent(reqCtx, a2a.TextPart{Text: "the answer is 42"})); err != nil {
		return err
	}
	ev := a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateCompleted, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

func (artifactOnly) Cancel(context.Context, *a2asrv.RequestContext, eventqueue.Queue) error {
	return nil
}

// TestATaskFoundEndedGivesItsArtifacts: a task that had ended before it
// was found again gives the answer it holds in its artifacts alone, and
// reports nothing: what it held was never told to this process.
func TestATaskFoundEndedGivesItsArtifacts(t *testing.T) {
	client, card := serve(t, artifactOnly{}, nil)
	remote := New(client, card)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := remote.Execute(ctx, agenttool.Call{ID: "c", Args: json.RawMessage(`{"input":"go"}`)})
	if err != nil {
		t.Fatal(err)
	}
	info, ok := res.Details.(TaskInfo)
	if !ok || info.TaskID == "" {
		t.Fatalf("details = %+v, want the task", res.Details)
	}
	sink := &fakeSink{}
	again, err := agenttool.ResumeTaskOf(agenttool.ContextWithEvents(ctx, sink), remote, agenttool.Background{ID: string(info.TaskID)})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-again.Done():
	case <-ctx.Done():
		t.Fatal("the task found ended never ended")
	}
	if st, _ := again.State(ctx); st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != "the answer is 42" {
		t.Errorf("the task found ended is %+v, want completed with the artifact's text", st)
	}
	if got := sink.events(); len(got) != 0 {
		t.Errorf("events %+v, want none", got)
	}
}
