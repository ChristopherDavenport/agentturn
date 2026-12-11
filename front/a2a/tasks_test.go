package a2a

import (
	"context"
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

// backgroundWork is the tool "work" as a task where the agent takes
// tasks: it answers "started" at once, and its work answers "the answer
// is 42" once release closes. stopped is closed when the work is
// cancelled instead.
func backgroundWork(release <-chan struct{}, stopped chan<- struct{}) agenttool.Tool {
	return agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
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
}

// working polls h until the model has answered n requests, and returns
// the task as it then stands.
func working(t *testing.T, h a2asrv.RequestHandler, id a2a.TaskID, model *worksOnce, n int) *a2a.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(model.seen()) >= n {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(model.seen()); got < n {
		t.Fatalf("the model answered %d requests, want %d", got, n)
	}
	// The run that made the last request ends, and the task with it
	// were nothing holding it open.
	time.Sleep(100 * time.Millisecond)
	task, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func userTexts(t agentturn.Transcript) []string {
	var out []string
	for _, item := range t {
		bare, _ := agentturn.Unhide(item)
		if m, ok := bare.(*openresponses.Message); ok && m.Role == openresponses.RoleUser {
			out = append(out, m.Text())
		}
	}
	return out
}

// TestATaskStaysWorkingWhileItsAgentsTasksRun pins the hold: the
// executor's agent goes with the A2A task, so the task stays working
// while a task one of the agent's calls handed back is in motion, the
// run its late result starts is the A2A task's (relayed, stored, and its
// answer the task's), and the task ends once the agent's tasks are at
// rest.
func TestATaskStaysWorkingWhileItsAgentsTasksRun(t *testing.T) {
	model := &worksOnce{}
	release, stopped := make(chan struct{}), make(chan struct{})
	store := &MemoryStore{}
	exec := New(agentturn.Config{Model: model, Tools: []agenttool.Tool{backgroundWork(release, stopped)}, Tasks: true}, WithConversationStore(store))
	h := exec.RequestHandler()
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("go"), Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	started := res.(*a2a.Task)
	// The first run is over: the model called work and answered its
	// immediate output.
	held := working(t, h, started.ID, model, 2)
	if held.Status.State != a2a.TaskStateWorking {
		t.Fatalf("with the agent's task running the A2A task is %s, want working", held.Status.State)
	}
	// The caller is told what the task waits on.
	if m := held.Status.Message; m == nil || !strings.Contains(partsText(m.Parts), "waiting on 1 task") {
		t.Errorf("the held task's status message = %+v, want it to say what it waits on", m)
	} else if meta, _ := m.Metadata[MetaHeld].(map[string]any); meta["tasks"] != float64(1) {
		t.Errorf("the held task's %s = %v, want 1 task", MetaHeld, m.Metadata[MetaHeld])
	}
	close(release)
	task := finalTask(t, h, started.ID)
	if task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task ended %s", task.Status.State)
	}
	text := ""
	if task.Status.Message != nil {
		for _, p := range task.Status.Message.Parts {
			if tp, ok := p.(a2a.TextPart); ok {
				text += tp.Text
			}
		}
	}
	if !strings.Contains(text, "the answer is 42") {
		t.Errorf("the task's answer = %q, want the answer of the run the late result started", text)
	}
	if got := len(task.Artifacts); got != 2 {
		t.Errorf("artifacts = %d, want one for each run's answer", got)
	}
	stored, err := store.Load(context.Background(), started.ContextID)
	if err != nil {
		t.Fatal(err)
	}
	users := userTexts(stored)
	if len(users) != 2 || !strings.Contains(users[1], "the answer is 42") {
		t.Errorf("the stored conversation's user messages = %q, want the prompt and the late result", users)
	}
	if got := len(model.seen()); got != 3 {
		t.Errorf("the model answered %d requests, want 3", got)
	}
}

// TestACancelEndsATaskHeldForItsAgentsTasks: a cancel while the task
// is held open with no run going ends it canceled, and the agent's task
// is cancelled with it, since no run would take its late result.
func TestACancelEndsATaskHeldForItsAgentsTasks(t *testing.T) {
	model := &worksOnce{}
	release, stopped := make(chan struct{}), make(chan struct{})
	defer close(release)
	exec := New(agentturn.Config{Model: model, Tools: []agenttool.Tool{backgroundWork(release, stopped)}, Tasks: true})
	h := exec.RequestHandler()
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("go"), Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	started := res.(*a2a.Task)
	if task := working(t, h, started.ID, model, 2); task.Status.State != a2a.TaskStateWorking {
		t.Fatalf("with the agent's task running the A2A task is %s, want working", task.Status.State)
	}
	if _, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: started.ID}); err != nil {
		t.Fatal(err)
	}
	if task := finalTask(t, h, started.ID); task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task ended %s, want canceled", task.Status.State)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the agent's task was left running")
	}
	// The conversation is free again, and no run was started for the
	// cancelled task's end.
	deadline := time.Now().Add(5 * time.Second)
	for {
		exec.mu.Lock()
		busy := exec.busy[started.ContextID]
		exec.mu.Unlock()
		if !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the conversation stayed busy")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(model.seen()); got != 2 {
		t.Errorf("the model answered %d requests, want 2", got)
	}
}

// TestASteerIsTakenWhileTheTaskIsHeld: under WithDeliverWhileBusy a
// steer delivered while the task is held open, with no run going, is
// taken by a run of the task at once and not when the agent's task
// ends, and the task is held again after it.
func TestASteerIsTakenWhileTheTaskIsHeld(t *testing.T) {
	model := &worksOnce{}
	release, stopped := make(chan struct{}), make(chan struct{})
	exec := New(agentturn.Config{Model: model, Tools: []agenttool.Tool{backgroundWork(release, stopped)}, Tasks: true}, WithDeliverWhileBusy())
	h := exec.RequestHandler()
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("go"), Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	started := res.(*a2a.Task)
	if task := working(t, h, started.ID, model, 2); task.Status.State != a2a.TaskStateWorking {
		t.Fatalf("with the agent's task running the A2A task is %s, want working", task.Status.State)
	}
	steer := a2a.NewMessageForTask(a2a.MessageRoleUser, started, a2a.TextPart{Text: "also check the cache"})
	if _, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: steer, Config: nonBlocking}); err != nil {
		t.Fatalf("the steer was refused: %v", err)
	}
	if task := working(t, h, started.ID, model, 3); task.Status.State != a2a.TaskStateWorking {
		t.Fatalf("after the steer's run the A2A task is %s, want working: the agent's task still runs", task.Status.State)
	}
	if last := model.seen()[2]; len(last) != 2 || last[1] != "also check the cache" {
		t.Errorf("the steer's run read %q, want the prompt and the steer", last)
	}
	close(release)
	if task := finalTask(t, h, started.ID); task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task ended %s", task.Status.State)
	}
	if got := len(model.seen()); got != 4 {
		t.Errorf("the model answered %d requests, want 4: the late result's run after the steer's", got)
	}
}

// worksAndWaits calls work and wait in one response, then answers.
type worksAndWaits struct{}

func (worksAndWaits) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if _, ok := req.Input[len(req.Input)-1].(*openresponses.Message); ok {
		for _, name := range []string{"work", "wait"} {
			w, err := em.FunctionCall("", name)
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
	if err := w.Text("done"); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

// TestACancelMidRunQueuesNoLateResult: a cancel that aborts a run whose
// call handed back a task ends that task with the A2A task, and queues
// no late result for it: the host's RedeliverLate, which would write it
// to a record, is never called for an agent the executor drops.
func TestACancelMidRunQueuesNoLateResult(t *testing.T) {
	release, stopped, entered := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(release)
	wait := agenttool.NewFunc("wait", "waits until cancelled", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		close(entered)
		<-ctx.Done()
		return agenttool.Result{}, ctx.Err()
	})
	var queued atomic.Int32
	var keeps atomic.Bool
	exec := New(agentturn.Config{
		Model: worksAndWaits{}, Tools: []agenttool.Tool{backgroundWork(release, stopped), wait}, Tasks: true,
		// One call at a time, in the model's order: work has handed its
		// task back before wait is entered, which is when the test
		// cancels. Side by side, wait could be entered, and the run
		// aborted, before work was called at all, leaving no task to
		// stop and the test waiting for one.
		ToolExecution: agentturn.ExecSequential,
		RedeliverLate: func(ctx context.Context, a *agentturn.Agent, items ...openresponses.Item) error {
			queued.Add(1)
			return a.Redeliver(ctx, items...)
		},
	}, WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		// Which of the abort and the task's end reaches the agent's
		// task first is a race the close usually wins, so the setting
		// that takes the abort out of it is checked as well.
		keeps.Store(a.Config().KeepTasksOnAbort)
		return ctx, func() {}, nil
	}))
	h := exec.RequestHandler()
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("go"), Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	started := res.(*a2a.Task)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the run never reached wait")
	}
	if _, err := h.OnCancelTask(context.Background(), &a2a.TaskIDParams{ID: started.ID}); err != nil {
		t.Fatal(err)
	}
	if task := finalTask(t, h, started.ID); task.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task ended %s, want canceled", task.Status.State)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the agent's task was left running")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		exec.mu.Lock()
		busy := exec.busy[started.ContextID]
		exec.mu.Unlock()
		if !busy {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the conversation stayed busy")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n := queued.Load(); n != 0 {
		t.Errorf("the cancelled task's late result was queued %d times, want none", n)
	}
	if !keeps.Load() {
		t.Errorf("the task's agent cancels its tasks on an abort, which queues their late results; want them left to the task's end")
	}
}
