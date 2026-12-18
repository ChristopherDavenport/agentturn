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

// lateTexts are the outputs of the late outputs of t, in order.
func lateTexts(t agentturn.Transcript) []string {
	var out []string
	for _, item := range t {
		bare, _ := agentturn.Unhide(item)
		if o, ok := bare.(*openresponses.FunctionCallOutput); ok {
			if _, late := openresponses.ItemLate(o); late {
				out = append(out, o.Output.Text)
			}
		}
	}
	return out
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
	users, late := userTexts(stored), lateTexts(stored)
	if len(users) != 1 || len(late) != 1 || !strings.Contains(late[0], "the answer is 42") {
		t.Errorf("the stored conversation's user messages = %q and late outputs = %q, want the prompt and the late result", users, late)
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
		busy := exec.busy[started.ContextID] != nil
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
		busy := exec.busy[started.ContextID] != nil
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

// threeJobs is a model that, on the user's "go", calls "work" for each
// job it names, answers the outputs "started", and each late output it is
// told of "late: " with the output's last line, the lines of the outputs
// it takes in one run joined by " + ".
type threeJobs []string

func (m threeJobs) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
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
			var lines []string
			for i := len(req.Input) - 1; i >= 0; i-- {
				out, ok := req.Input[i].(*openresponses.FunctionCallOutput)
				if _, late := openresponses.ItemLate(req.Input[i]); !ok || !late {
					break
				}
				lines = append([]string{out.Output.Text[strings.LastIndex(out.Output.Text, "\n")+1:]}, lines...)
			}
			return say("late: " + strings.Join(lines, " + "))
		}
		return say("started")
	case *openresponses.Message:
		for _, job := range m {
			w, err := em.FunctionCall("", "work")
			if err != nil {
				return err
			}
			if err := w.Arguments(`{"job":"` + job + `"}`); err != nil {
				return err
			}
			if err := w.Close(); err != nil {
				return err
			}
		}
	}
	return em.Complete()
}

// TestAHeldTaskIsHeldAgainAfterEveryAnswerWhileJobsRemain: each run a
// late result starts that ends while other tasks of the agent remain is
// followed by a held status, also when two jobs end together and the
// executor takes several run ends at once, and every run's answer is in
// the task's artifacts before it, so a caller that reads a report at each
// held status misses none.
func TestAHeldTaskIsHeldAgainAfterEveryAnswerWhileJobsRemain(t *testing.T) {
	release := map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{})}
	work := agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
		args, err := agenttool.Decode[struct {
			Job string `json:"job"`
		}](call.Args)
		if err != nil {
			return agenttool.Result{}, err
		}
		return agenttool.RunAsTask(ctx, agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}}, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-release[args.Job]:
				return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: args.Job + " done"}}, nil
			case <-ctx.Done():
				return agenttool.Result{}, ctx.Err()
			}
		})
	})
	exec := New(agentturn.Config{Model: threeJobs{"a", "b", "forever"}, Tools: []agenttool.Tool{work}, Tasks: true})
	h := exec.RequestHandler()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	type seen struct {
		held     bool
		artifact string
	}
	events := make(chan seen, 64)
	taskID := make(chan a2a.TaskID, 1)
	go func() {
		defer close(events)
		named := false
		for ev, err := range h.OnSendMessageStream(ctx, &a2a.MessageSendParams{Message: userMessage("go")}) {
			if err != nil {
				return
			}
			if info := ev.TaskInfo(); info.TaskID != "" && len(taskID) == 0 && !named {
				named = true
				taskID <- info.TaskID
			}
			switch e := ev.(type) {
			case *a2a.TaskStatusUpdateEvent:
				if e.Status.Message != nil {
					if _, ok := e.Status.Message.Metadata[MetaHeld]; ok {
						events <- seen{held: true}
					}
				}
			case *a2a.TaskArtifactUpdateEvent:
				if e.Artifact != nil {
					events <- seen{artifact: partsText(e.Artifact.Parts)}
				}
			}
		}
	}()
	id := <-taskID
	// The first run's answer, and the task held for its three jobs.
	var log []seen
	next := func(what string) seen {
		t.Helper()
		select {
		case s, ok := <-events:
			if !ok {
				t.Fatalf("the stream ended waiting for %s: %+v", what, log)
			}
			log = append(log, s)
			return s
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %+v", what, log)
		}
		return seen{}
	}
	for s := next("the first held status"); !s.held; s = next("the first held status") {
	}
	close(release["a"])
	close(release["b"])
	// Every answer of the jobs that ended arrives in artifacts, and a held
	// status follows the last of them.
	text, lastArtifact := "", -1
	for len(log) < 60 && !(strings.Contains(text, "a done") && strings.Contains(text, "b done")) {
		if s := next("both answers"); s.artifact != "" {
			text += s.artifact
			lastArtifact = len(log) - 1
		}
	}
	for len(log)-1 <= lastArtifact || !log[len(log)-1].held {
		next("a held status after the last answer")
	}
	if _, err := h.OnCancelTask(ctx, &a2a.TaskIDParams{ID: id}); err != nil {
		t.Fatal(err)
	}
}
