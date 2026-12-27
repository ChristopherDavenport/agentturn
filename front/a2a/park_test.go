package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// worksThenAsks calls the tools of calls in order, one a response, each
// once the one before has its output (work starts background work, and
// the calls after it are the ones the caller is asked about), then
// answers with what it read: the user messages it was sent, and the
// late outputs among its input, which it reads as the result's text. It
// keeps every request's reads.
type worksThenAsks struct {
	calls    []string
	mu       sync.Mutex
	requests [][]string
	// models and offered are each request's model and tool names.
	models  []string
	offered [][]string
}

func (m *worksThenAsks) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	var users []string
	names := map[string]string{}
	done := map[string]bool{}
	for _, item := range req.Input {
		switch v := item.(type) {
		case *openresponses.Message:
			if v.Role == openresponses.RoleUser {
				users = append(users, v.Text())
			}
		case *openresponses.FunctionCall:
			names[v.CallID] = v.Name
		case *openresponses.FunctionCallOutput:
			done[names[v.CallID]] = true
			if _, late := openresponses.ItemLate(v); late {
				users = append(users, v.Output.Text)
			}
		}
	}
	var tools []string
	for _, tool := range req.Tools {
		if ft, ok := tool.(*openresponses.FunctionTool); ok {
			tools = append(tools, ft.Name)
		}
	}
	m.mu.Lock()
	m.requests = append(m.requests, users)
	m.models = append(m.models, req.Model)
	m.offered = append(m.offered, tools)
	m.mu.Unlock()
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	call := ""
	for _, name := range m.calls {
		if !done[name] {
			call = name
			break
		}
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
	if err := w.Text("read: " + strings.Join(users, " | ")); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func (m *worksThenAsks) seen() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]string(nil), m.requests...)
}

// parkRig is a served agent whose first call starts a background task
// that keeps running and whose second is one the policy asks the caller
// about, with escalation on and alice as the caller.
type parkRig struct {
	exec    *Executor
	h       a2asrv.RequestHandler
	model   *worksThenAsks
	store   *MemoryStore
	release chan struct{}
	stopped chan struct{}
	mu      sync.Mutex
	refunds int
}

// attachLog is a RecorderFor that counts what it attaches and lets go
// of, the most it held at once, and the trigger of each run it saw.
type attachLog struct {
	mu                 sync.Mutex
	attached, detached int
	live, most         int
	triggers           []agentturn.Trigger
}

func (l *attachLog) attach(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
	l.mu.Lock()
	l.attached++
	l.live++
	l.most = max(l.most, l.live)
	l.mu.Unlock()
	unsubscribe := a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if rs, ok := ev.(*agentturn.RunStart); ok {
			l.mu.Lock()
			l.triggers = append(l.triggers, rs.Trigger)
			l.mu.Unlock()
		}
		return nil
	})
	return ctx, func() {
		unsubscribe()
		l.mu.Lock()
		l.detached++
		l.live--
		l.mu.Unlock()
	}, nil
}

func (l *attachLog) counts() (attached, detached, most int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.attached, l.detached, l.most
}

// newParkRig serves an agent that calls the tools of calls in order, the
// first of them background work, with escalation on, alice as the
// caller, and a policy that asks about issue_refund and issue_credit.
func newParkRig(t *testing.T, calls []string, opts ...Option) *parkRig {
	t.Helper()
	rig := &parkRig{model: &worksThenAsks{calls: calls}, store: &MemoryStore{}, release: make(chan struct{}), stopped: make(chan struct{})}
	var tools []agenttool.Tool
	tools = append(tools, backgroundWork(rig.release, rig.stopped))
	for _, name := range []string{"issue_refund", "issue_credit"} {
		tools = append(tools, agenttool.NewFunc(name, "moves money", json.RawMessage(`{"type":"object"}`),
			func(context.Context, agenttool.Call) (agenttool.Result, error) {
				rig.mu.Lock()
				rig.refunds++
				rig.mu.Unlock()
				return agenttool.Text("done"), nil
			}))
	}
	asks := func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		if info.Call.Name == "issue_refund" || info.Call.Name == "issue_credit" {
			return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "a person approves money moving"}, nil
		}
		return nil, nil
	}
	cfg := agentturn.Config{Model: rig.model, Tasks: true, Tools: tools, BeforeToolCall: asks}
	all := append([]Option{WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})), WithEscalation(), WithConversationStore(rig.store)}, opts...)
	rig.exec = New(cfg, all...)
	rig.h = rig.exec.RequestHandler()
	return rig
}

// asksForARefund is the usual rig: background work, then a refund the
// caller is asked about.
func asksForARefund(t *testing.T, opts ...Option) *parkRig {
	t.Helper()
	return newParkRig(t, []string{"work", "issue_refund"}, opts...)
}

func (r *parkRig) refunded() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refunds
}

// ask sends msg, the first message, and returns the input-required
// task with the call it waits on: the one the caller is asked about, or
// the first call to a tool the caller owns.
func (r *parkRig) ask(t *testing.T, msg *a2a.Message) (*a2a.Task, string) {
	t.Helper()
	res, err := r.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: msg})
	if err != nil {
		t.Fatal(err)
	}
	task := res.(*a2a.Task)
	if task.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("task = %s %q, want input-required", task.Status.State, taskText(task))
	}
	return task, waitingOn(t, task)
}

// waitingOn is the ID of the call an input-required task waits on.
func waitingOn(t *testing.T, task *a2a.Task) string {
	t.Helper()
	if esc, _ := task.Status.Message.Metadata[MetaEscalatedCalls].([]any); len(esc) == 1 {
		return esc[0].(map[string]any)["call_id"].(string)
	}
	if ids, _ := task.Status.Message.Metadata[MetaPendingCalls].([]any); len(ids) == 1 {
		return ids[0].(string)
	}
	t.Fatalf("the task waits on %v / %v, want one call", task.Status.Message.Metadata[MetaEscalatedCalls], task.Status.Message.Metadata[MetaPendingCalls])
	return ""
}

// approval is the message that approves or refuses call.
func approval(task *a2a.Task, call string, approve bool) *a2a.Message {
	return a2a.NewMessageForTask(a2a.MessageRoleUser, task, ApprovalPart(Approval{CallID: call, Approve: approve}))
}

// send sends msg without waiting for its task to end, and returns what
// the send answered.
func (r *parkRig) send(t *testing.T, msg *a2a.Message) *a2a.Task {
	t.Helper()
	res, err := r.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: msg, Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	return res.(*a2a.Task)
}

// final polls the task until it is final.
func (r *parkRig) final(t *testing.T, id a2a.TaskID) *a2a.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		task, err := r.h.OnGetTask(as("a-token"), &a2a.TaskQueryParams{ID: id})
		if err == nil && task.Status.State.Terminal() {
			return task
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("task %s never ended", id)
	return nil
}

// state polls the task until it is in state.
func (r *parkRig) state(t *testing.T, id a2a.TaskID, state a2a.TaskState) *a2a.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		task, err := r.h.OnGetTask(as("a-token"), &a2a.TaskQueryParams{ID: id})
		if err == nil && task.Status.State == state {
			return task
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("task %s never reached %s", id, state)
	return nil
}

// requests polls until the model has seen n requests.
func (r *parkRig) requests(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(r.model.seen()) >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the model saw %d requests, want %d", len(r.model.seen()), n)
}

// stillRunning fails the test when the background task was cancelled.
func (r *parkRig) stillRunning(t *testing.T, when string) {
	t.Helper()
	select {
	case <-r.stopped:
		t.Fatalf("the agent's background task was cancelled %s", when)
	case <-time.After(50 * time.Millisecond):
	}
}

// ended fails the test when the background task was left running.
func (r *parkRig) ended(t *testing.T, when string) {
	t.Helper()
	select {
	case <-r.stopped:
	case <-time.After(5 * time.Second):
		t.Fatalf("the agent's background task was left running %s", when)
	}
}

// noParks fails the test when the executor still holds an agent.
func (r *parkRig) noParks(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.exec.mu.Lock()
		n, busy := len(r.exec.parks), len(r.exec.busy)
		r.exec.mu.Unlock()
		if n == 0 && busy == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the executor holds %d parked agent(s) and %d busy conversation(s)", n, busy)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAnApprovalLeavesTheAgentsBackgroundWorkRunning pins A4: a task that
// stops for its caller's answer while its agent's background work runs
// keeps that work, and the answer resumes the same agent: the work's
// late result reaches it, and the A2A task ends once the work has. One
// record is attached for all of it, and let go of when the task ends.
func TestAnApprovalLeavesTheAgentsBackgroundWorkRunning(t *testing.T) {
	for _, approve := range []bool{true, false} {
		name := "refused"
		if approve {
			name = "approved"
		}
		t.Run(name, func(t *testing.T) {
			var log attachLog
			rig := asksForARefund(t, WithRecorderFor(log.attach))
			task, call := rig.ask(t, userMessage("refund me"))
			rig.stillRunning(t, "by the question")
			if attached, detached, _ := log.counts(); attached != 1 || detached != 0 {
				t.Errorf("after the question %d records are attached and %d let go of, want the one the park holds", attached, detached)
			}
			rig.send(t, approval(task, call, approve))
			// The refund ran or was refused, the model answered, and the
			// task is held for the work, which the question did not end.
			held := rig.state(t, task.ID, a2a.TaskStateWorking)
			rig.requests(t, 3)
			rig.stillRunning(t, "by the answer")
			if m := held.Status.Message; m != nil {
				if meta, _ := m.Metadata[MetaHeld].(map[string]any); meta != nil && meta["tasks"] != float64(1) {
					t.Errorf("the held task's %s = %v, want 1 task", MetaHeld, m.Metadata[MetaHeld])
				}
			}
			if want := map[bool]int{true: 1, false: 0}[approve]; rig.refunded() != want {
				t.Errorf("the refund ran %d times, want %d", rig.refunded(), want)
			}
			close(rig.release)
			done := rig.final(t, task.ID)
			if done.Status.State != a2a.TaskStateCompleted {
				t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
			}
			if text := taskText(done); !strings.Contains(text, "the answer is 42") {
				t.Errorf("the task's answer = %q, want the run the late result started", text)
			}
			stored, _ := rig.store.Load(context.Background(), task.ContextID)
			if users, late := userTexts(stored), lateTexts(stored); len(users) != 1 || len(late) != 1 || !strings.Contains(late[0], "the answer is 42") {
				t.Errorf("the stored conversation's user messages = %q and late outputs = %q, want the prompt, and the late result once", users, late)
			}
			rig.noParks(t)
			if attached, detached, most := log.counts(); attached != 1 || detached != 1 || most != 1 {
				t.Errorf("records attached %d, let go of %d, at most %d at once; want one attached and let go of once", attached, detached, most)
			}
			log.mu.Lock()
			defer log.mu.Unlock()
			if len(log.triggers) != 3 {
				t.Fatalf("the agent ran %d times, want the question, the answer and the late result's run", len(log.triggers))
			}
			for _, tr := range log.triggers[:2] {
				if tr.Kind != "a2a" || tr.Ref != "alice" {
					t.Errorf("a run's trigger = %+v, want the caller's", tr)
				}
			}
		})
	}
}

// TestAnAnswerToACallerToolLeavesTheWorkRunning: the caller's own tool is
// the call the task waits on, and the caller's output answers it, on the
// agent that is parked.
func TestAnAnswerToACallerToolLeavesTheWorkRunning(t *testing.T) {
	rig := newParkRig(t, []string{"work", "remote"})
	task, call := rig.ask(t, declaring("remote", "go"))
	rig.stillRunning(t, "by the question")
	msg := a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.DataPart{Data: map[string]any{"type": "function_call_output", "call_id": call, "output": "remote-ran"}})
	rig.send(t, msg)
	rig.state(t, task.ID, a2a.TaskStateWorking)
	rig.requests(t, 3)
	rig.stillRunning(t, "by the answer")
	close(rig.release)
	done := rig.final(t, task.ID)
	if done.Status.State != a2a.TaskStateCompleted || !strings.Contains(taskText(done), "the answer is 42") {
		t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
	}
	rig.noParks(t)
}

// TestTwoQuestionsInARowKeepTheWork: the agent asks again after the first
// answer, and the work it started before the first question is still
// running at the second and at the end, on one record.
func TestTwoQuestionsInARowKeepTheWork(t *testing.T) {
	var log attachLog
	rig := newParkRig(t, []string{"work", "issue_refund", "issue_credit"}, WithRecorderFor(log.attach))
	task, call := rig.ask(t, userMessage("refund me"))
	res := rig.send(t, approval(task, call, true))
	if res.Status.State != a2a.TaskStateInputRequired && res.Status.State != a2a.TaskStateWorking {
		t.Fatalf("after the first answer the task is %s", res.Status.State)
	}
	second := rig.state(t, task.ID, a2a.TaskStateInputRequired)
	for second.Status.Message == nil || second.Status.Message.Metadata[MetaEscalatedCalls] == nil || waitingOn(t, second) == call {
		time.Sleep(10 * time.Millisecond)
		second = rig.state(t, task.ID, a2a.TaskStateInputRequired)
	}
	rig.stillRunning(t, "by the first answer")
	rig.send(t, approval(second, waitingOn(t, second), true))
	rig.state(t, task.ID, a2a.TaskStateWorking)
	rig.requests(t, 4)
	rig.stillRunning(t, "by the second answer")
	if rig.refunded() != 2 {
		t.Errorf("%d calls ran, want both", rig.refunded())
	}
	close(rig.release)
	if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted || !strings.Contains(taskText(done), "the answer is 42") {
		t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
	}
	rig.noParks(t)
	if attached, detached, most := log.counts(); attached != 1 || detached != 1 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want one of each", attached, detached, most)
	}
}

// TestALateResultWhileParkedStartsNoRun: the work ends while the task
// waits for its caller, and its late result is queued for the run that
// answers, which takes it once, with the answer's output.
func TestALateResultWhileParkedStartsNoRun(t *testing.T) {
	rig := asksForARefund(t)
	task, call := rig.ask(t, userMessage("refund me"))
	close(rig.release)
	time.Sleep(200 * time.Millisecond)
	if n := len(rig.model.seen()); n != 2 {
		t.Fatalf("the model answered %d requests while the task waited for its caller, want the 2 of the question", n)
	}
	rig.send(t, approval(task, call, true))
	done := rig.final(t, task.ID)
	if done.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
	}
	seen := rig.model.seen()
	if len(seen) != 3 {
		t.Fatalf("the model answered %d requests, want 3: the answer's run took the late result with it", len(seen))
	}
	late := 0
	for _, u := range seen[2] {
		if strings.Contains(u, "the answer is 42") {
			late++
		}
	}
	if late != 1 {
		t.Errorf("the answer's run read the late result %d times: %q", late, seen[2])
	}
	rig.noParks(t)
}

// TestAWrongAnswerLeavesTheAgentParked: a message that does not answer
// the call repeats the question, and the agent, with its work, waits for
// the right one.
func TestAWrongAnswerLeavesTheAgentParked(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach))
	task, call := rig.ask(t, userMessage("refund me"))
	wrong := a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.TextPart{Text: "never mind"})
	res, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: wrong})
	if err != nil {
		t.Fatal(err)
	}
	if again := res.(*a2a.Task); again.Status.State != a2a.TaskStateInputRequired || waitingOn(t, again) != call {
		t.Fatalf("after a wrong answer the task = %s waiting on %v, want the same question", again.Status.State, again.Status.Message.Metadata)
	}
	rig.stillRunning(t, "by a message that answered nothing")
	rig.exec.mu.Lock()
	parks := len(rig.exec.parks)
	rig.exec.mu.Unlock()
	if parks != 1 {
		t.Errorf("%d agents are parked, want the one", parks)
	}
	rig.send(t, approval(task, call, true))
	rig.state(t, task.ID, a2a.TaskStateWorking)
	rig.stillRunning(t, "by the right answer")
	close(rig.release)
	if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
	}
	rig.noParks(t)
	if attached, detached, most := log.counts(); attached != 1 || detached != 1 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want one of each", attached, detached, most)
	}
}

// TestAHandoffBeforeTheQuestionStaysWithTheReceiver: the agent that asks
// is the receiver of a handoff made in the same task, and the work the
// sender started is still running. The answer resumes the receiver, also
// when its message declares tools, which are offered under the
// receiver's configuration and not the one the task started under.
func TestAHandoffBeforeTheQuestionStaysWithTheReceiver(t *testing.T) {
	release, stopped := make(chan struct{}), make(chan struct{})
	var served []string
	var mu sync.Mutex
	serve := func(name string) func(context.Context, *openresponses.Request) error {
		return func(context.Context, *openresponses.Request) error {
			mu.Lock()
			served = append(served, name)
			mu.Unlock()
			return nil
		}
	}
	var refunds int
	refund := agenttool.NewFunc("issue_refund", "refunds a charge", json.RawMessage(`{"type":"object"}`),
		func(context.Context, agenttool.Call) (agenttool.Result, error) {
			mu.Lock()
			refunds++
			mu.Unlock()
			return agenttool.Text("refunded"), nil
		})
	receiver := agentturn.Config{Name: "refunds", Model: &worksThenAsks{calls: []string{"issue_refund"}}, Tasks: true, Tools: []agenttool.Tool{refund},
		BeforeToolCall: holds("issue_refund", "a person approves refunds"), BeforeModelCall: serve("refunds")}
	sender := agentturn.Config{Name: "triage", Model: &worksThenAsks{calls: []string{"work", "transfer_to_billing"}}, Tasks: true,
		Tools:           []agenttool.Tool{backgroundWork(release, stopped), transferToBilling},
		BeforeModelCall: serve("triage")}
	exec := New(sender, WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})), WithEscalation(),
		WithHandoff(func(context.Context, *agentturn.RunEnd, []*agentturn.ToolEnd) (agentturn.Config, bool) {
			return receiver, true
		}))
	h := exec.RequestHandler()
	res, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: userMessage("refund me")})
	if err != nil {
		t.Fatal(err)
	}
	task := res.(*a2a.Task)
	if task.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("task = %s %q, want input-required", task.Status.State, taskText(task))
	}
	select {
	case <-stopped:
		t.Fatal("the sender's work was cancelled by the receiver's question")
	case <-time.After(50 * time.Millisecond):
	}
	mu.Lock()
	served = nil
	mu.Unlock()
	msg := approval(task, waitingOn(t, task), true)
	msg.SetMeta(MetaCallerTools, []any{map[string]any{"type": "function", "name": "extra", "parameters": map[string]any{"type": "object"}}})
	if _, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: msg, Config: nonBlocking}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(served)
		mu.Unlock()
		if n >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the answer's run never called the model")
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	if len(served) != 1 || served[0] != "refunds" || refunds != 1 {
		t.Errorf("the answer's run was served by %v and the refund ran %d times, want the receiver once", served, refunds)
	}
	mu.Unlock()
	select {
	case <-stopped:
		t.Fatal("the sender's work was cancelled by the answer")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	deadline = time.Now().Add(5 * time.Second)
	for {
		got, err := h.OnGetTask(as("a-token"), &a2a.TaskQueryParams{ID: task.ID})
		if err == nil && got.Status.State.Terminal() {
			if got.Status.State != a2a.TaskStateCompleted {
				t.Fatalf("task ended %s %q", got.Status.State, taskText(got))
			}
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			t.Logf("served %v refunds %d", served, refunds)
			mu.Unlock()
			stored, _ := exec.store.Load(context.Background(), task.ContextID)
			t.Logf("stored: %s", itemTypes(stored))
			t.Fatalf("task never ended: %v", got.Status.State)
		}
		time.Sleep(10 * time.Millisecond)
	}
	exec.mu.Lock()
	defer exec.mu.Unlock()
	if len(exec.parks) != 0 || len(exec.busy) != 0 {
		t.Errorf("the executor holds %d parks and %d conversations", len(exec.parks), len(exec.busy))
	}
}

// TestACancelEndsAParkedAgentsWork: tasks/cancel on a task waiting for
// its caller's answer ends the work its agent left running, lets go of
// the record, and settles the calls it waited on under a record of its
// own, never beside the park's.
func TestACancelEndsAParkedAgentsWork(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach))
	task, call := rig.ask(t, userMessage("refund me"))
	rig.stillRunning(t, "by the question")
	if _, err := rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: task.ID}); err != nil {
		t.Fatal(err)
	}
	if got := rig.final(t, task.ID); got.Status.State != a2a.TaskStateCanceled {
		t.Errorf("task ended %s, want canceled", got.Status.State)
	}
	rig.ended(t, "by the cancel")
	rig.noParks(t)
	stored, _ := rig.store.Load(context.Background(), task.ContextID)
	if n := len(unanswered(stored)); n != 0 {
		t.Errorf("the stored conversation holds %d unanswered call(s) after the cancel", n)
	}
	if attached, detached, most := log.counts(); attached != 2 || detached != 2 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want the park's and the settlement's, never together", attached, detached, most)
	}
	// An answer to the settled call is refused, as any late answer is.
	late := a2a.NewMessageForTask(a2a.MessageRoleUser, task, ApprovalPart(Approval{CallID: call, Approve: true}))
	if _, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: late}); err == nil {
		t.Error("an approval of a call the cancel settled was accepted")
	}
	if rig.refunded() != 0 {
		t.Errorf("the refund ran %d times after a cancel", rig.refunded())
	}
}

// TestAnotherTaskTakingTheConversationEndsThePark: a message that
// names the conversation and no task is a new task on it, and the agent
// the old task left waiting is not answered any more: its work ends and
// its record is let go of before the new task attaches its own.
func TestAnotherTaskTakingTheConversationEndsThePark(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach))
	task, _ := rig.ask(t, userMessage("refund me"))
	rig.stillRunning(t, "by the question")
	next := userMessage("never mind")
	next.ContextID = task.ContextID
	res, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: next})
	if err != nil {
		t.Fatal(err)
	}
	again := res.(*a2a.Task)
	// The call the old task asked about was never answered, so the new
	// task's agent asks again: a new call, on a new agent with no work.
	if again.ID == task.ID || again.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("the new task = %s %s, want a new task waiting on its caller", again.ID, again.Status.State)
	}
	rig.ended(t, "by a task that took the conversation")
	rig.noParks(t)
	if attached, detached, most := log.counts(); attached != 2 || detached != 2 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want the park's and the new task's, never together", attached, detached, most)
	}
}

// TestTheEndOfAParksContextEndsIt: a host that stops cancels the context
// its RecorderFor returned, and the agent parked on it ends with it: the
// work is cancelled and the record let go of, with no cancel from the
// caller. The caller's answer then goes the way it does after a restart.
func TestTheEndOfAParksContextEndsIt(t *testing.T) {
	var log attachLog
	var mu sync.Mutex
	var stop context.CancelFunc
	record := func(ctx context.Context, id string, a *agentturn.Agent) (context.Context, func(), error) {
		ctx, cancel := context.WithCancel(ctx)
		mu.Lock()
		stop = cancel
		mu.Unlock()
		return log.attach(ctx, id, a)
	}
	rig := asksForARefund(t, WithRecorderFor(record))
	task, call := rig.ask(t, userMessage("refund me"))
	rig.stillRunning(t, "by the question")
	mu.Lock()
	stop()
	mu.Unlock()
	rig.ended(t, "by the end of its context")
	rig.noParks(t)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, detached, _ := log.counts(); detached == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the record was not let go of")
		}
		time.Sleep(5 * time.Millisecond)
	}
	rig.send(t, approval(task, call, true))
	done := rig.final(t, task.ID)
	if done.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
	}
	if rig.refunded() != 1 {
		t.Errorf("the refund ran %d times, want once, by the new agent the answer built", rig.refunded())
	}
	rig.noParks(t)
	if attached, detached, most := log.counts(); attached != 2 || detached != 2 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want the park's and the answer's, never together", attached, detached, most)
	}
}

// TestTheBoundEndsAParkAndTheAnswerStillWorks: after WithParkedFor the
// agent's work is ended and the record let go of, and the conversation
// waits on the answer as it does after a restart: the answer, when it
// comes, resumes a new agent from the stored conversation.
func TestTheBoundEndsAParkAndTheAnswerStillWorks(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach), WithParkedFor(100*time.Millisecond))
	task, call := rig.ask(t, userMessage("refund me"))
	rig.ended(t, "past the bound")
	rig.noParks(t)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, detached, _ := log.counts(); detached == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the record was not let go of")
		}
		time.Sleep(5 * time.Millisecond)
	}
	rig.send(t, approval(task, call, true))
	done := rig.final(t, task.ID)
	if done.Status.State != a2a.TaskStateCompleted || rig.refunded() != 1 {
		t.Fatalf("task ended %s %q, the refund ran %d times", done.Status.State, taskText(done), rig.refunded())
	}
	rig.noParks(t)
	if attached, detached, most := log.counts(); attached != 2 || detached != 2 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want the park's and the answer's, never together", attached, detached, most)
	}
}

// TestTheBoundWaitsForACancelOfAnotherTask: a cancel of another task
// holds the conversation and takes no park but its own, so a bound that
// passes meanwhile ends the park once the conversation is free, rather
// than never.
func TestTheBoundWaitsForACancelOfAnotherTask(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach), WithParkedFor(200*time.Millisecond))
	task, _ := rig.ask(t, userMessage("refund me"))
	_, release, _, _ := rig.exec.claimCancel(task.ContextID, "another-task")
	if release == nil {
		t.Fatal("the conversation of a parked agent was not free")
	}
	time.Sleep(400 * time.Millisecond)
	if _, detached, _ := log.counts(); detached != 0 {
		t.Errorf("the park was ended while the conversation was held")
	}
	release()
	rig.ended(t, "past the bound")
	rig.noParks(t)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, detached, _ := log.counts(); detached == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the record was not let go of")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAParkedForOfLessThanNothingKeepsNoAgent: a negative bound turns
// the park off, and the work ends with the question as it did before
// agents were parked.
func TestAParkedForOfLessThanNothingKeepsNoAgent(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach), WithParkedFor(-1))
	task, call := rig.ask(t, userMessage("refund me"))
	rig.ended(t, "with no park to keep it")
	rig.noParks(t)
	if attached, detached, _ := log.counts(); attached != 1 || detached != 1 {
		t.Errorf("records attached %d, let go of %d, want the question's let go of", attached, detached)
	}
	rig.send(t, approval(task, call, true))
	if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted || rig.refunded() != 1 {
		t.Fatalf("task ended %s %q, the refund ran %d times", done.Status.State, taskText(done), rig.refunded())
	}
}

// TestNoParkWhenNothingIsInMotion: a question with no work running
// parks nothing, and costs nothing: the agent goes with the task.
func TestNoParkWhenNothingIsInMotion(t *testing.T) {
	var log attachLog
	rig := newParkRig(t, []string{"issue_refund"}, WithRecorderFor(log.attach))
	task, call := rig.ask(t, userMessage("refund me"))
	rig.exec.mu.Lock()
	parks := len(rig.exec.parks)
	rig.exec.mu.Unlock()
	if parks != 0 {
		t.Errorf("%d agents are parked for a task with no work in motion", parks)
	}
	if attached, detached, _ := log.counts(); attached != 1 || detached != 1 {
		t.Errorf("records attached %d, let go of %d, want the question's let go of at once", attached, detached)
	}
	rig.send(t, approval(task, call, true))
	if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task ended %s %q", done.Status.State, taskText(done))
	}
}

// TestAnAnswerAndACancelAtOnce: whichever wins, the work ends or the task
// finishes, no agent stays parked, and no two records are on the session
// at once.
func TestAnAnswerAndACancelAtOnce(t *testing.T) {
	for i := 0; i < 20; i++ {
		var log attachLog
		rig := asksForARefund(t, WithRecorderFor(log.attach))
		task, call := rig.ask(t, userMessage("refund me"))
		var wg sync.WaitGroup
		wg.Add(2)
		start := make(chan struct{})
		go func() {
			defer wg.Done()
			<-start
			_, _ = rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: approval(task, call, true), Config: nonBlocking})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _ = rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: task.ID})
		}()
		close(start)
		wg.Wait()
		close(rig.release)
		rig.settled(t, task.ID)
		rig.noParks(t)
		if attached, detached, most := log.counts(); attached != detached || most != 1 {
			t.Fatalf("round %d: records attached %d, let go of %d, at most %d at once", i, attached, detached, most)
		}
	}
}

// TestAnAnswerAndTheBoundAtOnce: the bound passes as the answer arrives;
// the answer is served either by the parked agent or, past the bound, by
// a new one, the refund runs once, and nothing stays parked.
func TestAnAnswerAndTheBoundAtOnce(t *testing.T) {
	for i := 0; i < 20; i++ {
		var log attachLog
		rig := asksForARefund(t, WithRecorderFor(log.attach), WithParkedFor(20*time.Millisecond))
		task, call := rig.ask(t, userMessage("refund me"))
		time.Sleep(time.Duration(i) * time.Millisecond)
		rig.send(t, approval(task, call, true))
		close(rig.release)
		done := rig.final(t, task.ID)
		if done.Status.State != a2a.TaskStateCompleted || rig.refunded() != 1 {
			t.Fatalf("round %d: task ended %s %q, the refund ran %d times", i, done.Status.State, taskText(done), rig.refunded())
		}
		rig.noParks(t)
		if attached, detached, most := log.counts(); attached != detached || most != 1 {
			t.Fatalf("round %d: records attached %d, let go of %d, at most %d at once", i, attached, detached, most)
		}
	}
}

// settled polls until the task is final or the executor has let go of
// everything and the task has no more to do, which a cancel that raced an
// answer may leave as working or canceled.
func (r *parkRig) settled(t *testing.T, id a2a.TaskID) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		task, err := r.h.OnGetTask(as("a-token"), &a2a.TaskQueryParams{ID: id})
		if err == nil && (task.Status.State.Terminal() || task.Status.State == a2a.TaskStateInputRequired) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("task %s never settled", id)
}

// TestAnAnswerKeepsTheHostsConfiguration: what RecorderFor set on the
// agent, a blocking hook and another model name, holds for the answered
// run whatever tools the answering message declares, and the tools it
// declares are the ones offered.
func TestAnAnswerKeepsTheHostsConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, answer bool
	}{
		{name: "the answer declares no tool the task did", first: true},
		{name: "the answer declares a tool the task did not", answer: true},
		{name: "both declare the tool", first: true, answer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
				cfg := a.Config()
				cfg.ModelName = "host-model"
				prev := cfg.BeforeToolCall
				cfg.BeforeToolCall = func(ctx context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
					if info.Call.Name == "issue_credit" {
						return &agentturn.ToolDecision{Action: agentturn.Block, Reason: "the host blocks credit"}, nil
					}
					if prev != nil {
						return prev(ctx, info)
					}
					return nil, nil
				}
				return ctx, func() {}, a.SetConfig(cfg)
			}
			rig := newParkRig(t, []string{"work", "issue_refund", "issue_credit", "extra"}, WithRecorderFor(record))
			defer close(rig.release)
			first := userMessage("refund me")
			if tc.first {
				first = declaring("extra", "refund me")
			}
			task, call := rig.ask(t, first)
			msg := approval(task, call, true)
			if tc.answer {
				msg.SetMeta(MetaCallerTools, []any{map[string]any{"type": "function", "name": "extra", "parameters": map[string]any{"type": "object"}}})
			}
			rig.send(t, msg)
			// The refund's run goes on to the blocked call and then to
			// "extra", which is the caller's only when it is declared.
			rig.requests(t, 4)
			if tc.answer {
				got := rig.state(t, task.ID, a2a.TaskStateInputRequired)
				for deadline := time.Now().Add(5 * time.Second); got.Status.Message.Metadata[MetaPendingCalls] == nil || waitingOn(t, got) == call; got = rig.state(t, task.ID, a2a.TaskStateInputRequired) {
					if time.Now().After(deadline) {
						t.Fatalf("the task never waited on the caller's tool: %v", got.Status.Message.Metadata)
					}
					time.Sleep(5 * time.Millisecond)
				}
			} else {
				rig.requests(t, 5)
			}
			if n := rig.refunded(); n != 1 {
				t.Errorf("%d calls of the agent's ran, want the refund and not the blocked credit", n)
			}
			rig.model.mu.Lock()
			defer rig.model.mu.Unlock()
			for i := 2; i < 4; i++ {
				if rig.model.models[i] != "host-model" {
					t.Errorf("request %d was sent to %q, want the host's model", i, rig.model.models[i])
				}
				if got := slices.Contains(rig.model.offered[i], "extra"); got != tc.answer {
					t.Errorf("request %d offered %v, want the caller's tool offered = %v", i, rig.model.offered[i], tc.answer)
				}
			}
		})
	}
}

// TestACancelWaitsForTheConversationToEndItsPark: a cancel of a parked
// task whose conversation another holds does not answer canceled with
// the work still running: it waits for the conversation, ends the park
// and settles the calls.
func TestACancelWaitsForTheConversationToEndItsPark(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach))
	task, _ := rig.ask(t, userMessage("refund me"))
	_, release, _, _ := rig.exec.claimCancel(task.ContextID, "another-task")
	if release == nil {
		t.Fatal("the conversation of a parked agent was not free")
	}
	done := make(chan error, 1)
	go func() {
		_, err := rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: task.ID})
		done <- err
	}()
	select {
	case err := <-done:
		t.Errorf("the cancel answered (%v) while the conversation was held", err)
	case <-time.After(200 * time.Millisecond):
	}
	rig.stillRunning(t, "while the conversation was held")
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cancel never answered")
	}
	rig.ended(t, "by the cancel")
	rig.noParks(t)
	stored, _ := rig.store.Load(context.Background(), task.ContextID)
	if n := len(unanswered(stored)); n != 0 {
		t.Errorf("the stored conversation holds %d unanswered call(s) after the cancel", n)
	}
	if attached, detached, most := log.counts(); attached != 2 || detached != 2 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want the park's and the settlement's, never together", attached, detached, most)
	}
}

// TestARefusedMessageLeavesAnotherTasksPark: an approval sent without its
// task ID is another task's, and is refused; the parked agent and its work
// are left, and the right answer resumes it.
func TestARefusedMessageLeavesAnotherTasksPark(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach))
	task, call := rig.ask(t, userMessage("refund me"))
	stray := a2a.NewMessage(a2a.MessageRoleUser, ApprovalPart(Approval{CallID: call, Approve: true}))
	stray.ContextID = task.ContextID
	res, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: stray})
	if err == nil {
		if other := res.(*a2a.Task); other.ID == task.ID || !strings.Contains(taskText(other), "answers no pending call") {
			t.Fatalf("the stray approval was taken: task %s %s %q", other.ID, other.Status.State, taskText(other))
		}
	}
	rig.stillRunning(t, "by a refused message")
	if err == nil {
		// The stray task listed no call, so its cancel settles none.
		if _, err := rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: res.(*a2a.Task).ID}); err != nil {
			t.Fatal(err)
		}
		rig.stillRunning(t, "by the cancel of the refused message's task")
	}
	rig.send(t, approval(task, call, true))
	rig.state(t, task.ID, a2a.TaskStateWorking)
	rig.stillRunning(t, "by the right answer")
	close(rig.release)
	if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted || rig.refunded() != 1 {
		t.Fatalf("task ended %s %q, the refund ran %d times", done.Status.State, taskText(done), rig.refunded())
	}
	rig.noParks(t)
	if attached, detached, most := log.counts(); attached != 1 || detached != 1 || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once; want one of each", attached, detached, most)
	}
}

// TestTwoTasksOfAConversationCanceledTogether: one task's agent is parked
// and another, whose message was refused, waits on the same call; the
// parked one's cancel arrives while the other's holds the conversation.
// Both answer canceled, the parked work ends, its record is let go of
// before the settlement attaches its own, and the calls are settled.
func TestTwoTasksOfAConversationCanceledTogether(t *testing.T) {
	var log attachLog
	var mu sync.Mutex
	attaches := 0
	settling, release := make(chan struct{}), make(chan struct{})
	record := func(ctx context.Context, id string, a *agentturn.Agent) (context.Context, func(), error) {
		mu.Lock()
		attaches++
		n := attaches
		mu.Unlock()
		ctx, detach, err := log.attach(ctx, id, a)
		if n == 2 {
			// The other task's settlement, which holds the conversation.
			close(settling)
			<-release
		}
		return ctx, detach, err
	}
	rig := newParkRig(t, []string{"work", "remote"}, WithRecorderFor(record))
	task, _ := rig.ask(t, declaring("remote", "go"))
	next := userMessage("never mind")
	next.ContextID = task.ContextID
	res, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: next})
	if err != nil {
		t.Fatal(err)
	}
	other := res.(*a2a.Task)
	if other.ID == task.ID || other.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("the other task = %s %s, want a new task waiting on the call", other.ID, other.Status.State)
	}
	rig.stillRunning(t, "by a message that answered nothing")
	var wg sync.WaitGroup
	cancel := func(id a2a.TaskID) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: id}); err != nil {
				t.Error(err)
			}
		}()
	}
	cancel(other.ID)
	select {
	case <-settling:
	case <-time.After(5 * time.Second):
		t.Fatal("the other task's cancel never settled")
	}
	// The settlement attaches its record only once the park's is let go
	// of.
	rig.ended(t, "by the settlement of its calls")
	cancel(task.ID)
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	for _, id := range []a2a.TaskID{task.ID, other.ID} {
		if got := rig.final(t, id); got.Status.State != a2a.TaskStateCanceled {
			t.Errorf("task %s ended %s, want canceled", id, got.Status.State)
		}
	}
	rig.noParks(t)
	stored, _ := rig.store.Load(context.Background(), task.ContextID)
	if n := len(unanswered(stored)); n != 0 {
		t.Errorf("the stored conversation holds %d unanswered call(s) after the cancels", n)
	}
	if attached, detached, most := log.counts(); attached != detached || most != 1 {
		t.Errorf("records attached %d, let go of %d, at most %d at once", attached, detached, most)
	}
}

// hookedStore is a MemoryStore that also keeps the task a conversation
// waits on, and calls saved when it is told one.
type hookedStore struct {
	MemoryStore
	saved func()
}

func (s *hookedStore) SaveWaiting(ctx context.Context, contextID, task string) error {
	if s.saved != nil {
		s.saved()
	}
	return s.MemoryStore.SaveWaiting(ctx, contextID, task)
}

// TestAParkThatCannotBeKeptEndsWithTheConversationHeld: the run's context
// ends, or the task is canceled, while a message that answers nothing is
// being served, so the agent cannot be left parked: its record is let go
// of before the conversation is free. The cancel then settles the calls the
// message left asked, under a record of its own.
func TestAParkThatCannotBeKeptEndsWithTheConversationHeld(t *testing.T) {
	for _, cancelTask := range []bool{false, true} {
		name := "the context ends"
		if cancelTask {
			name = "the task is canceled"
		}
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var stop context.CancelFunc
			var recording context.Context
			var rig *parkRig
			var heldAtDetach []bool
			record := func(ctx context.Context, id string, _ *agentturn.Agent) (context.Context, func(), error) {
				ctx, cancel := context.WithCancel(ctx)
				mu.Lock()
				stop, recording = cancel, ctx
				mu.Unlock()
				return ctx, func() {
					rig.exec.mu.Lock()
					held := rig.exec.busy[id] != nil
					rig.exec.mu.Unlock()
					mu.Lock()
					heldAtDetach = append(heldAtDetach, held)
					mu.Unlock()
				}, nil
			}
			store := &hookedStore{}
			rig = asksForARefund(t, WithRecorderFor(record), WithConversationStore(store))
			task, _ := rig.ask(t, userMessage("refund me"))
			canceled := make(chan struct{})
			store.saved = func() {
				store.saved = nil
				mu.Lock()
				stop, recording := stop, recording
				mu.Unlock()
				if !cancelTask {
					stop()
					close(canceled)
					return
				}
				go func() {
					defer close(canceled)
					_, _ = rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: task.ID})
				}()
				<-recording.Done()
			}
			wrong := a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.TextPart{Text: "never mind"})
			_, _ = rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: wrong})
			<-canceled
			rig.ended(t, "by the end of its context")
			rig.noParks(t)
			mu.Lock()
			defer mu.Unlock()
			want := []bool{true}
			if cancelTask {
				want = append(want, true)
				if tr, _ := store.Load(context.Background(), task.ContextID); len(unanswered(tr)) != 0 {
					t.Errorf("the cancel left %d calls unanswered", len(unanswered(tr)))
				}
			}
			if !slices.Equal(heldAtDetach, want) {
				t.Errorf("the conversation was held when a record was let go of: %v, want %v", heldAtDetach, want)
			}
		})
	}
}

// gatedTask is a task handle that holds back its terminal state: the
// agent reads it when the task ends, and reading closes reading and then
// waits for gate.
type gatedTask struct {
	agenttool.Task
	reading chan<- struct{}
	gate    <-chan struct{}
	once    sync.Once
}

func (g *gatedTask) State(ctx context.Context) (agenttool.TaskState, error) {
	st, err := g.Task.State(ctx)
	if err == nil && st.Status == agenttool.TaskCompleted {
		g.once.Do(func() { close(g.reading) })
		<-g.gate
	}
	return st, err
}

// gatedWork is tool with the handle of the task it hands back gated.
func gatedWork(tool agenttool.Tool, reading chan<- struct{}, gate <-chan struct{}) agenttool.Tool {
	return agenttool.NewFunc(tool.Name(), tool.Description(), nil, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
		res, err := tool.Execute(ctx, call)
		if res.Task != nil {
			res.Task = &gatedTask{Task: res.Task, reading: reading, gate: gate}
		}
		return res, err
	})
}

// TestALateResultOnItsWayParksTheAgent: the background task has ended and
// left the agent's tasks, and its late result is not queued yet, when the
// run stops for the caller: the agent is parked, and the answer's run
// reads the result.
func TestALateResultOnItsWayParksTheAgent(t *testing.T) {
	rig := asksForARefund(t)
	// The window is held open at the agent's reading of the task's end,
	// which is after the task left the agent's tasks and before its late
	// output is queued: the task's handle holds its state back.
	framing, frame := make(chan struct{}), make(chan struct{})
	for i, tool := range rig.exec.cfg.Tools {
		if tool.Name() == "work" {
			rig.exec.cfg.Tools[i] = gatedWork(tool, framing, frame)
		}
	}
	asks := rig.exec.cfg.BeforeToolCall
	var once sync.Once
	rig.exec.cfg.BeforeToolCall = func(ctx context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		if info.Call.Name == "issue_refund" {
			once.Do(func() {
				close(rig.release)
				<-framing
			})
		}
		return asks(ctx, info)
	}
	// The framing is let go of well after the question's run has ended,
	// and well before closing the agent's tasks would give up on it.
	time.AfterFunc(time.Second, func() { close(frame) })
	task, call := rig.ask(t, userMessage("refund me"))
	rig.exec.mu.Lock()
	parks := len(rig.exec.parks)
	rig.exec.mu.Unlock()
	if parks != 1 {
		t.Fatalf("%d agents are parked with a late result on its way, want 1", parks)
	}
	<-frame
	rig.send(t, approval(task, call, true))
	done := rig.final(t, task.ID)
	if done.Status.State != a2a.TaskStateCompleted || !strings.Contains(taskText(done), "the answer is 42") {
		t.Fatalf("task ended %s %q, want the late result read", done.Status.State, taskText(done))
	}
	rig.noParks(t)
}

// TestAMessageThatDoesNotAnswerKeepsTheParksDeadline: the bound runs from
// the question, whatever messages that answer nothing come meanwhile.
func TestAMessageThatDoesNotAnswerKeepsTheParksDeadline(t *testing.T) {
	rig := asksForARefund(t, WithParkedFor(time.Hour))
	task, call := rig.ask(t, userMessage("refund me"))
	deadline := func() time.Time {
		rig.exec.mu.Lock()
		defer rig.exec.mu.Unlock()
		p := rig.exec.parks[task.ID]
		if p == nil {
			t.Fatal("no agent is parked")
		}
		return p.deadline
	}
	first := deadline()
	time.Sleep(10 * time.Millisecond)
	wrong := a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.TextPart{Text: "never mind"})
	if _, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: wrong}); err != nil {
		t.Fatal(err)
	}
	if got := deadline(); !got.Equal(first) {
		t.Errorf("after a message that answered nothing the deadline moved by %v", got.Sub(first))
	}
	close(rig.release)
	rig.send(t, approval(task, call, true))
	rig.final(t, task.ID)
	rig.noParks(t)
}

// TestANewQuestionStartsANewBound: an agent asked again after an answered
// run is parked with a whole bound.
func TestANewQuestionStartsANewBound(t *testing.T) {
	rig := newParkRig(t, []string{"work", "issue_refund", "issue_credit"})
	task, call := rig.ask(t, userMessage("refund me"))
	deadline := func() (time.Time, bool) {
		rig.exec.mu.Lock()
		defer rig.exec.mu.Unlock()
		if p := rig.exec.parks[task.ID]; p != nil {
			return p.deadline, true
		}
		return time.Time{}, false
	}
	first, _ := deadline()
	time.Sleep(10 * time.Millisecond)
	// Waited for, so the cancel below comes after the second question's
	// status: the SDK fails a cancel that overlaps the message's end.
	again, next := rig.ask(t, approval(task, call, true))
	if again.ID != task.ID || next == call {
		t.Fatalf("task %s waits on %s, want a second question of task %s", again.ID, next, task.ID)
	}
	if got, ok := deadline(); !ok || !got.After(first) {
		t.Errorf("the second question's deadline is %v (parked %t), want one after the first's, %v", got, ok, first)
	}
	close(rig.release)
	if _, err := rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: task.ID}); err != nil {
		t.Fatal(err)
	}
	rig.noParks(t)
}

// TestOnlySoManyAgentsAreParked: past WithMaxParked a task that stops for
// its caller keeps no agent, and its work ends with the question; under
// no limit every one is kept.
func TestOnlySoManyAgentsAreParked(t *testing.T) {
	for _, tc := range []struct {
		name string
		max  int
		want int
	}{
		{name: "one", max: 1, want: 1},
		{name: "the default", max: 0, want: 2},
		{name: "no limit", max: -1, want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			var mu sync.Mutex
			var stops []chan struct{}
			work := agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
				stopped := make(chan struct{})
				mu.Lock()
				stops = append(stops, stopped)
				mu.Unlock()
				return backgroundWork(release, stopped).Execute(ctx, call)
			})
			rig := asksForARefund(t, WithMaxParked(tc.max))
			rig.exec.cfg.Tools[0] = work
			first, _ := rig.ask(t, userMessage("refund me"))
			second, _ := rig.ask(t, userMessage("refund me too"))
			rig.exec.mu.Lock()
			parks, busy := len(rig.exec.parks), len(rig.exec.busy)
			rig.exec.mu.Unlock()
			if parks != tc.want || busy != 0 {
				t.Errorf("%d agents parked and %d conversations held, want %d and 0", parks, busy, tc.want)
			}
			mu.Lock()
			stopped := stops[1]
			mu.Unlock()
			select {
			case <-stopped:
				if tc.want == 2 {
					t.Error("the second task's work ended with its question")
				}
			case <-time.After(100 * time.Millisecond):
				if tc.want == 1 {
					t.Error("the second task's work was left running with no agent parked")
				}
			}
			for _, id := range []a2a.TaskID{first.ID, second.ID} {
				if _, err := rig.h.OnCancelTask(as("a-token"), &a2a.TaskIDParams{ID: id}); err != nil {
					t.Fatal(err)
				}
			}
			rig.noParks(t)
		})
	}
}

// TestCloseEndsEveryPark: Close ends the parked agents' work and lets go
// of their records, also the one of a conversation that is held once it is
// free, and no agent is parked from then on.
func TestCloseEndsEveryPark(t *testing.T) {
	var log attachLog
	rig := asksForARefund(t, WithRecorderFor(log.attach))
	task, _ := rig.ask(t, userMessage("refund me"))
	rig.stillRunning(t, "by the question")
	_, release, _, _ := rig.exec.claimCancel(task.ContextID, "another-task")
	if release == nil {
		t.Fatal("the conversation of a parked agent was not free")
	}
	closed := make(chan error, 1)
	go func() { closed <- rig.exec.Close(context.Background()) }()
	select {
	case err := <-closed:
		t.Errorf("Close returned (%v) with a parked agent's conversation held", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case err := <-closed:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close never returned")
	}
	rig.ended(t, "by Close")
	rig.noParks(t)
	if attached, detached, _ := log.counts(); attached != 1 || detached != 1 {
		t.Errorf("records attached %d, let go of %d, want the park's let go of", attached, detached)
	}
	if err := rig.exec.Close(context.Background()); err != nil {
		t.Errorf("Close again: %v", err)
	}
}

// TestCloseReturnsWhenItsContextEnds: a record that is slow to let go of
// holds Close no longer than its context, a second call waits for it, and
// a task that stops for its caller afterwards parks nothing.
func TestCloseReturnsWhenItsContextEnds(t *testing.T) {
	letGo := make(chan struct{})
	var mu sync.Mutex
	detached := 0
	record := func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
		return ctx, func() {
			<-letGo
			mu.Lock()
			detached++
			mu.Unlock()
		}, nil
	}
	rig := asksForARefund(t, WithRecorderFor(record))
	rig.ask(t, userMessage("refund me"))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := rig.exec.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close = %v, want the context's end", err)
	}
	close(letGo)
	if err := rig.exec.Close(context.Background()); err != nil {
		t.Errorf("Close again: %v", err)
	}
	mu.Lock()
	n := detached
	mu.Unlock()
	if n != 1 {
		t.Errorf("after the second Close %d records are let go of, want 1", n)
	}
	rig.ask(t, userMessage("refund me too"))
	rig.exec.mu.Lock()
	parks, busy := len(rig.exec.parks), len(rig.exec.busy)
	rig.exec.mu.Unlock()
	if parks != 0 || busy != 0 {
		t.Errorf("a closed executor holds %d parked agent(s) and %d conversation(s)", parks, busy)
	}
}
