package a2amcp_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpclient"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/agentturn/front/a2amcp"
	a2atool "github.com/ChristopherDavenport/agentturn/tools/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// relays calls its tool with a user message's text and answers the
// call's output with "first: " and the output, and a late output with
// "late: " and its last line.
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
		w, err := em.FunctionCall("", m.tool)
		if err != nil {
			return err
		}
		args, _ := json.Marshal(a2atool.Args{Input: it.Text()})
		if err := w.Arguments(string(args)); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
	}
	return em.Complete()
}

// asking is a remote agent that asks for a colour on the first message of
// a task and answers with it on the next.
type asking struct{}

func (asking) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	if rc.StoredTask == nil {
		ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateInputRequired, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "which colour?"}))
		ev.Final = true
		return q.Write(ctx, ev)
	}
	var said []string
	for _, p := range rc.Message.Parts {
		if t, ok := p.(a2a.TextPart); ok {
			said = append(said, t.Text)
		}
	}
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "painted " + strings.Join(said, "")}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (asking) Cancel(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

// bridge serves handler as an A2A agent in this process and returns the
// agent as an a2amcp tool.
func bridge(t *testing.T, h a2asrv.RequestHandler, card *a2a.AgentCard, opts ...a2atool.Option) agenttool.Tool {
	t.Helper()
	card = a2atool.InProcessCard(card)
	client, err := a2aclient.NewFromCard(context.Background(), card, a2atool.WithInProcessHTTP(a2atool.InProcessJSONRPC(h)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	return a2amcp.Tool(client, card, append([]a2atool.Option{a2atool.WithName("agent"), a2atool.WithPollInterval(a2atool.MinPollInterval)}, opts...)...)
}

// servedWorker is a remote agent whose tool "work" answers "started" at
// once and "the answer is 42" from the background once release closes;
// stopped is closed when that work is cancelled instead.
func servedWorker(t *testing.T, release <-chan struct{}, stopped chan<- struct{}) agenttool.Tool {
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
	return bridge(t, a2asrv.NewHandler(fronta2a.New(cfg)), fronta2a.AgentCard(context.Background(), cfg, "", ""))
}

// mcpTool serves tool over MCP in memory and returns the tool an MCP
// client with tasks and elicitation sees.
func mcpTool(t *testing.T, tool agenttool.Tool, opts ...mcpclient.Option) agenttool.Tool {
	t.Helper()
	_, tl := mcpRemote(t, tool, opts...)
	return tl
}

// mcpRemote is mcpTool with the client too.
func mcpRemote(t *testing.T, tool agenttool.Tool, opts ...mcpclient.Option) (*mcpclient.Remote, agenttool.Tool) {
	t.Helper()
	return connect(t, newServer(t, tool), opts...)
}

// newServer serves tool over MCP.
func newServer(t *testing.T, tool agenttool.Tool) *sdk.Server {
	t.Helper()
	return newServerWith(t, a2amcp.Options{PollInterval: 100 * time.Millisecond, Reports: true}, tool)
}

func newServerWith(t *testing.T, o a2amcp.Options, tool agenttool.Tool) *sdk.Server {
	t.Helper()
	srv, err := a2amcp.NewServer("a2a", "0", o, tool)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// connect makes an MCP client of srv, with tasks, elicitation and events.
func connect(t *testing.T, srv *sdk.Server, opts ...mcpclient.Option) (*mcpclient.Remote, agenttool.Tool) {
	t.Helper()
	ctx := context.Background()
	st, ct := sdk.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	r, err := mcpclient.Connect(ctx, ct, append([]mcpclient.Option{mcpclient.WithTasks(), mcpclient.WithElicitation(), mcpclient.WithEvents()}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	for _, tl := range r.Tools() {
		if strings.HasSuffix(tl.Name(), "agent") {
			return r, tl
		}
	}
	t.Fatalf("no tool named agent among %d", len(r.Tools()))
	return nil, nil
}

func args(input string) agenttool.Call {
	b, _ := json.Marshal(a2atool.Args{Input: input})
	return agenttool.Call{ID: "c1", Args: b}
}

func withTasks(ctx context.Context) context.Context {
	return agenttool.ContextWithTasks(ctx, &agenttool.LocalTasks{})
}

func end(t *testing.T, task agenttool.Task) agenttool.TaskState {
	t.Helper()
	select {
	case <-task.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the task did not end")
	}
	st, err := task.State(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestAPlainCallAnswers(t *testing.T) {
	cfg := agentturn.Config{Name: "Echo", Model: &echo.Adapter{}, ModelName: "remote"}
	tool := mcpTool(t, bridge(t, fronta2a.New(cfg).RequestHandler(), fronta2a.AgentCard(context.Background(), cfg, "", "")))
	res, err := tool.Execute(context.Background(), args("ping"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Output.Text != "ping" || res.Task != nil {
		t.Errorf("result = %+v, want the agent's answer and no task", res)
	}
}

func TestAQuestionIsPutToTheClientAsAnElicitation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer agenttool.Answer
		want   string // output, or "" for an input-required error
	}{
		{"accepted", agenttool.Answer{Action: agenttool.ActionAccept, Content: json.RawMessage(`{"answer":"blue"}`)}, "painted blue"},
		{"declined", agenttool.Answer{Action: agenttool.ActionDecline}, ""},
		{"cancelled", agenttool.Answer{Action: agenttool.ActionCancel}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tool := mcpTool(t, bridge(t, a2asrv.NewHandler(asking{}), &a2a.AgentCard{Name: "Painter", Capabilities: a2a.AgentCapabilities{Streaming: true}}))
			var mu sync.Mutex
			var asked []string
			ctx := agenttool.ContextWithElicitor(context.Background(), func(_ context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
				mu.Lock()
				defer mu.Unlock()
				asked = append(asked, q.Message)
				return tc.answer, nil
			})
			res, err := tool.Execute(ctx, args("paint"))
			mu.Lock()
			defer mu.Unlock()
			if len(asked) != 1 || asked[0] != "which colour?" {
				t.Errorf("the client was asked %q, want the agent's question once", asked)
			}
			if tc.want == "" {
				if err == nil && !res.IsError {
					t.Errorf("result = %+v, want the call to end input-required", res)
				}
				return
			}
			if err != nil || res.Output.Text != tc.want {
				t.Errorf("result = %+v err = %v, want %q", res.Output, err, tc.want)
			}
		})
	}
}

func TestAHeldTaskIsAnMCPTask(t *testing.T) {
	release, stopped := make(chan struct{}), make(chan struct{})
	tool := mcpTool(t, servedWorker(t, release, stopped))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := tool.Execute(withTasks(ctx), args("go"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Task == nil {
		t.Fatalf("result = %+v, want a task", res)
	}
	if !strings.Contains(res.Output.Text, "started") {
		t.Errorf("the immediate output = %q, want the agent's answer so far", res.Output.Text)
	}
	close(release)
	st := end(t, res.Task)
	if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, "the answer is 42") {
		t.Errorf("the task ended %+v, want completed with the late answer", st)
	}
}

func TestCancellingTheMCPTaskCancelsTheA2ATask(t *testing.T) {
	release, stopped := make(chan struct{}), make(chan struct{})
	defer close(release)
	tool := mcpTool(t, servedWorker(t, release, stopped))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := tool.Execute(withTasks(ctx), args("go"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	if err := res.Task.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("the agent's work was left running")
	}
	if st := end(t, res.Task); st.Status != agenttool.TaskCancelled {
		t.Errorf("the task ended %+v, want cancelled", st)
	}
}

func TestStreamedTextArrivesAsProgress(t *testing.T) {
	cfg := agentturn.Config{Name: "Echo", Model: &echo.Adapter{}, ModelName: "remote"}
	tool := mcpTool(t, bridge(t, a2asrv.NewHandler(fronta2a.New(cfg)), fronta2a.AgentCard(context.Background(), cfg, "", "")))
	var mu sync.Mutex
	var updates []agenttool.Result
	call := args("ping")
	call.OnUpdate = func(r agenttool.Result) {
		mu.Lock()
		updates = append(updates, r)
		mu.Unlock()
	}
	res, err := tool.Execute(context.Background(), call)
	if err != nil || res.Output.Text != "ping" {
		t.Fatalf("result = %+v err = %v", res.Output, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(updates)
		mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			if n == 0 {
				t.Fatal("no progress arrived for the streamed text")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// holdsThenAsks is a remote agent that holds its task open (the status
// front/a2a writes for a task waiting on background work), then, once
// ask closes, asks for a colour, and answers with it on the next message.
type holdsThenAsks struct{ ask <-chan struct{} }

func (h holdsThenAsks) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	if rc.StoredTask != nil {
		var said []string
		for _, p := range rc.Message.Parts {
			if t, ok := p.(a2a.TextPart); ok {
				said = append(said, t.Text)
			}
		}
		ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "painted " + strings.Join(said, "")}))
		ev.Final = true
		return q.Write(ctx, ev)
	}
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "working"})
	msg.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(rc, a2a.TaskStateWorking, msg)); err != nil {
		return err
	}
	select {
	case <-h.ask:
	case <-ctx.Done():
		return ctx.Err()
	}
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateInputRequired, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "which colour?"}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (holdsThenAsks) Cancel(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

// TestAHeldTaskAsksAfterTheCallReturned: the question goes through the
// MCP task, as input_required, and tasks/update answers it.
func TestAHeldTaskAsksAfterTheCallReturned(t *testing.T) {
	ask := make(chan struct{})
	tool := mcpTool(t, bridge(t, a2asrv.NewHandler(holdsThenAsks{ask: ask}), &a2a.AgentCard{Name: "Painter", Capabilities: a2a.AgentCapabilities{Streaming: true}}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := tool.Execute(withTasks(ctx), args("paint"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	close(ask)
	var key string
	var q agenttool.Elicitation
	deadline := time.Now().Add(10 * time.Second)
	for key == "" && time.Now().Before(deadline) {
		st, err := res.Task.State(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if st.Status == agenttool.TaskFailed || st.Status == agenttool.TaskCompleted {
			t.Fatalf("the task ended %+v before it asked", st)
		}
		for k, v := range st.Questions {
			key, q = k, v
		}
		time.Sleep(50 * time.Millisecond)
	}
	if key == "" || q.Message != "which colour?" {
		t.Fatalf("the task asked %q (%+v), want the agent's question", key, q)
	}
	ans, ok := res.Task.(agenttool.TaskAnswerer)
	if !ok {
		t.Fatalf("the task %T cannot be answered", res.Task)
	}
	if err := ans.Answer(ctx, key, agenttool.Answer{Action: agenttool.ActionAccept, Content: json.RawMessage(`{"answer":"blue"}`)}); err != nil {
		t.Fatal(err)
	}
	st := end(t, res.Task)
	if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, "painted blue") {
		t.Errorf("the task ended %+v, want completed with the agent's answer", st)
	}
}

// contextual answers each message with the context id it arrived on.
type contextual struct{}

func (contextual) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "ctx=" + rc.ContextID}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (contextual) Cancel(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

func TestTheConversationArgumentTravelsThroughMCP(t *testing.T) {
	tool := mcpTool(t, bridge(t, a2asrv.NewHandler(contextual{}), &a2a.AgentCard{Name: "Ctx", Capabilities: a2a.AgentCapabilities{Streaming: true}}, a2atool.WithConversations()))
	if !strings.Contains(string(tool.Parameters()), `"conversation"`) {
		t.Fatalf("the MCP schema %s has no conversation", tool.Parameters())
	}
	say := func(label string) string {
		b, _ := json.Marshal(map[string]string{"input": "hi", "conversation": label})
		res, err := tool.Execute(context.Background(), agenttool.Call{ID: "c", Args: b})
		if err != nil {
			t.Fatal(err)
		}
		return res.Output.Text
	}
	a1, b1, a2 := say("a"), say("b"), say("a")
	if a1 == b1 || a1 != a2 {
		t.Errorf("contexts a %q %q, b %q: want one per label, each continued", a1, a2, b1)
	}
}

// TestInProcessAHandedBackTaskIsTheA2ATask: used directly by a harness
// with tasks, the tool hands back its own task, whose ID is the A2A task's,
// and a question it asks after hand-off ends it input-required, as the
// tool did before the option existed.
func TestInProcessAHandedBackTaskIsTheA2ATask(t *testing.T) {
	ask := make(chan struct{})
	tool := bridge(t, a2asrv.NewHandler(holdsThenAsks{ask: ask}), &a2a.AgentCard{Name: "Painter", Capabilities: a2a.AgentCapabilities{Streaming: true}})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := tool.Execute(withTasks(ctx), args("paint"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	info, ok := res.Details.(a2atool.TaskInfo)
	if !ok || res.Task.ID() != string(info.TaskID) || info.TaskID == "" {
		t.Errorf("task id %q, details %+v: want the A2A task's id", res.Task.ID(), res.Details)
	}
	if _, ok := tool.(interface{ Sequential() bool }); !ok {
		t.Errorf("the tool %T lost its Sequential method", tool)
	}
	close(ask)
	st := end(t, res.Task)
	if st.Status == agenttool.TaskCompleted || !strings.Contains(st.Message+errText(st.Err), "input") {
		t.Errorf("the task ended %+v, want it to end saying it waits on input", st)
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// TestOneToolServedByTwoServersReportsToEach: the tool is not changed by
// being served, so a value given to two servers reports to the server
// whose client made the call.
func TestOneToolServedByTwoServersReportsToEach(t *testing.T) {
	release := map[string]chan struct{}{"a": make(chan struct{}), "forever": make(chan struct{})}
	tool := jobsAgent(t, release, "a", "forever")
	remoteA, toolA := mcpRemote(t, tool)
	remoteB, _ := mcpRemote(t, tool)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	firstA, err := remoteA.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ReportEvent})
	if err != nil {
		t.Fatal(err)
	}
	firstB, err := remoteB.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ReportEvent})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := toolA.Execute(withTasks(ctx), args("go")); err != nil {
		t.Fatal(err)
	}
	close(release["a"])
	waitReports(t, ctx, remoteA, firstA.Cursor, 1)
	time.Sleep(200 * time.Millisecond) // a report that wrongly went to B would have arrived by now
	p, err := remoteB.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ReportEvent, Cursor: firstB.Cursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Events) != 0 {
		t.Errorf("the second server got %d reports of a call made through the first", len(p.Events))
	}
	close(release["forever"])
}

// waitReports polls from cursor until n reports have arrived, and returns
// them.
func waitReports(t *testing.T, ctx context.Context, r *mcpclient.Remote, cursor *string, n int) []mcpclient.EventOccurrence {
	t.Helper()
	var got []mcpclient.EventOccurrence
	for deadline := time.Now().Add(15 * time.Second); len(got) < n; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("polled %d reports, want %d", len(got), n)
		}
		p, err := r.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ReportEvent, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		cursor = p.Cursor
		got = append(got, p.Events...)
	}
	return got
}

// holdsThenCancels is a remote agent that holds its task open and then
// ends it cancelled on its own, once stop closes.
type holdsThenCancels struct{ stop <-chan struct{} }

func (h holdsThenCancels) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "working"})
	msg.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(rc, a2a.TaskStateWorking, msg)); err != nil {
		return err
	}
	select {
	case <-h.stop:
	case <-ctx.Done():
		return ctx.Err()
	}
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

func (holdsThenCancels) Cancel(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

// TestARemoteThatEndedCancelledOnItsOwnIsAnErrorResultNotAFailure:
// tools/a2a ends a remote task that was cancelled by someone else as
// failed (remoteTask.end, tasks.go:76-78), with no way to tell it from
// another failure, and a task function can end cancelled only through its
// own context (agenttool/task.go:482-484). The local task is completed
// with an error result saying the agent's task was canceled.
func TestARemoteThatEndedCancelledOnItsOwnIsAnErrorResultNotAFailure(t *testing.T) {
	stop := make(chan struct{})
	tool := mcpTool(t, bridge(t, a2asrv.NewHandler(holdsThenCancels{stop: stop}), &a2a.AgentCard{Name: "Quitter", Capabilities: a2a.AgentCapabilities{Streaming: true}}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := tool.Execute(withTasks(ctx), args("go"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	close(stop)
	st := end(t, res.Task)
	if st.Status == agenttool.TaskFailed || !strings.Contains(errText(st.Err), `agent "agent" cancelled its own task`) {
		t.Errorf("the task ended %+v, want an error result that says the agent cancelled its own task", st)
	}
}

func TestConversationsBelongToTheMCPSessionThatNamedThem(t *testing.T) {
	tool := bridge(t, a2asrv.NewHandler(contextual{}), &a2a.AgentCard{Name: "Ctx", Capabilities: a2a.AgentCapabilities{Streaming: true}}, a2atool.WithConversations())
	srv := newServer(t, tool)
	_, one := connect(t, srv)
	_, two := connect(t, srv)
	say := func(tl agenttool.Tool) string {
		b, _ := json.Marshal(map[string]string{"input": "hi", "conversation": "main"})
		res, err := tl.Execute(context.Background(), agenttool.Call{ID: "c", Args: b})
		if err != nil {
			t.Fatal(err)
		}
		return res.Output.Text
	}
	a1, b1, a2, b2 := say(one), say(two), say(one), say(two)
	if a1 == b1 || a1 != a2 || b1 != b2 {
		t.Errorf("client one %q %q, client two %q %q: want each its own context, each continued", a1, a2, b1, b2)
	}
}

// TestAQuestionNobodyAnswersIsGivenUp: a question after hand-off that the
// client never answers is given up after AskWithin, and the task ends
// saying what it waits on.
func TestAQuestionNobodyAnswersIsGivenUp(t *testing.T) {
	ask := make(chan struct{})
	tool := bridge(t, a2asrv.NewHandler(holdsThenAsks{ask: ask}), &a2a.AgentCard{Name: "Painter", Capabilities: a2a.AgentCapabilities{Streaming: true}})
	_, mcpt := connect(t, newServerWith(t, a2amcp.Options{PollInterval: 100 * time.Millisecond, AskWithin: 300 * time.Millisecond}, tool))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := mcpt.Execute(withTasks(ctx), args("paint"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	close(ask)
	st := end(t, res.Task)
	if !strings.Contains(errText(st.Err), "needs more input") || !strings.Contains(errText(st.Err), "which colour?") {
		t.Errorf("the task ended %+v, want it to end saying it waits on input", st)
	}
}

func TestALaterSessionDoesNotInheritAnEndedSessionsConversation(t *testing.T) {
	tool := bridge(t, a2asrv.NewHandler(contextual{}), &a2a.AgentCard{Name: "Ctx", Capabilities: a2a.AgentCapabilities{Streaming: true}}, a2atool.WithConversations())
	srv := newServer(t, tool)
	say := func(tl agenttool.Tool) string {
		b, _ := json.Marshal(map[string]string{"input": "hi", "conversation": "main"})
		res, err := tl.Execute(context.Background(), agenttool.Call{ID: "c", Args: b})
		if err != nil {
			t.Fatal(err)
		}
		return res.Output.Text
	}
	first, one := connect(t, srv)
	a1 := say(one)
	_ = first.Close()
	_, two := connect(t, srv)
	if b1 := say(two); b1 == a1 {
		t.Errorf("a later session got the ended session's context %q", a1)
	}
}

// TestInProcessAQuestionAfterHandOffEndsAsWithoutTheOption: the tool used
// directly ends a handed-back task's question as tools/a2a does with no
// options (a2a.go follow: the hook's ErrInputRequired breaks the loop at
// the line the old `if c.handed` break went to), so the two tasks end in
// the same state with the same text.
func TestInProcessAQuestionAfterHandOffEndsAsWithoutTheOption(t *testing.T) {
	ended := func(mk func(*a2aclient.Client, *a2a.AgentCard) agenttool.Tool) agenttool.TaskState {
		ask := make(chan struct{})
		card := a2atool.InProcessCard(&a2a.AgentCard{Name: "Painter", Capabilities: a2a.AgentCapabilities{Streaming: true}})
		client, err := a2aclient.NewFromCard(context.Background(), card, a2atool.WithInProcessHTTP(a2atool.InProcessJSONRPC(a2asrv.NewHandler(holdsThenAsks{ask: ask}))))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = client.Destroy() }()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		res, err := mk(client, card).Execute(withTasks(ctx), args("paint"))
		if err != nil || res.Task == nil {
			t.Fatalf("result = %+v err = %v, want a task", res, err)
		}
		close(ask)
		st := end(t, res.Task)
		st.ID, st.Created, st.Updated = "", time.Time{}, time.Time{}
		return st
	}
	opts := []a2atool.Option{a2atool.WithName("agent"), a2atool.WithPollInterval(a2atool.MinPollInterval)}
	plain := ended(func(c *a2aclient.Client, card *a2a.AgentCard) agenttool.Tool { return a2atool.New(c, card, opts...) })
	ours := ended(func(c *a2aclient.Client, card *a2a.AgentCard) agenttool.Tool { return a2amcp.Tool(c, card, opts...) })
	if plain.Status != ours.Status || plain.Message != ours.Message || errText(plain.Err) != errText(ours.Err) || plain.Status != agenttool.TaskFailed {
		t.Errorf("without options %+v\nwith Tool     %+v\nwant the same failed task", plain, ours)
	}
}

// askedTask serves the question-after-hand-off agent with o, calls it,
// and returns the MCP task once it has asked, with the question's key.
func askedTask(t *testing.T, o a2amcp.Options) (agenttool.Task, string) {
	t.Helper()
	ask := make(chan struct{})
	tool := bridge(t, a2asrv.NewHandler(holdsThenAsks{ask: ask}), &a2a.AgentCard{Name: "Painter", Capabilities: a2a.AgentCapabilities{Streaming: true}})
	o.PollInterval = 100 * time.Millisecond
	_, mcpt := connect(t, newServerWith(t, o, tool))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	res, err := mcpt.Execute(withTasks(ctx), args("paint"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	close(ask)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		st, err := res.Task.State(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for k := range st.Questions {
			return res.Task, k
		}
	}
	t.Fatal("the task never asked")
	return nil, ""
}

// within fails the test if f blocks.
func within(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { f(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s blocked", what)
	}
}

// TestADeclinedAnswerEndsTheTaskInputRequired: a decline through the
// adopted task is the hook's ErrInputRequired, so the task ends saying
// what it waits on.
func TestADeclinedAnswerEndsTheTaskInputRequired(t *testing.T) {
	task, key := askedTask(t, a2amcp.Options{})
	ans := task.(agenttool.TaskAnswerer)
	within(t, "the decline", func() {
		if err := ans.Answer(context.Background(), key, agenttool.Answer{Action: agenttool.ActionDecline}); err != nil {
			t.Error(err)
		}
	})
	st := end(t, task)
	if !strings.Contains(errText(st.Err), "needs more input") || !strings.Contains(errText(st.Err), "which colour?") {
		t.Errorf("the task ended %+v, want it to say it needs input: which colour?", st)
	}
}

// TestALateAndADuplicateAnswerAreIgnoredWithoutBlocking: an answer after
// AskWithin passed finds the question gone and changes nothing; so does a
// second answer to a question already answered.
func TestALateAndADuplicateAnswerAreIgnoredWithoutBlocking(t *testing.T) {
	blue := agenttool.Answer{Action: agenttool.ActionAccept, Content: json.RawMessage(`{"answer":"blue"}`)}
	t.Run("late", func(t *testing.T) {
		task, key := askedTask(t, a2amcp.Options{AskWithin: 200 * time.Millisecond})
		st := end(t, task)
		if !strings.Contains(errText(st.Err), "needs more input") {
			t.Fatalf("the task ended %+v, want it given up", st)
		}
		within(t, "the late answer", func() {
			if err := task.(agenttool.TaskAnswerer).Answer(context.Background(), key, blue); err != nil {
				t.Error(err)
			}
		})
		if after, _ := task.State(context.Background()); after.Status != st.Status || errText(after.Err) != errText(st.Err) {
			t.Errorf("the late answer changed the ended task: %+v, then %+v", st, after)
		}
	})
	t.Run("duplicate", func(t *testing.T) {
		task, key := askedTask(t, a2amcp.Options{})
		ans := task.(agenttool.TaskAnswerer)
		for range 2 {
			within(t, "an answer", func() {
				if err := ans.Answer(context.Background(), key, blue); err != nil {
					t.Error(err)
				}
			})
		}
		st := end(t, task)
		if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, "painted blue") {
			t.Errorf("the task ended %+v, want the agent's answer to the first answer", st)
		}
	})
}
