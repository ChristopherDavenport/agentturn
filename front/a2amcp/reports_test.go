package a2amcp_test

import (
	"context"
	"encoding/json"
	"github.com/a2aproject/a2a-go/a2asrv"
	"slices"
	"strings"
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
)

// jobsModel is a served agent's model: on a message it calls "work" once
// for each job it names, answers "first: started" to the outputs, and a
// late output with "late: " and its last line.
type jobsModel []string

func (m jobsModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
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
		return say("first: started")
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

// jobsAgent serves an agent that starts one background job for each of
// jobs, each ending when its channel in release closes.
func jobsAgent(t *testing.T, release map[string]chan struct{}, jobs ...string) agenttool.Tool {
	t.Helper()
	work := agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
		args, err := agenttool.Decode[struct {
			Job string `json:"job"`
		}](call.Args)
		if err != nil {
			return agenttool.Result{}, err
		}
		if err := fronta2a.Tell(ctx, "starting "+args.Job); err != nil {
			return agenttool.Result{}, err
		}
		started := agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}}
		return agenttool.RunAsTask(ctx, started, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-release[args.Job]:
				return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: args.Job + " done"}}, nil
			case <-ctx.Done():
				return agenttool.Result{}, ctx.Err()
			}
		})
	})
	cfg := agentturn.Config{Name: "Worker", Description: "Works.", Model: jobsModel(jobs), Tools: []agenttool.Tool{work}, Tasks: true}
	return bridge(t, a2asrvHandler(cfg), fronta2a.AgentCard(context.Background(), cfg, "", ""))
}

func TestAHeldTasksFurtherAnswerIsAnMCPEvent(t *testing.T) {
	release := map[string]chan struct{}{"a": make(chan struct{}), "forever": make(chan struct{})}
	remote, tool := mcpRemote(t, jobsAgent(t, release, "a", "forever"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	listed, err := remote.ListEvents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range listed {
		names = append(names, e.Name)
	}
	slices.Sort(names)
	if want := []string{a2atool.ArtifactEvent, a2atool.MessageEvent}; !slices.Equal(names, want) {
		t.Fatalf("events listed = %+v, want %s", listed, want)
	}
	first, err := remote.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ArtifactEvent})
	if err != nil {
		t.Fatal(err)
	}
	res, err := tool.Execute(withTasks(ctx), args("go"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	close(release["a"])
	got := waitReports(t, ctx, remote, first.Cursor, 1)
	var data map[string]any
	if err := json.Unmarshal(got[0].Data, &data); err != nil {
		t.Fatal(err)
	}
	if data["agent"] != "Worker" || data["task"] == "" || data["text"] != "late: a done" {
		t.Errorf("report data = %v, want the agent's name, its task and the further answer", data)
	}
	// The task is still held, and its end carries the final answer.
	close(release["forever"])
	st := end(t, res.Task)
	if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, "forever done") {
		t.Errorf("the task ended %+v, want completed with the last answer", st)
	}
	if strings.Contains(st.Result.Output.Text, "late: a done") {
		t.Errorf("the final result %q repeats the answer the report carried", st.Result.Output.Text)
	}
}

func TestAPlainCallEmitsNoEvent(t *testing.T) {
	cfg := agentturn.Config{Name: "Echo", Model: &echo.Adapter{}, ModelName: "remote"}
	remote, tool := mcpRemote(t, bridge(t, a2asrvHandler(cfg), fronta2a.AgentCard(context.Background(), cfg, "", "")))
	ctx := context.Background()
	first, err := remote.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ArtifactEvent})
	if err != nil {
		t.Fatal(err)
	}
	if res, err := tool.Execute(ctx, args("ping")); err != nil || res.Output.Text != "ping" {
		t.Fatalf("result = %+v err = %v", res.Output, err)
	}
	time.Sleep(300 * time.Millisecond)
	p, err := remote.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ArtifactEvent, Cursor: first.Cursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Events) != 0 {
		t.Errorf("a plain call emitted %d events", len(p.Events))
	}
}

func a2asrvHandler(cfg agentturn.Config) a2asrv.RequestHandler {
	return a2asrv.NewHandler(fronta2a.New(cfg))
}

// TestWithoutReportsTheFurtherAnswersAreInTheFinalResult: with Reports off
// no event type is served, and the answer a report would have carried is
// not lost: tools/a2a returns before it takes that text as reported
// (report.go reportHeld, no sink), so the task's final result holds it.
func TestWithoutReportsTheFurtherAnswersAreInTheFinalResult(t *testing.T) {
	release := map[string]chan struct{}{"a": make(chan struct{}), "forever": make(chan struct{})}
	srv := newServerWith(t, a2amcp.Options{PollInterval: 100 * time.Millisecond}, jobsAgent(t, release, "a", "forever"))
	remote, tool := connect(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if listed, err := remote.ListEvents(ctx); err == nil && len(listed) != 0 {
		t.Errorf("events listed = %+v, want none with Reports off", listed)
	}
	res, err := tool.Execute(withTasks(ctx), args("go"))
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v err = %v, want a task", res, err)
	}
	close(release["a"])
	time.Sleep(300 * time.Millisecond) // the further answer has been written, so that it is not simply absent for being late
	close(release["forever"])
	st := end(t, res.Task)
	t.Logf("final result: %q", st.Result.Output.Text)
	if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.Contains(st.Result.Output.Text, "late: a done") {
		t.Errorf("the task ended %+v, want the further answer in the final result", st)
	}
}

// TestEachClientPollsOnlyItsOwnReports: two clients of one server each hold
// a task that reports and whose agent tells its caller where it is; each
// polls its own reports and messages and not the other's.
func TestEachClientPollsOnlyItsOwnReports(t *testing.T) {
	relA := map[string]chan struct{}{"a": make(chan struct{}), "forever": make(chan struct{})}
	srv := newServerWith(t, a2amcp.Options{PollInterval: 100 * time.Millisecond, Reports: true}, jobsAgent(t, relA, "a", "forever"))
	remoteA, toolA := connect(t, srv)
	remoteB, toolB := connect(t, srv)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	firstA, err := remoteA.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ArtifactEvent})
	if err != nil {
		t.Fatal(err)
	}
	firstB, err := remoteB.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.ArtifactEvent})
	if err != nil {
		t.Fatal(err)
	}
	toldA, err := remoteA.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.MessageEvent})
	if err != nil {
		t.Fatal(err)
	}
	toldB, err := remoteB.PollEvents(ctx, mcpclient.PollParams{Name: a2atool.MessageEvent})
	if err != nil {
		t.Fatal(err)
	}
	resA, err := toolA.Execute(withTasks(ctx), args("go"))
	if err != nil || resA.Task == nil {
		t.Fatalf("A: %+v %v", resA, err)
	}
	// B's call reports through the same job, which both share: one release.
	resB, err := toolB.Execute(withTasks(ctx), args("go"))
	if err != nil || resB.Task == nil {
		t.Fatalf("B: %+v %v", resB, err)
	}
	close(relA["a"])
	gotA := waitReports(t, ctx, remoteA, firstA.Cursor, 1)
	gotB := waitReports(t, ctx, remoteB, firstB.Cursor, 1)
	idOf := func(raw json.RawMessage) string {
		var d struct{ Task string }
		_ = json.Unmarshal(raw, &d)
		return d.Task
	}
	if len(gotA) != 1 || len(gotB) != 1 || idOf(gotA[0].Data) == idOf(gotB[0].Data) {
		t.Errorf("A read %d reports (task %q), B read %d (task %q): want one each, of different tasks", len(gotA), idOf(gotA[0].Data), len(gotB), idOf(gotB[0].Data))
	}
	// Each agent said two things, one a job; a client reads those of its own
	// task, by the task its report named.
	saidA := waitEvents(t, ctx, remoteA, a2atool.MessageEvent, toldA.Cursor, 2)
	saidB := waitEvents(t, ctx, remoteB, a2atool.MessageEvent, toldB.Cursor, 2)
	for _, c := range []struct {
		said []mcpclient.EventOccurrence
		task string
	}{{saidA, idOf(gotA[0].Data)}, {saidB, idOf(gotB[0].Data)}} {
		if len(c.said) != 2 || idOf(c.said[0].Data) != c.task || idOf(c.said[1].Data) != c.task || !strings.Contains(string(c.said[0].Data), "starting ") {
			t.Errorf("messages = %d, %s, want the two of task %q", len(c.said), c.said[0].Data, c.task)
		}
	}
	close(relA["forever"])
	// What a client reads carries nothing of the scope that routed it.
	for _, ev := range slices.Concat(gotA, gotB, saidA, saidB) {
		all, _ := json.Marshal(ev)
		if strings.Contains(string(all), "a2amcp-scope") || len(ev.Meta) != 0 {
			t.Errorf("a polled report shows the routing key: %s", all)
		}
	}
}
