package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
)

// jobsModel is a served agent's model: on "go" it calls "work" once for
// each job it names, and answers "first: started" to the outputs; each
// late output it is told of is answered "late: " and the output's last
// line, the lines of the outputs it takes in one run joined by " + ".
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

// callerModel is the calling agent's: it calls the "worker" tool on
// "go", and answers each thing it is told of.
type callerModel struct{}

func (callerModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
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
	case *openresponses.UnknownItem:
		// An event, which the agent delivers as an item of its own.
		if it.Type == agenttool.EventItemType {
			return say("event: seen")
		}
	case *openresponses.FunctionCallOutput:
		if _, late := openresponses.ItemLate(it); late {
			return say("late: " + it.Output.Text[strings.LastIndex(it.Output.Text, "\n")+1:])
		}
		return say("first: " + it.Output.Text)
	case *openresponses.Message:
		text := it.Text()
		w, err := em.FunctionCall("", "worker")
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

// reportRig is a calling agent that has called a served agent, which
// started the jobs it was given in the background, and has the call's task.
type reportRig struct {
	a       *agentturn.Agent
	release map[string]chan struct{}
	stopped chan string
	framed  chan agentturn.DeliveredEvent
	sink    agenttool.EventSink
	task    agenttool.Task
	// remote is the tool the call went through, and ctx its context.
	remote agenttool.Tool
	ctx    context.Context
}

// newReportRig serves an agent that starts one background job for each
// of jobs, which ends when its channel in release closes, and calls it
// from an agent whose calls have consent.
func newReportRig(t *testing.T, consent string, jobs ...string) *reportRig {
	t.Helper()
	return newReportRigWith(t, consent, false, jobs...)
}

// newReportRigWith is newReportRig; with asWork the call is made as the
// work of a local task that follows the remote task to its end, as dax
// runs a message to a peer in the background: it takes no tasks of its own.
func newReportRigWith(t *testing.T, consent string, asWork bool, jobs ...string) *reportRig {
	t.Helper()
	rig := &reportRig{release: map[string]chan struct{}{}, stopped: make(chan string, 8), framed: make(chan agentturn.DeliveredEvent, 16)}
	for _, j := range jobs {
		rig.release[j] = make(chan struct{})
	}
	work := agenttool.NewFunc("work", "works in the background", nil, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
		args, err := agenttool.Decode[struct {
			Job string `json:"job"`
		}](call.Args)
		if err != nil {
			return agenttool.Result{}, err
		}
		started := agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}}
		return agenttool.RunAsTask(ctx, started, func(ctx context.Context) (agenttool.Result, error) {
			select {
			case <-rig.release[args.Job]:
				return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: args.Job + " done"}}, nil
			case <-ctx.Done():
				rig.stopped <- args.Job
				return agenttool.Result{}, ctx.Err()
			}
		})
	})
	cfg := agentturn.Config{Name: "Worker", Description: "Works.", Model: jobsModel(jobs), Tools: []agenttool.Tool{work}, Tasks: true}
	client, card := serve(t, fronta2a.New(cfg), fronta2a.AgentCard(context.Background(), cfg, "", ""))
	rig.remote = New(client, card, WithName("worker"), WithPollInterval(MinPollInterval))
	sinks := make(chan agenttool.EventSink, 1)
	tool := agenttool.Wrap(rig.remote, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
		if s, ok := agenttool.EventsFrom(ctx); ok {
			sinks <- s
		}
		return rig.remote.Execute(ctx, call)
	})
	if asWork {
		tool = agenttool.Wrap(rig.remote, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
			return agenttool.RunAsTaskFunc(ctx, func(tctx context.Context) (agenttool.Result, error) {
				return rig.remote.Execute(agenttool.ContextWithTasks(tctx, nil), call)
			}, func(agenttool.Task) agenttool.Result {
				return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}}
			})
		})
		sinks <- nil
	}
	rig.a = agentturn.New(agentturn.Config{
		Model:   callerModel{},
		Tools:   []agenttool.Tool{tool},
		Tasks:   true,
		Events:  true,
		Consent: func(context.Context, agentturn.ConsentCall) string { return consent },
		// No record, no consent.
		ToolRecorder: func(context.Context, *agenttool.Record) error { return nil },
	})
	t.Cleanup(func() { _, _ = rig.a.CloseTasks(context.Background()) })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	rig.ctx = ctx
	// The events the agent takes in: the event whole and where the agent
	// knows it came from, seen as it waits in the agent's queue or is
	// taken by a run.
	go func() {
		seen := map[string]bool{}
		for ctx.Err() == nil {
			st := rig.a.State()
			for _, items := range []openresponses.Items{st.Queued, openresponses.Items(st.Transcript)} {
				for _, it := range items {
					bare, _ := agentturn.Unhide(it)
					if occ, ok := agenttool.EventOf(bare); ok && !seen[occ.ID] {
						seen[occ.ID] = true
						origin, _ := rig.a.EventOrigin(bare)
						rig.framed <- agentturn.DeliveredEvent{Event: occ, Origin: origin}
					}
				}
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	end, err := rig.a.Prompt(ctx, openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	callID, out := outputOf(end.Items)
	if first := map[bool]string{false: "first: started", true: "started"}[asWork]; !strings.HasPrefix(out, first) {
		t.Fatalf("the call's output = %q, want the agent's answer so far", out)
	}
	if rig.task = rig.a.Tasks()[callID]; rig.task == nil {
		t.Fatalf("the agent holds tasks %v, want the call's", rig.a.Tasks())
	}
	rig.sink = <-sinks
	// A task still held when the test ends is stopped, or the served
	// agent's stream keeps its server open.
	t.Cleanup(func() {
		_ = rig.task.Cancel(context.Background())
		select {
		case <-rig.task.Done():
		case <-time.After(10 * time.Second):
		}
	})
	return rig
}

// stringMembers are the members of a report's data that are strings.
func stringMembers(t *testing.T, raw json.RawMessage) map[string]string {
	t.Helper()
	var all map[string]any
	if err := json.Unmarshal(raw, &all); err != nil {
		t.Fatalf("event data %s: %v", raw, err)
	}
	out := map[string]string{}
	for k, v := range all {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

// report waits for the next event the agent framed and returns it and
// its data.
func (r *reportRig) report(t *testing.T) (agentturn.DeliveredEvent, map[string]string) {
	t.Helper()
	select {
	case de := <-r.framed:
		return de, stringMembers(t, de.Event.Data)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a report")
	}
	return agentturn.DeliveredEvent{}, nil
}

func (r *reportRig) noReport(t *testing.T) {
	t.Helper()
	select {
	case de := <-r.framed:
		t.Fatalf("an event %s %s was emitted; want none", de.Event.Name, de.Event.Data)
	case <-time.After(300 * time.Millisecond):
	}
}

// texts are the texts of the messages in the agent's transcript.
func (r *reportRig) texts() []string {
	var out []string
	for _, it := range r.a.State().Transcript {
		if m, ok := it.(*openresponses.Message); ok {
			out = append(out, m.Text())
		}
	}
	return out
}

// hasEventItem says the agent's transcript holds an event item.
func (r *reportRig) hasEventItem() bool {
	for _, it := range r.a.State().Transcript {
		if bare, _ := agentturn.Unhide(it); bare.ItemType() == agenttool.EventItemType {
			return true
		}
	}
	return false
}

func (r *reportRig) has(sub string) bool {
	for _, s := range r.texts() {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAHeldTasksFurtherAnswerReachesTheCallerAtOnce: an agent that
// answers again while a job it started still runs has that answer put
// to the calling agent as an event, as the call's task, and an idle
// calling agent whose call's consent is not empty is woken by it, as a
// local task's event wakes it.
func TestAHeldTasksFurtherAnswerReachesTheCallerAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name, consent string
		starts        bool
	}{
		{"with consent", agenttool.ConsentPerson, true},
		{"with none", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newReportRig(t, tc.consent, "a", "forever")
			close(rig.release["a"])
			de, data := rig.report(t)
			id := rig.task.ID()
			if de.Event.Name != ArtifactEvent || de.Event.ID != id+"/report/1" || de.Origin.TaskID != id || de.Origin.Tool != "worker" {
				t.Errorf("event %s %s from %+v, want %s %s/report/1 of the call's task", de.Event.Name, de.Event.ID, de.Origin, ArtifactEvent, id)
			}
			if data["text"] != "late: a done" || data["agent"] != "Worker" || data["task"] != id {
				t.Errorf("event data = %v, want the agent's answer, its name and its task", data)
			}
			if tc.starts {
				waitFor(t, "the run the event started", func() bool { return rig.has("event: seen") })
				return
			}
			time.Sleep(quietFor)
			if rig.has("event: seen") || rig.a.State().Running {
				t.Fatalf("the event started a run: %q", rig.texts())
			}
			if _, err := rig.a.Prompt(rig.ctx, openresponses.UserText("hello")); err != nil {
				t.Fatal(err)
			}
			if !rig.hasEventItem() || !rig.has("event: seen") {
				t.Errorf("the next run did not take the event: %q", rig.texts())
			}
		})
	}
}

const quietFor = 300 * time.Millisecond

// TestEachFurtherAnswerIsOneReportAndTheFinalResultIsUnchanged: one
// report for each answer, numbered, with only the text that arrived since
// the last; the task's end is the call's late result as before, and
// cancelling the task ends everything: the remote job is stopped and the
// call's inbox takes no more.
func TestEachFurtherAnswerIsOneReportAndTheFinalResultIsUnchanged(t *testing.T) {
	t.Run("the task ends", func(t *testing.T) {
		rig := newReportRig(t, agenttool.ConsentPerson, "a", "b")
		close(rig.release["a"])
		_, first := rig.report(t)
		if first["text"] != "late: a done" {
			t.Fatalf("first report = %v", first)
		}
		waitFor(t, "the run the first report started", func() bool { return rig.has("event: seen") })
		close(rig.release["b"])
		// The last job's end is the task's, not a report: the task ends and
		// the answer is its late result.
		if err := rig.a.WaitForTasks(rig.ctx); err != nil {
			t.Fatal(err)
		}
		rig.noReport(t)
		st, _ := rig.task.State(rig.ctx)
		if st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != "late: b done" {
			t.Errorf("the task ended %+v, want completed with the remote agent's last answer", st)
		}
	})
	t.Run("two reports", func(t *testing.T) {
		rig := newReportRig(t, "", "a", "b", "forever")
		close(rig.release["a"])
		de, data := rig.report(t)
		if de.Event.ID != rig.task.ID()+"/report/1" || data["text"] != "late: a done" {
			t.Fatalf("first report = %s %v", de.Event.ID, data)
		}
		close(rig.release["b"])
		de, data = rig.report(t)
		if de.Event.ID != rig.task.ID()+"/report/2" || data["text"] != "late: b done" {
			t.Fatalf("second report = %s %v, want the answer since the first", de.Event.ID, data)
		}
		if err := rig.task.Cancel(rig.ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case job := <-rig.stopped:
			if job != "forever" {
				t.Errorf("the remote job %q was stopped, want the one that never ends", job)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the remote job was left running")
		}
		if err := rig.a.WaitForTasks(rig.ctx); err != nil {
			t.Fatal(err)
		}
		if st, _ := rig.task.State(rig.ctx); st.Status != agenttool.TaskCancelled {
			t.Errorf("the task ended %+v, want cancelled", st)
		}
		rig.noReport(t)
		// The call's inbox is gone with the task.
		if err := rig.sink.Emit(rig.ctx, agenttool.EventOccurrence{ID: "after", Name: "x"}); err == nil {
			t.Error("the call's inbox took an event after its task ended")
		}
	})
}

// TestJobsThatEndTogetherAreAllReported: the served task writes a held
// status after every run a late result starts while other jobs run, and
// the text of every answer is in the task's artifacts, so each answer of
// two jobs that end at once reaches the caller, in one report or two.
func TestJobsThatEndTogetherAreAllReported(t *testing.T) {
	rig := newReportRig(t, "", "a", "b", "forever")
	close(rig.release["a"])
	close(rig.release["b"])
	var text string
	for !strings.Contains(text, "a done") || !strings.Contains(text, "b done") {
		_, data := rig.report(t)
		text += data["text"] + "\n"
	}
	rig.noReport(t)
}

// fakeSink is an inbox that keeps what it is given.
type fakeSink struct {
	mu  sync.Mutex
	evs []agenttool.EventOccurrence
	err error
}

func (s *fakeSink) Emit(_ context.Context, ev agenttool.EventOccurrence) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, ev)
	return s.err
}

func (s *fakeSink) Gap(context.Context, string) error { return nil }

func (s *fakeSink) events() []agenttool.EventOccurrence {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]agenttool.EventOccurrence(nil), s.evs...)
}

// TestAResumedTaskReportsFurtherAnswersByPolling: a task found again
// after a restart is followed with tasks/get, and its further answers are
// reported the same; what it held when it was found is not.
func TestAResumedTaskReportsFurtherAnswersByPolling(t *testing.T) {
	rig := newReportRig(t, "", "a", "forever")
	sink := &fakeSink{}
	ctx := agenttool.ContextWithEvents(rig.ctx, sink)
	again, err := agenttool.ResumeTaskOf(ctx, rig.remote, agenttool.Background{ID: rig.task.ID()})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * MinPollInterval)
	if got := sink.events(); len(got) != 0 {
		t.Fatalf("events before the agent answered again: %+v", got)
	}
	close(rig.release["a"])
	waitFor(t, "the report", func() bool { return len(sink.events()) > 0 })
	ev := sink.events()[0]
	data := stringMembers(t, ev.Data)
	if ev.Name != ArtifactEvent || ev.ID != rig.task.ID()+"/report/1" || data["text"] != "late: a done" {
		t.Errorf("event %+v data %v, want the answer, reported once", ev, data)
	}
	time.Sleep(3 * MinPollInterval)
	if got := sink.events(); len(got) != 1 {
		t.Errorf("events = %d, want the one report, however often the task was read", len(got))
	}
	if err := again.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	<-again.Done()
}

// TestReportBoundaries pins how the text between two held statuses is
// cut, on the outcome as streamed events and as polled snapshots build
// it.
func TestReportBoundaries(t *testing.T) {
	const task = a2a.TaskID("t1")
	info := a2a.TaskInfo{TaskID: task, ContextID: "ctx"}
	heldStatus := func(id string) *a2a.TaskStatusUpdateEvent {
		msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
		msg.ID = id
		msg.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
		return a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, msg)
	}
	artifact := func(id, text string, appendTo bool) *a2a.TaskArtifactUpdateEvent {
		ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: text})
		ev.Artifact.ID = a2a.ArtifactID(id)
		ev.Append = appendTo
		return ev
	}
	sink := &fakeSink{}
	ctx := agenttool.ContextWithEvents(context.Background(), sink)
	c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
	var out outcome
	feed := func(ev a2a.Event) {
		out.absorb(ev)
		if out.held {
			c.reportHeld(ctx, &out)
		}
	}
	texts := func() []string {
		var s []string
		for _, ev := range sink.events() {
			var d map[string]string
			_ = json.Unmarshal(ev.Data, &d)
			s = append(s, d["text"])
		}
		return s
	}
	want := func(step string, w ...string) {
		t.Helper()
		got := texts()
		if len(got) != len(w) {
			t.Fatalf("%s: reports = %q, want %q", step, got, w)
		}
		for i := range w {
			if got[i] != w[i] {
				t.Fatalf("%s: report %d = %q, want %q", step, i, got[i], w[i])
			}
		}
	}

	// The hand-off's answer is the call's, not a report.
	out.absorb(artifact("m1", "answer one", false))
	out.absorb(heldStatus("h1"))
	out.markReported()
	want("hand-off")

	// An answer, then the held status that ends it: a report.
	feed(artifact("m2", "answer ", false))
	feed(artifact("m2", "two", true))
	feed(heldStatus("h2"))
	want("one answer", "answer two")

	// Two held statuses with no text between: nothing.
	feed(heldStatus("h3"))
	want("no text", "answer two")

	// Two answers before a held status: one report, the messages apart.
	feed(artifact("m3", "three", false))
	feed(artifact("m4", "four", false))
	feed(heldStatus("h4"))
	want("two messages", "answer two", "three\n\nfour")

	// Polled snapshots: the same status read again is no new one, and a
	// new one reports what the snapshot holds beyond the last report.
	snap := func(statusID string, texts ...string) *a2a.Task {
		tk := &a2a.Task{ID: task, ContextID: "ctx"}
		for i, s := range texts {
			tk.Artifacts = append(tk.Artifacts, &a2a.Artifact{ID: a2a.ArtifactID([]string{"m1", "m2", "m3", "m4", "m5"}[i]), Parts: a2a.ContentParts{a2a.TextPart{Text: s}}})
		}
		msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
		msg.ID = statusID
		msg.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
		tk.Status = a2a.TaskStatus{State: a2a.TaskStateWorking, Message: msg}
		return tk
	}
	feed(snap("h4", "answer one", "answer two", "three", "four", "five"))
	want("the same status, more text", "answer two", "three\n\nfour")
	feed(snap("h5", "answer one", "answer two", "three", "four", "five and six"))
	want("a new status", "answer two", "three\n\nfour", "five and six")
	feed(snap("h5", "answer one", "answer two", "three", "four", "five and six"))
	want("the same status again", "answer two", "three\n\nfour", "five and six")

	ids := map[string]bool{}
	for _, ev := range sink.events() {
		if ev.Name != ArtifactEvent || ids[ev.ID] || !strings.HasPrefix(ev.ID, "t1/report/") {
			t.Errorf("event %s %s: want a name %s and a unique id of the task", ev.Name, ev.ID, ArtifactEvent)
		}
		ids[ev.ID] = true
	}

	// With no inbox on the context, nothing is emitted, nothing fails, and
	// the text stays for the final result.
	var bare outcome
	bare.absorb(artifact("m1", "x", false))
	bare.absorb(heldStatus("h1"))
	bare.markReported()
	bare.absorb(artifact("m2", "y", false))
	bare.absorb(heldStatus("h2"))
	(&callState{remote: &remote{name: "w"}, handed: true}).reportHeld(context.Background(), &bare)
	if got := bare.sinceReport(); got != "y" {
		t.Errorf("with no inbox the text since the hand-off = %q, want it kept unreported", got)
	}
}

// TestAReportTheInboxRefusesStaysInTheFinalResult: the text of a report
// that was not delivered is not taken as reported.
func TestAReportTheInboxRefusesStaysInTheFinalResult(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	sink := &fakeSink{err: context.Canceled}
	ctx := agenttool.ContextWithEvents(context.Background(), sink)
	c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
	var out outcome
	out.markReported()
	art := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "answer one"})
	art.Artifact.ID = "m1"
	out.absorb(art)
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
	held.ID = "h1"
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
	c.reportHeld(ctx, &out)
	if len(sink.events()) != 1 {
		t.Fatalf("events = %d, want the one the inbox refused", len(sink.events()))
	}
	out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateCompleted, nil))
	res, err := out.result()
	if err != nil || res.Output.Text != "answer one" {
		t.Errorf("result = %q, %v, want the answer the inbox refused", res.Output.Text, err)
	}
}

// TestTheFinalResultHoldsTheAnswersThatCameSinceTheLastBoundary: a call
// that handed its task back, or reported, ends with every answer not yet
// reported, once, whatever the final status message says; any other
// call's result is unchanged.
func TestTheFinalResultHoldsTheAnswersThatCameSinceTheLastBoundary(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	artifact := func(id, text string) *a2a.TaskArtifactUpdateEvent {
		ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: text})
		ev.Artifact.ID = a2a.ArtifactID(id)
		return ev
	}
	status := func(state a2a.TaskState, text string) *a2a.TaskStatusUpdateEvent {
		var msg *a2a.Message
		if text != "" {
			msg = a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: text})
		}
		ev := a2a.NewStatusUpdateEvent(info, state, msg)
		ev.Final = state.Terminal() || state == a2a.TaskStateInputRequired
		return ev
	}
	for _, tc := range []struct {
		name     string
		partial  bool
		artifact []string // the artifacts, the first reported
		state    a2a.TaskState
		final    string
		want     string // the output text, or the error's
	}{
		{"never handed back keeps the final message", false, []string{"a", "b"}, a2a.TaskStateCompleted, "b", "b"},
		{"never handed back with no final message keeps all", false, []string{"a", "b"}, a2a.TaskStateCompleted, "", "a\n\nb"},
		{"the final message is the last artifact", true, []string{"a", "b", "c"}, a2a.TaskStateCompleted, "c", "b\n\nc"},
		{"the final message is not repeated", true, []string{"a", "b"}, a2a.TaskStateCompleted, "b", "b"},
		{"a final message of its own follows", true, []string{"a", "b"}, a2a.TaskStateCompleted, "all done", "b\n\nall done"},
		{"nothing unreported leaves the final message", true, []string{"a"}, a2a.TaskStateCompleted, "a2", "a2"},
		{"nothing unreported and no final message", true, []string{"a"}, a2a.TaskStateCompleted, "", ""},
		{"failed keeps its text after the answers", true, []string{"a", "b"}, a2a.TaskStateFailed, "boom", "the agent's task failed: b\n\nboom"},
		{"rejected keeps its text after the answers", true, []string{"a", "b"}, a2a.TaskStateRejected, "no", "the agent rejected the task: b\n\nno"},
		{"canceled keeps the answers", true, []string{"a", "b"}, a2a.TaskStateCanceled, "", "b\n\nthe agent's task was cancelled"},
		{"canceled with nothing unreported", true, []string{"a"}, a2a.TaskStateCanceled, "", "the agent's task was cancelled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out outcome
			out.absorb(artifact("m1", tc.artifact[0]))
			if tc.partial {
				out.markReported()
			}
			for i, a := range tc.artifact[1:] {
				out.absorb(artifact(fmt.Sprintf("m%d", i+2), a))
			}
			out.absorb(status(tc.state, tc.final))
			res, err := out.result()
			got := res.Output.Text
			if err != nil {
				got = err.Error()
			}
			if got != tc.want {
				t.Errorf("result = %q, want %q", got, tc.want)
			}
		})
	}
	t.Run("input required keeps the question after the answers", func(t *testing.T) {
		var out outcome
		out.absorb(artifact("m1", "a"))
		out.markReported()
		out.absorb(artifact("m2", "b"))
		out.absorb(status(a2a.TaskStateInputRequired, "which one?"))
		_, err := out.result()
		var ire *InputRequiredError
		if !errors.As(err, &ire) || ire.Message != "b\n\nwhich one?" {
			t.Errorf("error = %v, want the answer since the boundary, then the question", err)
		}
	})
}

// TestAnAnswerIsInAReportOrTheFinalResult: two jobs that end together
// with nothing else running leave no held status for the first's answer,
// so it is in the artifacts only; each answer reaches the caller once,
// in a report or in the task's result.
func TestAnAnswerIsInAReportOrTheFinalResult(t *testing.T) {
	rig := newReportRig(t, "", "a", "b")
	close(rig.release["a"])
	close(rig.release["b"])
	if err := rig.a.WaitForTasks(rig.ctx); err != nil {
		t.Fatal(err)
	}
	st, _ := rig.task.State(rig.ctx)
	if st.Status != agenttool.TaskCompleted || st.Result == nil {
		t.Fatalf("the task ended %+v, want completed", st)
	}
	all := st.Result.Output.Text
	for len(rig.framed) > 0 {
		_, data := rig.report(t)
		all += "\n" + data["text"]
	}
	for _, job := range []string{"a done", "b done"} {
		if n := strings.Count(all, job); n != 1 {
			t.Errorf("%q is in the reports and the result %d times, want once: %q", job, n, all)
		}
	}
}

// TestALongReportIsWholeAndTheDefaultFrameCutsIt: a report is carried
// whole, however long, and agentturn's default frame of the event, which
// shows only EventPayloadBytes of the compact JSON, cuts it at a
// character and says it did, so the model reads the start of the answer
// and that more exists.
func TestALongReportIsWholeAndTheDefaultFrameCutsIt(t *testing.T) {
	const task = a2a.TaskID("t1")
	info := a2a.TaskInfo{TaskID: task, ContextID: "ctx"}
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
	held.ID = "h1"
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	// Three-byte characters, so a cut a byte early or late splits one.
	long := strings.Repeat("é€", 16<<10)
	short := strings.Repeat("x", 100)
	for _, tc := range []struct {
		name    string
		text    string
		wantCut bool // the default frame cuts it
	}{
		{"under the limit", short, false},
		{"over the limit", long, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := &fakeSink{}
			ctx := agenttool.ContextWithEvents(context.Background(), sink)
			c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
			var out outcome
			ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: tc.text})
			ev.Artifact.ID = "m1"
			out.absorb(ev)
			out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
			c.reportHeld(ctx, &out)
			evs := sink.events()
			if len(evs) != 1 {
				t.Fatalf("events = %d, want 1", len(evs))
			}
			text := stringMembers(t, evs[0].Data)["text"]
			if !utf8.ValidString(text) {
				t.Fatalf("the report's text is not valid UTF-8")
			}
			if !tc.wantCut {
				if text != tc.text {
					t.Fatalf("report text = %d bytes, want it whole", len(text))
				}
				return
			}
			// The report is whole: the cut is the frame's.
			if text != tc.text {
				t.Fatalf("report text = %d bytes, want the whole %d", len(text), len(tc.text))
			}

			// The default frame shows the start of it and says it cut.
			item, err := agentturn.EventItem(agentturn.DeliveredEvent{Event: agenttool.EventOccurrence{ID: evs[0].ID, Name: evs[0].Name, Data: evs[0].Data}})
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(item)
			if err != nil {
				t.Fatal(err)
			}
			var msg struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			}
			if err := json.Unmarshal(raw, &msg); err != nil || len(msg.Content) != 1 {
				t.Fatalf("framed item %s: %v", raw, err)
			}
			framed := msg.Content[0].Text
			if !utf8.ValidString(framed) {
				t.Fatal("the framed event is not valid UTF-8")
			}
			payload, rest, ok := strings.Cut(strings.SplitN(framed, "<<<event-data\n", 2)[1], "\n[cut: ")
			if !ok || !strings.HasSuffix(framed, "bytes]\nevent-data>>>") {
				t.Fatalf("the default frame says nothing of its cut: ...%q", framed[len(framed)-120:])
			}
			if len(payload) > agentturn.EventPayloadBytes || len(payload) < agentturn.EventPayloadBytes-3 {
				t.Errorf("the frame shows %d bytes of the payload, want %d at a character", len(payload), agentturn.EventPayloadBytes)
			}
			if !strings.HasPrefix(payload, `{"agent":"W","task":"t1","text":"é€é€`) {
				t.Errorf("the frame starts %q, want the report's start", payload[:60])
			}
			if !strings.HasPrefix(rest, fmt.Sprintf("%d of ", len(payload))) {
				t.Errorf("frame cut line %q, want it to say %d bytes were shown", rest, len(payload))
			}
		})
	}
}

// TestACallThatIsATasksWorkReportsEveryHeldStatus: a call that is the work
// of a local task, which follows the remote task to its end, reports its
// answers as the call that handed its task back does, the first one
// included: it is the answer so far, which nobody has read. The task's
// result is then the answers since, and an idle caller with consent is
// woken as a local task's event wakes it.
func TestACallThatIsATasksWorkReportsEveryHeldStatus(t *testing.T) {
	for _, tc := range []struct {
		name, consent string
		starts        bool
	}{
		{"with consent", agenttool.ConsentPerson, true},
		{"with none", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newReportRigWith(t, tc.consent, true, "a", "b", "forever")
			de, data := rig.report(t)
			id := rig.task.ID()
			if de.Event.Name != ArtifactEvent || !strings.HasSuffix(de.Event.ID, "/report/1") || de.Origin.TaskID != id {
				t.Errorf("event %s %s from %+v, want a report of the call's task %s", de.Event.Name, de.Event.ID, de.Origin, id)
			}
			if data["text"] != "first: started" {
				t.Fatalf("first report = %v, want the answer so far", data)
			}
			close(rig.release["a"])
			if _, data = rig.report(t); data["text"] != "late: a done" {
				t.Fatalf("second report = %v, want the next answer only", data)
			}
			if tc.starts {
				waitFor(t, "the run a report started", func() bool { return rig.has("event: seen") })
			}
			if err := rig.task.Cancel(rig.ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case job := <-rig.stopped:
				if job != "forever" && job != "b" {
					t.Errorf("the remote job %q was stopped", job)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the remote job was left running")
			}
		})
	}
	t.Run("the result is the answers since", func(t *testing.T) {
		rig := newReportRigWith(t, "", true, "a", "b")
		_, data := rig.report(t)
		if data["text"] != "first: started" {
			t.Fatalf("first report = %v", data)
		}
		close(rig.release["a"])
		close(rig.release["b"])
		if err := rig.a.WaitForTasks(rig.ctx); err != nil {
			t.Fatal(err)
		}
		st, _ := rig.task.State(rig.ctx)
		if st.Status != agenttool.TaskCompleted || st.Result == nil {
			t.Fatalf("the task ended %+v, want completed", st)
		}
		all := st.Result.Output.Text
		for len(rig.framed) > 0 {
			_, data = rig.report(t)
			all += "\n" + data["text"]
		}
		for _, job := range []string{"a done", "b done"} {
			if n := strings.Count(all, job); n != 1 {
				t.Errorf("%q is in the reports and the result %d times, want once: %q", job, n, all)
			}
		}
		if strings.Contains(st.Result.Output.Text, "first: started") {
			t.Errorf("the result %q repeats the report", st.Result.Output.Text)
		}
	})
	t.Run("a plain call with no task reports nothing", func(t *testing.T) {
		var out outcome
		sink := &fakeSink{}
		ctx := agenttool.ContextWithEvents(context.Background(), sink)
		held := a2a.NewMessageForTask(a2a.MessageRoleAgent, a2a.TaskInfo{TaskID: "t1"}, a2a.TextPart{Text: "held"})
		held.ID = "h1"
		held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
		out.absorb(a2a.NewStatusUpdateEvent(a2a.TaskInfo{TaskID: "t1"}, a2a.TaskStateWorking, held))
		(&callState{remote: &remote{name: "w"}}).reportHeld(ctx, &out)
		if len(sink.events()) != 0 || out.partial {
			t.Errorf("a call that is no task's reported: %+v", sink.events())
		}
	})
}

// TestAReportCarriesTheWholeStructure: the event's data holds the A2A
// context, the state, the status message's ID and the artifacts that
// gained something, with the parts that are not text in a structured
// form: a file by its media type, name and uri or the count of its bytes,
// never the bytes, and a data part as it is. A later report carries only
// what the artifacts gained since.
func TestAReportCarriesTheWholeStructure(t *testing.T) {
	const task = a2a.TaskID("t1")
	info := a2a.TaskInfo{TaskID: task, ContextID: "ctx"}
	held := func(id string) *a2a.Message {
		m := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
		m.ID = id
		m.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
		return m
	}
	sink := &fakeSink{}
	ctx := agenttool.ContextWithEvents(context.Background(), sink)
	c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
	var out outcome
	ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "the answer"},
		a2a.FilePart{File: a2a.FileURI{FileMeta: a2a.FileMeta{MimeType: "image/png", Name: "a.png"}, URI: "https://x.example/a.png"}},
		a2a.FilePart{File: a2a.FileBytes{FileMeta: a2a.FileMeta{MimeType: "text/plain", Name: "b.txt"}, Bytes: "aGVsbG8="}},
		a2a.DataPart{Data: map[string]any{"rows": float64(3)}})
	ev.Artifact.ID, ev.Artifact.Name, ev.Artifact.Description = "m1", "result", "the output"
	out.absorb(ev)
	out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held("h1")))
	c.reportHeld(ctx, &out)
	evs := sink.events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	var data struct {
		Agent, Task, Text           string
		ContextID, State, MessageID string
		Artifacts                   []struct {
			ArtifactID  string           `json:"artifact_id"`
			Name        string           `json:"name"`
			Description string           `json:"description"`
			Parts       []map[string]any `json:"parts"`
		} `json:"artifacts"`
	}
	raw := strings.NewReplacer(`"context_id"`, `"contextid"`, `"message_id"`, `"messageid"`).Replace(string(evs[0].Data))
	if err := json.Unmarshal([]byte(raw), &data); err != nil {
		t.Fatal(err)
	}
	if data.Agent != "W" || data.Task != "t1" || data.ContextID != "ctx" || data.State != "working" || data.MessageID != "h1" || data.Text != "the answer" {
		t.Errorf("report = %+v", data)
	}
	if len(data.Artifacts) != 1 || data.Artifacts[0].ArtifactID != "m1" || data.Artifacts[0].Name != "result" || data.Artifacts[0].Description != "the output" {
		t.Fatalf("artifacts = %+v", data.Artifacts)
	}
	parts := data.Artifacts[0].Parts
	want := []map[string]any{
		{"kind": "text", "bytes": float64(10)},
		{"kind": "file", "uri": "https://x.example/a.png", "media_type": "image/png", "name": "a.png"},
		{"kind": "file", "bytes": float64(5), "media_type": "text/plain", "name": "b.txt"},
		{"kind": "data", "data": map[string]any{"rows": float64(3)}},
	}
	if len(parts) != len(want) {
		t.Fatalf("parts = %v, want %v", parts, want)
	}
	for i := range want {
		a, _ := json.Marshal(parts[i])
		b, _ := json.Marshal(want[i])
		if string(a) != string(b) {
			t.Errorf("part %d = %s, want %s", i, a, b)
		}
	}
	if strings.Contains(string(evs[0].Data), "aGVsbG8") {
		t.Errorf("the report carries the file's bytes: %s", evs[0].Data)
	}

	// The artifact grows by text, appended; the files and the data are
	// not carried again.
	more := a2a.NewArtifactEvent(info, a2a.TextPart{Text: " and more"})
	more.Artifact.ID, more.Append = "m1", true
	out.absorb(more)
	out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held("h2")))
	c.reportHeld(ctx, &out)
	evs = sink.events()
	if len(evs) != 2 {
		t.Fatalf("events = %d, want 2", len(evs))
	}
	var second map[string]any
	if err := json.Unmarshal(evs[1].Data, &second); err != nil {
		t.Fatal(err)
	}
	arts, _ := second["artifacts"].([]any)
	if second["text"] != "and more" || len(arts) != 1 || len(arts[0].(map[string]any)["parts"].([]any)) != 1 {
		t.Errorf("second report = %s, want the text gained alone", evs[1].Data)
	}

	// An update that replaces the artifact (append false) is carried whole
	// again, however many parts it has: its parts are no longer what the
	// reports carried. A replacement with as many parts, and one with
	// fewer, both.
	for i, replacement := range []a2a.ContentParts{
		{a2a.TextPart{Text: "new"}, a2a.FilePart{File: a2a.FileURI{URI: "https://x.example/other.png"}}, a2a.FilePart{File: a2a.FileURI{URI: "https://x.example/b.png"}}, a2a.DataPart{Data: map[string]any{"rows": float64(4)}}},
		{a2a.FilePart{File: a2a.FileURI{URI: "https://x.example/c.png"}}},
	} {
		repl := a2a.NewArtifactEvent(info, replacement...)
		repl.Artifact.ID = "m1"
		out.absorb(repl)
		out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held("h"+string(rune('3'+i)))))
		c.reportHeld(ctx, &out)
		evs = sink.events()
		if len(evs) != 3+i {
			t.Fatalf("events = %d, want %d", len(evs), 3+i)
		}
		var rep struct {
			Artifacts []struct {
				Parts []map[string]any `json:"parts"`
			} `json:"artifacts"`
		}
		if err := json.Unmarshal(evs[2+i].Data, &rep); err != nil {
			t.Fatal(err)
		}
		files := 0
		for _, p := range rep.Artifacts[0].Parts {
			if p["kind"] == "file" {
				files++
			}
		}
		if files != map[int]int{0: 2, 1: 1}[i] {
			t.Errorf("replacement %d report = %s, want its %d files carried again", i, evs[2+i].Data, map[int]int{0: 2, 1: 1}[i])
		}
	}
}

// TestTheStructureAfterTheTextCostsTheDefaultFrameNoText: the report's
// members agent, task and text come first, so the default frame, which
// cuts the compact JSON at a fixed size, shows the same leading text it
// would of {agent, task, text} alone.
func TestTheStructureAfterTheTextCostsTheDefaultFrameNoText(t *testing.T) {
	const task = a2a.TaskID("t1")
	info := a2a.TaskInfo{TaskID: task, ContextID: "ctx"}
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
	held.ID = "h1"
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	long := strings.Repeat("0123456789", 1000)
	sink := &fakeSink{}
	ctx := agenttool.ContextWithEvents(context.Background(), sink)
	c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
	var out outcome
	ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: long}, a2a.DataPart{Data: map[string]any{"rows": float64(3)}})
	ev.Artifact.ID = "m1"
	out.absorb(ev)
	out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
	c.reportHeld(ctx, &out)
	evs := sink.events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	frame := func(data json.RawMessage) string {
		item, err := agentturn.EventItem(agentturn.DeliveredEvent{Event: agenttool.EventOccurrence{ID: "x", Name: ArtifactEvent, Data: data}})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(item)
		var msg struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(raw, &msg); err != nil || len(msg.Content) != 1 {
			t.Fatalf("framed %s: %v", raw, err)
		}
		body := strings.SplitN(msg.Content[0].Text, "<<<event-data\n", 2)[1]
		body, _, _ = strings.Cut(body, "\n[cut: ")
		return body
	}
	bare, _ := json.Marshal(struct {
		Agent string `json:"agent"`
		Task  string `json:"task"`
		Text  string `json:"text"`
	}{"W", "t1", long})
	got, want := frame(evs[0].Data), frame(bare)
	if got != want {
		t.Errorf("the frame shows %d bytes of the report, want the %d of {agent, task, text} alone", len(got), len(want))
	}
}

// boundedSink refuses an event over its bound as the agent does.
type boundedSink struct {
	fakeSink
	bound int
}

func (s *boundedSink) Emit(ctx context.Context, ev agenttool.EventOccurrence) error {
	if len(ev.Data) > s.bound {
		return &agentturn.EventTooLargeError{Size: len(ev.Data), Bound: s.bound}
	}
	return s.fakeSink.Emit(ctx, ev)
}

// TestAReportOverWhatTheAgentTakesIsCutToFitAndSaysSo: the text is cut at a
// character to keep the event under the bound, with text_cut after it
// saying how much is shown of how much, instead of the report being lost.
func TestAReportOverWhatTheAgentTakesIsCutToFitAndSaysSo(t *testing.T) {
	const task = a2a.TaskID("t1")
	info := a2a.TaskInfo{TaskID: task, ContextID: "ctx"}
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
	held.ID = "h1"
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	long := strings.Repeat("é\"€", 2000)
	sink := &boundedSink{bound: 2000}
	ctx := agenttool.ContextWithEvents(context.Background(), sink)
	c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
	var out outcome
	ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: long}, a2a.FilePart{File: a2a.FileURI{URI: "https://x.example/a.png"}})
	ev.Artifact.ID = "m1"
	out.absorb(ev)
	out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
	c.reportHeld(ctx, &out)
	evs := sink.events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want the report, cut", len(evs))
	}
	if len(evs[0].Data) > sink.bound {
		t.Errorf("the report is %d bytes, over the bound %d", len(evs[0].Data), sink.bound)
	}
	var data struct {
		Text    string `json:"text"`
		TextCut struct {
			Shown int `json:"shown_bytes"`
			Of    int `json:"of_bytes"`
		} `json:"text_cut"`
		Artifacts []struct {
			Parts []map[string]any `json:"parts"`
		} `json:"artifacts"`
	}
	if err := json.Unmarshal(evs[0].Data, &data); err != nil {
		t.Fatal(err)
	}
	if !utf8.ValidString(data.Text) || data.TextCut.Shown != len(data.Text) || data.TextCut.Of != len(long) || !strings.HasPrefix(long, data.Text) || len(data.Text) == 0 {
		t.Errorf("text %d bytes, text_cut %+v, want a prefix of the %d bytes at a character", len(data.Text), data.TextCut, len(long))
	}
	if len(data.Artifacts) != 1 || len(data.Artifacts[0].Parts) != 2 {
		t.Errorf("artifacts = %+v, want the parts kept", data.Artifacts)
	}
	// text_cut comes right after text.
	raw := string(evs[0].Data)
	if i, j := strings.Index(raw, `"text":`), strings.Index(raw, `"text_cut":`); i < 0 || j < i || strings.Contains(raw[i+7:j], `"context_id"`) {
		t.Errorf("text_cut is not right after text: %.80s...", raw[i:])
	}
	// A report that fits is not cut.
	short := &boundedSink{bound: 2000}
	ctx = agenttool.ContextWithEvents(context.Background(), short)
	var out2 outcome
	e2 := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "short"})
	e2.Artifact.ID = "m1"
	out2.absorb(e2)
	out2.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
	(&callState{remote: &remote{name: "w", agent: "W"}, handed: true}).reportHeld(ctx, &out2)
	if got := short.events(); len(got) != 1 || strings.Contains(string(got[0].Data), "text_cut") {
		t.Errorf("a report that fits was cut: %v", got)
	}
}

// reportsTo runs the batches of events, each ended by a held status, to a
// call whose agent takes events of at most bound, and returns the reports.
func reportsTo(t *testing.T, bound int, events ...[]a2a.Event) []agenttool.EventOccurrence {
	t.Helper()
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	sink := &boundedSink{bound: bound}
	ctx := agenttool.ContextWithEvents(context.Background(), sink)
	c := &callState{remote: &remote{name: "w", agent: "W"}, handed: true}
	var out outcome
	for i, batch := range events {
		for _, ev := range batch {
			out.absorb(ev)
		}
		held := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
		held.ID = fmt.Sprintf("h%d", i)
		held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
		out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
		c.reportHeld(ctx, &out)
	}
	return sink.events()
}

// TestAReportWhoseStructureAloneIsTooLargeIsStillSent: a data part carried
// whole is larger than the agent takes; the report is sent with the part
// described by its size, a later report still flows, and when even that
// does not fit the artifacts are described by their count of parts.
func TestAReportWhoseStructureAloneIsTooLargeIsStillSent(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	t.Run("a data part", func(t *testing.T) {
		huge := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "the answer"}, a2a.DataPart{Data: map[string]any{"blob": strings.Repeat("x", 50000)}})
		huge.Artifact.ID = "m1"
		later := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "next"})
		later.Artifact.ID = "m2"
		evs := reportsTo(t, 2000, []a2a.Event{huge}, []a2a.Event{later})
		if len(evs) != 2 {
			t.Fatalf("events = %d, want the report and the one after it", len(evs))
		}
		var first struct {
			Text      string `json:"text"`
			TextCut   *struct{}
			Artifacts []struct {
				Parts []map[string]any `json:"parts"`
			} `json:"artifacts"`
		}
		if err := json.Unmarshal(evs[0].Data, &first); err != nil {
			t.Fatal(err)
		}
		if first.Text != "the answer" || first.TextCut != nil || len(evs[0].Data) > 2000 {
			t.Errorf("first report = %s, want the text whole under the bound", evs[0].Data)
		}
		var data map[string]any
		for _, p := range first.Artifacts[0].Parts {
			if p["kind"] == "data" {
				data = p
			}
		}
		if data == nil || data["bytes"].(float64) < 50000 || data["data"] != nil {
			t.Errorf("the data part is %v, want it described by its size", data)
		}
		if !strings.Contains(string(evs[1].Data), `"text":"next"`) {
			t.Errorf("the later report = %s", evs[1].Data)
		}
	})
	t.Run("many artifacts", func(t *testing.T) {
		var batch []a2a.Event
		for i := range 40 {
			ev := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "t"},
				a2a.FilePart{File: a2a.FileURI{URI: "https://x.example/" + strings.Repeat("p", 100) + fmt.Sprint(i)}},
				a2a.DataPart{Data: map[string]any{"n": float64(i)}})
			ev.Artifact.ID = a2a.ArtifactID(fmt.Sprintf("a%d", i))
			batch = append(batch, ev)
		}
		evs := reportsTo(t, 2500, batch)
		if len(evs) != 1 || len(evs[0].Data) > 2500 {
			t.Fatalf("events = %d (%d bytes), want one report under the bound", len(evs), len(evs[0].Data))
		}
		var rep struct {
			Artifacts []map[string]any `json:"artifacts"`
		}
		if err := json.Unmarshal(evs[0].Data, &rep); err != nil {
			t.Fatal(err)
		}
		for _, a := range rep.Artifacts {
			if a["parts"] != nil || a["parts_omitted"] == nil {
				t.Fatalf("artifact %v, want its parts described by their count", a)
			}
		}
	})
	t.Run("nothing fits", func(t *testing.T) {
		var batch []a2a.Event
		for i := range 400 {
			ev := a2a.NewArtifactEvent(info, a2a.DataPart{Data: map[string]any{"n": float64(i)}})
			ev.Artifact.ID = a2a.ArtifactID(fmt.Sprintf("artifact-number-%d", i))
			batch = append(batch, ev)
		}
		later := a2a.NewArtifactEvent(info, a2a.TextPart{Text: "after"})
		later.Artifact.ID = "z"
		evs := reportsTo(t, 1000, batch, []a2a.Event{later})
		if len(evs) != 2 || !strings.Contains(string(evs[1].Data), `"text":"after"`) {
			t.Fatalf("events = %d, want a report for the huge structure and the one after it", len(evs))
		}
	})
}

// TestTheTextCutKeepsTheMostThatFits: bisection lands on a character, and
// the next character would not fit.
func TestTheTextCutKeepsTheMostThatFits(t *testing.T) {
	text := strings.Repeat("é€", 1000)
	build := func(text string, cut *textCut, arts []map[string]any) ([]byte, error) {
		return json.Marshal(struct {
			Text    string   `json:"text"`
			TextCut *textCut `json:"text_cut,omitempty"`
		}{text, cut})
	}
	for _, bound := range []int{100, 101, 102, 103, 104, 105, 106, 500, 997} {
		data, ok := fitReport(text, build, nil, bound)
		if !ok || len(data) > bound {
			t.Fatalf("bound %d: ok %v, %d bytes", bound, ok, len(data))
		}
		var got struct {
			Text    string   `json:"text"`
			TextCut *textCut `json:"text_cut"`
		}
		if err := json.Unmarshal(data, &got); err != nil || !utf8.ValidString(got.Text) || got.TextCut.ShownBytes != len(got.Text) {
			t.Fatalf("bound %d: %v, %+v", bound, err, got)
		}
		// One character more is over the bound, whichever it is.
		_, r := utf8.DecodeRuneInString(text[len(got.Text):])
		more := len(got.Text) + r
		if d, _ := build(text[:more], &textCut{ShownBytes: more, OfBytes: len(text)}, nil); len(d) <= bound {
			t.Errorf("bound %d: %d bytes of text shown, but %d fit", bound, len(got.Text), more)
		}
	}
}
