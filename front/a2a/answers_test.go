package a2a

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// step is one response of a played model: whole messages, then what then
// does, its error ending the stream, then calls.
type step struct {
	says  []string
	then  func(context.Context) error
	calls []string
}

// played answers each request with the next of its steps.
type played struct {
	steps []step
	mu    sync.Mutex
	n     int
}

func (p *played) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	p.mu.Lock()
	s := p.steps[min(p.n, len(p.steps)-1)]
	p.n++
	p.mu.Unlock()
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	for _, text := range s.says {
		if err := em.Item(openresponses.AssistantText(text)); err != nil {
			return err
		}
	}
	if s.then != nil {
		if err := s.then(ctx); err != nil {
			return err
		}
	}
	for _, name := range s.calls {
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

// shown is one event of a task's stream as the tests read it: an artifact
// and its text, or a status with a message, or its end, and its text.
func shown(t *testing.T, ev a2a.Event) string {
	t.Helper()
	switch e := ev.(type) {
	case *a2a.TaskArtifactUpdateEvent:
		if e.Append || !e.LastChunk || e.Artifact.Name != artifactName {
			t.Errorf("artifact %+v of %+v is not whole", e, e.Artifact)
		}
		return "artifact " + partsText(e.Artifact.Parts)
	case *a2a.TaskStatusUpdateEvent:
		m := e.Status.Message
		switch {
		case m == nil && !e.Final:
			return ""
		case m == nil:
			return string(e.Status.State)
		case m.Metadata[MetaHeld] != nil:
			return "held"
		case m.Metadata[MetaMessage] == true:
			return "told"
		case e.Status.State == a2a.TaskStateFailed:
			return "failed"
		}
		return string(e.Status.State) + " " + partsText(m.Parts)
	}
	return ""
}

// TestAnArtifactIsAnAnswer: what a run says before a tool runs is a working
// status's message, and what it answers with an artifact, in that order.
func TestAnArtifactIsAnAnswer(t *testing.T) {
	gate := make(chan struct{})
	var release chan struct{}
	work := agenttool.NewFunc("work", "works", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.Text("worked"), Tell(ctx, "ran")
	})
	job := agenttool.NewFunc("job", "works in the background", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(context.Context) (agenttool.Result, error) {
			<-release
			return agenttool.Text("worked"), nil
		})
	})
	guard := func(replace bool) func(context.Context, agentturn.OutputInfo) (*openresponses.Message, error) {
		return func(_ context.Context, info agentturn.OutputInfo) (*openresponses.Message, error) {
			switch {
			case !strings.Contains(info.Message.Text(), "s3cr3t"):
				return nil, nil
			case replace:
				return openresponses.AssistantText("[redacted]"), nil
			}
			return nil, agentturn.ErrGuard
		}
	}
	// stop ends the run with nothing to say.
	stop := agenttool.NewFunc("stop", "ends the run", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Result{Terminate: true}, nil
	})
	coded := []step{{says: []string{"code s3cr3t"}, calls: []string{"work"}}, {says: []string{"fine"}}}
	for _, tc := range []struct {
		name  string
		steps []step
		cfg   agentturn.Config
		msg   *a2a.Message
		want  []string
	}{
		{name: "text, tools, text",
			steps: []step{{says: []string{"looking", "closely"}, calls: []string{"work", "work"}}, {says: []string{"done"}}},
			want:  []string{"working looking", "working closely", "told", "told", "artifact done", "completed done"}},
		{name: "two messages in one answer",
			steps: []step{{says: []string{"one", "two"}}},
			want:  []string{"artifact one", "artifact two", "completed two"}},
		{name: "hidden and copied messages a hook adds",
			cfg: agentturn.Config{BeforeTurn: func(context.Context, agentturn.TurnStartInfo) (openresponses.Items, error) {
				return openresponses.Items{agentturn.Hidden(openresponses.AssistantText("a note to self")), agentturn.Copied(openresponses.AssistantText("from elsewhere"))}, nil
			}},
			steps: []step{{says: []string{"done"}}},
			want:  []string{"artifact done", "completed done"}},
		{name: "a permission asked after text", msg: declaring("remote", "go"),
			steps: []step{{says: []string{"may I?"}, calls: []string{"remote"}}},
			want:  []string{"artifact may I?", "input-required "}},
		{name: "a call that is refused",
			cfg: agentturn.Config{BeforeToolCall: func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
				return &agentturn.ToolDecision{Action: agentturn.Block, Reason: "no"}, nil
			}},
			steps: []step{{says: []string{"trying"}, calls: []string{"work"}}, {says: []string{"cannot"}}},
			want:  []string{"artifact trying", "artifact cannot", "completed cannot"}},
		{name: "a steer taken after an answer",
			steps: []step{{says: []string{"first"}, then: func(context.Context) error { <-gate; return nil }}, {says: []string{"on it"}, calls: []string{"work"}}, {says: []string{"second"}}},
			want:  []string{"artifact first", "working on it", "told", "artifact second", "completed second"}},
		{name: "a held task",
			steps: []step{{says: []string{"looking"}, calls: []string{"job"}}, {says: []string{"first answer"}}, {says: []string{"late answer"}}},
			want:  []string{"working looking", "artifact first answer", "held", "artifact late answer", "completed late answer"}},
		{name: "a guard's replacement", cfg: agentturn.Config{OutputGuard: guard(true)}, steps: coded,
			want: []string{"working [redacted]", "told", "artifact fine", "completed fine"}},
		{name: "a guard that withholds", cfg: agentturn.Config{OutputGuard: guard(false)}, steps: coded,
			want: []string{"rejected " + RefusedText}},
		{name: "a run that fails after a whole message",
			steps: []step{{says: []string{"so far"}, then: func(context.Context) error { return openresponses.ServerError("down", "model down") }}},
			want:  []string{"artifact so far", "failed"}},
		{name: "an empty answer", steps: []step{{}}, want: []string{"completed "}},
		{name: "the turn limit right after a tool", cfg: agentturn.Config{MaxTurns: 1},
			steps: []step{{says: []string{"looking"}, calls: []string{"work"}}},
			want:  []string{"working looking", "told", "completed "}},
		{name: "a terminating tool with no output",
			steps: []step{{says: []string{"looking"}, calls: []string{"stop"}}},
			want:  []string{"working looking", "completed "}},
		{name: "a late result's run with no text",
			steps: []step{{says: []string{"looking"}, calls: []string{"job"}}, {says: []string{"first answer"}}, {}},
			want:  []string{"working looking", "artifact first answer", "held", "completed "}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			cfg.Model, cfg.Tasks, cfg.Tools = &played{steps: tc.steps}, true, []agenttool.Tool{work, job, stop}
			release = make(chan struct{})
			h := New(cfg, WithDeliverWhileBusy()).RequestHandler()
			msg := tc.msg
			if msg == nil {
				msg = userMessage("go")
			}
			var got []string
			steered := false
			for ev, err := range h.OnSendMessageStream(context.Background(), &a2a.MessageSendParams{Message: msg}) {
				if err != nil {
					t.Fatal(err)
				}
				if tc.name == "a steer taken after an answer" && !steered {
					steered = true
					steer := a2a.NewMessageForTask(a2a.MessageRoleUser, ev, a2a.TextPart{Text: "and then?"})
					if _, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: steer, Config: nonBlocking}); err != nil {
						t.Fatal(err)
					}
					close(gate)
				}
				if s := shown(t, ev); s != "" {
					got = append(got, s)
				}
				if b, _ := json.Marshal(ev); strings.Contains(string(b), "s3cr3t") {
					t.Errorf("the withheld text is in %s", b)
				}
				if shown(t, ev) == "held" {
					close(release)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("stream = %q, want %q", got, tc.want)
			}
		})
	}
}

// recorded keeps what an execution writes.
type recorded struct {
	eventqueue.Queue
	events []a2a.Event
}

func (q *recorded) Write(_ context.Context, ev a2a.Event) error {
	q.events = append(q.events, ev)
	return nil
}

// TestAnAbortedRunWritesNothingMore: the canceler may have settled the task,
// so what the run had said is not written after it.
func TestAnAbortedRunWritesNothingMore(t *testing.T) {
	said := make(chan struct{})
	exec := New(agentturn.Config{Model: &played{steps: []step{{says: []string{"a thought"}, then: func(ctx context.Context) error {
		close(said)
		<-ctx.Done()
		return ctx.Err()
	}}}}})
	q := &recorded{}
	done := make(chan error, 1)
	go func() {
		done <- exec.Execute(context.Background(), &a2asrv.RequestContext{Message: userMessage("go"), TaskID: "t1", ContextID: "c1"}, q)
	}()
	<-said
	exec.mu.Lock()
	cancel := exec.cancels["t1"]
	exec.mu.Unlock()
	cancel() // the run's, the execution's context staying open
	if err := <-done; err != nil {
		t.Fatalf("Execute = %v", err)
	}
	var got []string
	for _, ev := range q.events {
		if s := shown(t, ev); s != "" {
			got = append(got, s)
		}
	}
	if !slices.Equal(got, []string{"canceled"}) {
		t.Errorf("written = %q, want the canceled status alone", got)
	}
}

// TestAStatusWithNoTextSurvivesTheStoreAndTheWire: its message has no part,
// kept by the SDK's store and read back from JSON.
func TestAStatusWithNoTextSurvivesTheStoreAndTheWire(t *testing.T) {
	h := a2asrv.NewHandler(New(agentturn.Config{Model: &played{steps: []step{{}}}}))
	sent := sendTask(t, h, userMessage("go"))
	stored, err := h.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: sent.ID})
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	var read a2a.Task
	if err := json.Unmarshal(b, &read); err != nil {
		t.Fatal(err)
	}
	if m := read.Status.Message; m == nil || len(m.Parts) != 0 || !strings.Contains(string(b), `"parts":[]`) {
		t.Errorf("status = %+v of %s, want a message with no part", read.Status, b)
	}
}
