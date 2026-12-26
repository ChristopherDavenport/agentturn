package a2a

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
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
)

const progress = "let me look"

// looksThen says [progress], calls "look", and, once it has the output, ends
// as end does.
type looksThen struct {
	end func(context.Context, *openresponses.Emitter) error
}

func (m looksThen) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	for _, item := range req.Input {
		if _, ok := item.(*openresponses.FunctionCallOutput); ok {
			return m.end(ctx, em)
		}
	}
	if err := em.Item(openresponses.AssistantText(progress)); err != nil {
		return err
	}
	return calls(em, "look")
}

func calls(em *openresponses.Emitter, name string) error {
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
	return em.Complete()
}

// servedLooking serves through front/a2a an agent that looks and then ends as
// end does, its "refund" put to the caller and its "stop" ending the run with
// nothing to say, in at most maxTurns turns, 0 for any number.
func servedLooking(t *testing.T, end func(context.Context, *openresponses.Emitter) error, maxTurns int) (*a2aclient.Client, *a2a.AgentCard) {
	t.Helper()
	nothing := func(context.Context, agenttool.NoArgs) (string, error) { return "found", nil }
	stop := agenttool.NewFunc("stop", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Result{Terminate: true}, nil
	})
	cfg := agentturn.Config{Model: looksThen{end}, MaxTurns: maxTurns, Tools: []agenttool.Tool{agenttool.New("look", "", nothing), agenttool.New("refund", "", nothing), stop},
		BeforeToolCall: func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			if info.Call.Name == "refund" {
				return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "a person approves refunds"}, nil
			}
			return nil, nil
		}}
	auth := fronta2a.Authenticator{Name: "bearer", Scheme: a2a.HTTPAuthSecurityScheme{Scheme: "Bearer"},
		Principal: func(*http.Request) (string, error) { return "alice", nil }}
	exec := fronta2a.New(cfg, fronta2a.WithAuthenticator(auth), fronta2a.WithEscalation())
	card := &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: true}}
	expose(t, a2asrv.NewJSONRPCHandler(exec.RequestHandler()), card)
	client, err := dial(card)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	return client, card
}

func says(text string, refuse bool) func(context.Context, *openresponses.Emitter) error {
	return func(_ context.Context, em *openresponses.Emitter) error {
		w, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		add := w.Text
		if refuse {
			add = w.Refusal
		}
		if err := add(text); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
}

// TestProgressIsNeverTheAnswerOrTheReason: a front/a2a agent says something,
// runs a tool, and then ends each way a task can.
func TestProgressIsNeverTheAnswerOrTheReason(t *testing.T) {
	blocked := make(chan struct{}, 1)
	for _, tc := range []struct {
		name string
		end  func(context.Context, *openresponses.Emitter) error
		// want is the whole result, or what the error says.
		want, err string
		cancel    bool
		maxTurns  int
	}{
		{name: "an answer", end: says("found it", false), want: "found it"},
		{name: "a refusal", end: says("I will not", true), want: "I will not"},
		{name: "nothing", end: func(_ context.Context, em *openresponses.Emitter) error { return em.Complete() }, want: ""},
		{name: "a terminating tool with no output", end: func(_ context.Context, em *openresponses.Emitter) error {
			if err := em.Item(openresponses.AssistantText(progress)); err != nil {
				return err
			}
			return calls(em, "stop")
		}, want: ""},
		// What the agent had got to is told as partial work, and no answer.
		{name: "the turn limit", maxTurns: 1, err: "without a final answer"},
		{name: "a failure", end: func(context.Context, *openresponses.Emitter) error {
			return openresponses.ServerError("down", "model down")
		}, err: "task failed"},
		{name: "a cancel", end: func(ctx context.Context, _ *openresponses.Emitter) error {
			blocked <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, err: "cancelled", cancel: true},
		{name: "a permission", end: func(_ context.Context, em *openresponses.Emitter) error { return calls(em, "refund") }, err: "refund"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, card := servedLooking(t, tc.end, tc.maxTurns)
			var recs records
			ctx, stop := context.WithTimeout(agenttool.ContextWithRecorder(context.Background(), recs.fn), 10*time.Second)
			defer stop()
			var res agenttool.Result
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				res, err = New(client, card).Execute(ctx, agenttool.Call{ID: "c1", Args: followArgs})
			}()
			if tc.cancel {
				<-blocked
				waitFor(t, "the task's record", func() bool { return len(recs.of(Callee{}.RecordNS())) > 0 })
				var callee Callee
				if err := json.Unmarshal(recs.of(Callee{}.RecordNS())[0], &callee); err != nil {
					t.Fatal(err)
				}
				if _, err := client.CancelTask(ctx, &a2a.TaskIDParams{ID: a2a.TaskID(callee.Task)}); err != nil {
					t.Fatal(err)
				}
			}
			<-done
			switch {
			case tc.err == "":
				if err != nil || res.Output.Text != tc.want {
					t.Errorf("result = %q, %v, want %q", res.Output.Text, err, tc.want)
				}
			case err == nil || !strings.Contains(err.Error(), tc.err) || tc.maxTurns == 0 && strings.Contains(err.Error(), progress) || res.Output.Text != "":
				t.Errorf("result = %q, error = %v, want %q", res.Output.Text, err, tc.err)
			}
		})
	}
}

// TestAHandedBackTaskReportsNoPreamble: the report of a held task is the
// answer, and nothing the agent said before its call.
func TestAHandedBackTaskReportsNoPreamble(t *testing.T) {
	release := make(chan struct{})
	job := agenttool.NewFunc("look", "works in the background", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(context.Context) (agenttool.Result, error) {
			<-release
			return agenttool.Text("worked"), nil
		})
	})
	answered := false
	model := looksThen{end: func(ctx context.Context, em *openresponses.Emitter) error {
		text := "first answer"
		if answered {
			text = "late answer"
		}
		answered = true
		return says(text, false)(ctx, em)
	}}
	cfg := agentturn.Config{Model: model, Tools: []agenttool.Tool{job}, Tasks: true}
	client, card := serve(t, fronta2a.New(cfg), fronta2a.AgentCard(context.Background(), cfg, "", ""))
	sink := &fakeSink{}
	var local agenttool.LocalTasks
	ctx := agenttool.ContextWithEvents(agenttool.ContextWithTasks(context.Background(), &local), sink)
	res, err := New(client, card, WithHandBack()).Execute(ctx, agenttool.Call{ID: "c1", Args: followArgs})
	if err != nil || res.Task == nil {
		t.Fatalf("result = %+v, %v, want the task handed back", res, err)
	}
	texts := func() (out []string) {
		for _, ev := range sink.events() {
			var d struct{ Text string }
			_ = json.Unmarshal(ev.Data, &d)
			out = append(out, d.Text)
		}
		return out
	}
	waitFor(t, "the report", func() bool { return len(texts()) > 0 })
	close(release)
	completedWith(t, res.Task, "late answer")
	if got := texts(); !slices.Equal(got, []string{"first answer"}) {
		t.Errorf("reports = %q, want the first answer alone", got)
	}
}
