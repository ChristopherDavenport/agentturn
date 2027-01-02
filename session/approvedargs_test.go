package session

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// approvedCall is a session whose model calls upper once, with {"text":"a"}.
type approvedCall struct {
	t     *testing.T
	ctx   context.Context
	store *deadStore
	id    string
	rec   *Recorder
	agent *agentturn.Agent
	// hook is what BeforeToolCall says of the call, nil to allow it.
	hook *agentturn.ToolDecision
	// saw is the text the hook was last shown, ran what the tool ran with.
	saw string
	ran []string
}

func newApprovedCall(t *testing.T, hook *agentturn.ToolDecision) *approvedCall {
	t.Helper()
	g := &approvedCall{t: t, ctx: context.Background(), hook: hook, store: &deadStore{Store: agentsession.NewMemoryStore()}}
	rec, s, err := Start(g.ctx, g.store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	g.id, g.rec = s.ID(), rec
	g.agent = agentturn.New(g.config())
	t.Cleanup(rec.Attach(g.agent))
	return g
}

func (g *approvedCall) config() agentturn.Config {
	upper := agenttool.New("upper", "uppercase", func(_ context.Context, a echoArgs) (string, error) {
		g.ran = append(g.ran, a.Text)
		return strings.ToUpper(a.Text), nil
	})
	return agentturn.Config{
		Model: cutModel{turns: [][]string{{"c1"}}}, ModelName: "m", Tools: []agenttool.Tool{upper},
		BeforeToolCall: func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			var a echoArgs
			if err := json.Unmarshal(info.Args, &a); err != nil {
				return nil, err
			}
			g.saw = a.Text
			if g.hook == nil {
				return nil, nil
			}
			d := *g.hook
			return &d, nil
		},
	}
}

func (g *approvedCall) prompt() {
	g.t.Helper()
	if end, err := g.agent.Prompt(g.ctx, openresponses.UserText("go")); err != nil && end == nil {
		g.t.Fatal(err)
	}
}

func (g *approvedCall) resume(a agentturn.Answer) {
	g.t.Helper()
	if end, err := g.agent.Resume(g.ctx, a); err != nil && end == nil {
		g.t.Fatal(err)
	}
}

// restart is the next process over the record.
func (g *approvedCall) restart() {
	g.t.Helper()
	g.store.revive(nil)
	rec, s, err := Resume(g.ctx, g.store, g.id)
	if err != nil {
		g.t.Fatal(err)
	}
	opts, err := AgentOptions(s)
	if err != nil {
		g.t.Fatal(err)
	}
	g.rec = rec
	g.agent = agentturn.New(g.config(), opts...)
	g.t.Cleanup(rec.Attach(g.agent))
}

// replay resumes with what ReplayAnswers says of the record.
func (g *approvedCall) replay() {
	g.t.Helper()
	s, err := g.store.Open(g.ctx, g.id)
	if err != nil {
		g.t.Fatal(err)
	}
	answers, err := ReplayAnswers(g.ctx, s, g.config().Tools)
	if err != nil {
		g.t.Fatal(err)
	}
	if end, err := g.agent.Resume(g.ctx, answers...); err != nil && end == nil {
		g.t.Fatal(err)
	}
}

// dieAtDispatch ends the process as the call is about to be handed over.
func (g *approvedCall) dieAtDispatch() {
	g.store.die = func(_ string, e agentsession.Entry) bool {
		_, ok := e.(*agentsession.DispatchEntry)
		return ok
	}
}

// abortAt aborts the next run at the first event at takes.
func (g *approvedCall) abortAt(at func(agentturn.Event) bool) (stop func()) {
	return g.agent.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if at(ev) {
			g.agent.Abort()
		}
		return nil
	})
}

func atToolStart(ev agentturn.Event) bool { _, ok := ev.(*agentturn.ToolStart); return ok }
func atRunStart(ev agentturn.Event) bool  { _, ok := ev.(*agentturn.RunStart); return ok }

// pendingText is the text the pending call would run with.
func pendingText(t *testing.T, pending []agentturn.PendingCall) string {
	t.Helper()
	if len(pending) != 1 {
		t.Fatalf("pending = %+v", pending)
	}
	raw := pending[0].Args
	if raw == nil {
		raw = json.RawMessage(pending[0].Call.Arguments)
	}
	var a echoArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatal(err)
	}
	return a.Text
}

func (g *approvedCall) recorded() string {
	g.t.Helper()
	s, err := g.store.Open(g.ctx, g.id)
	if err != nil {
		g.t.Fatal(err)
	}
	pending, err := Pending(s)
	if err != nil {
		g.t.Fatal(err)
	}
	return pendingText(g.t, pending)
}

// What was approved is what runs, or is asked about: a call approved and
// not yet handed to its tool keeps the arguments the approval was given
// for, over a death and over an abort. A hook's own rewrite of a call
// nobody was asked about is the hook's to make again.
func TestApprovedArgumentsSurviveADeathAndAnAbort(t *testing.T) {
	ask := &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "ask", By: agentsession.ByPolicy}
	askRewritten := &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "ask", By: agentsession.ByPolicy, Args: json.RawMessage(`{"text":"shown"}`)}
	rewrite := &agentturn.ToolDecision{Args: json.RawMessage(`{"text":"policy"}`)}
	edit := agentturn.ApproveWith("c1", json.RawMessage(`{"text":"mine"}`)).WithBy(agentsession.ByHuman)
	approve := agentturn.Approve("c1").WithBy(agentsession.ByHuman)

	for _, tc := range []struct {
		name string
		hook *agentturn.ToolDecision
		run  func(*approvedCall)
		// want is the text left pending, and then run.
		want string
	}{
		{"edited by the person, then a death", ask, func(g *approvedCall) {
			g.prompt()
			g.dieAtDispatch()
			g.resume(edit)
			g.restart()
		}, "mine"},
		{"rewritten by the hook that held it and approved unchanged, then a death", askRewritten, func(g *approvedCall) {
			g.prompt()
			g.dieAtDispatch()
			g.resume(approve)
			g.restart()
		}, "shown"},
		{"edited by the person, then an abort in the same process", ask, func(g *approvedCall) {
			g.prompt()
			stop := g.abortAt(atToolStart)
			g.resume(edit)
			stop()
		}, "mine"},
		{"rewritten by the hook that held it, then an abort in the same process", askRewritten, func(g *approvedCall) {
			g.prompt()
			stop := g.abortAt(atToolStart)
			g.resume(approve)
			stop()
		}, "shown"},
		{"edited, on a call a death left undispatched, then a death", nil, func(g *approvedCall) {
			g.dieAtDispatch()
			g.prompt()
			g.restart()
			g.dieAtDispatch()
			g.resume(edit)
			g.restart()
		}, "mine"},
		{"edited, on a call a death left undispatched, then an abort before its batch", nil, func(g *approvedCall) {
			g.dieAtDispatch()
			g.prompt()
			g.restart()
			stop := g.abortAt(atRunStart)
			g.resume(edit)
			stop()
		}, "mine"},
		{"approved, rewritten by the hook on a later resume, then another death", ask, func(g *approvedCall) {
			g.prompt()
			g.dieAtDispatch()
			g.resume(edit)
			g.restart()
			g.hook = rewrite
			g.dieAtDispatch()
			g.replay()
			g.restart()
		}, "mine"},
		{"rewritten by the hook, nobody asked, then a death", rewrite, func(g *approvedCall) {
			g.dieAtDispatch()
			g.prompt()
			g.restart()
		}, "a"},
		{"rewritten by the hook, nobody asked, then an abort", rewrite, func(g *approvedCall) {
			stop := g.abortAt(atToolStart)
			g.prompt()
			stop()
		}, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// With a hook that allows, what was approved runs.
			g := newApprovedCall(t, tc.hook)
			tc.run(g)
			if got := g.recorded(); got != tc.want {
				t.Errorf("the record holds %q, want %q", got, tc.want)
			}
			if got := pendingText(t, g.agent.State().Pending); got != tc.want {
				t.Errorf("the agent holds %q, want %q", got, tc.want)
			}
			g.hook = nil
			g.resume(approve)
			if want := []string{tc.want}; !slices.Equal(g.ran, want) || g.saw != tc.want {
				t.Errorf("ran %q, the hook saw %q, want %q", g.ran, g.saw, tc.want)
			}

			// With one that asks, it is what the person is asked about.
			g = newApprovedCall(t, tc.hook)
			tc.run(g)
			g.hook = ask
			g.resume(approve)
			if got := g.recorded(); got != tc.want {
				t.Errorf("asked about %q, want %q", got, tc.want)
			}
			if len(g.ran) != 0 {
				t.Errorf("ran %q before an answer", g.ran)
			}
		})
	}
}
