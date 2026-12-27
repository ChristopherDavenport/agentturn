package session

import (
	"context"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// TestJudgedNamesTheJudgeAndTheCall: a hook that has a model judge a call
// names the judge's session and the call's entry from beside the run, in the
// session the call is of, a child's too, and the record verifies.
func TestJudgedNamesTheJudgeAndTheCall(t *testing.T) {
	for _, child := range []bool{false, true} {
		ctx := context.Background()
		store := agentsession.NewMemoryStore()
		rec, s, err := Start(ctx, store, agentsession.Header{})
		if err != nil {
			t.Fatal(err)
		}
		var target string
		judge := func(ctx context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			var ok bool
			if target, ok = rec.EntryOf(ctx, info.Call); !ok {
				t.Error("the call has no entry")
			}
			_, err := rec.Judged(ctx, "judge-1", target)
			return nil, err
		}
		a := agentturn.New(agentturn.Config{Model: allCalls{}, Tools: []agenttool.Tool{upper}, BeforeToolCall: judge})
		if child {
			if ctx, err = rec.StartChild(ctx, "made"); err != nil {
				t.Fatal(err)
			}
			a.Subscribe(func(ctx context.Context, ev agentturn.Event) error { rec.Observe(ctx, ev); return nil })
		} else {
			defer rec.Attach(a)()
		}
		if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		if child {
			if s, err = store.Open(context.Background(), SessionIDFromContext(ctx)); err != nil {
				t.Fatal(err)
			}
		}
		judges, err := s.Judges(s.Leaf())
		if err != nil || len(judges) != 1 || judges[0].Session != "judge-1" || judges[0].Target != target || target != callsOf(t, s)["upper"].Entry.ID {
			t.Errorf("child %v: judges = %+v, %v, want judge-1 of %s", child, judges, err, target)
		}
		verifyAll(t, s)
		if _, err := rec.Judged(ctx, "", target); err == nil {
			t.Error("a judge with no session was named")
		}
	}
}
