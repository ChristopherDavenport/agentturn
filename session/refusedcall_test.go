package session

import (
	"context"
	"errors"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// A process can stop between the refusal of a call and the output that
// carries it. The record then refuses a call that an agent seeded before
// the refusal still holds: its approval must not run the tool.
func TestRefusedCallIsNotDispatched(t *testing.T) {
	hold := func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "ask"}, nil
	}
	for _, tc := range []struct {
		name   string
		refuse agentturn.Answer
	}{
		{"refused by an answer", agentturn.Output(openresponses.NewFunctionCallOutput("c1", "no"))},
		{"refused and the run ended", agentturn.Refuse(openresponses.NewFunctionCallOutput("c1", "no"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := &deadStore{Store: agentsession.NewMemoryStore(), die: func(_ string, e agentsession.Entry) bool {
				it, ok := e.(*agentsession.ItemEntry)
				return ok && it.Item.ItemType() == "function_call_output"
			}}
			rec, s, err := Start(ctx, store, agentsession.Header{Records: agentsession.AllRecords})
			if err != nil {
				t.Fatal(err)
			}
			ran := 0
			tool := agenttool.New("upper", "uppercase", func(context.Context, echoArgs) (string, error) {
				ran++
				return "X", nil
			})
			cfg := agentturn.Config{Model: cutModel{turns: [][]string{{"c1"}}}, ModelName: "m", Tools: []agenttool.Tool{tool}, BeforeToolCall: hold}
			a := agentturn.New(cfg)
			detach := rec.Attach(a)
			if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			st := a.State()
			stale := agentturn.New(cfg, agentturn.WithTranscript(st.Transcript), agentturn.WithPending(st.Pending))
			if _, err := a.Resume(ctx, tc.refuse); err == nil {
				t.Fatal("the refusal was written after the process died")
			}
			detach()
			store.revive(nil)
			rec, _, err = Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}

			detach = rec.Attach(stale)
			_, err = stale.Resume(ctx, agentturn.Approve("c1"))
			detach()
			if !errors.Is(err, agentsession.ErrCallRejected) {
				t.Errorf("Resume = %v, want %v", err, agentsession.ErrCallRejected)
			}
			if ran != 0 {
				t.Errorf("the refused call's tool ran %d times", ran)
			}

			// The record is still one a process can go on from.
			rec, s, err = Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			opts, err := AgentOptions(s)
			if err != nil {
				t.Fatal(err)
			}
			b := agentturn.New(cfg, opts...)
			defer rec.Attach(b)()
			answers, err := ReplayAnswers(ctx, s, cfg.Tools)
			if err != nil {
				t.Fatal(err)
			}
			end, err := b.Resume(ctx, answers...)
			if err != nil || len(end.Pending) != 0 {
				t.Fatalf("going on: end %+v, err %v", end, err)
			}
			if ran != 0 {
				t.Errorf("the refused call's tool ran %d times", ran)
			}
			if s, err = store.Open(ctx, s.ID()); err != nil {
				t.Fatal(err)
			}
			verifyAll(t, s)
		})
	}
}
