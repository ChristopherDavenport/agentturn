package session

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// callsOnce calls upper by each of calls at its first request and answers
// every later one. It does not count the outputs in the request, as
// cutModel does, since a filter may keep them from it.
type callsOnce struct {
	calls []string
	asked bool
}

func (m *callsOnce) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	steps := []string{"answer"}
	if !m.asked {
		steps, m.asked = m.calls, true
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	for _, step := range steps {
		if err := emitStep(em, step); err != nil {
			return err
		}
	}
	return em.Complete()
}

// dropping is a filter that keeps items of the given types from the model.
func dropping(types ...string) func(agentturn.Transcript) agentturn.Transcript {
	return func(t agentturn.Transcript) agentturn.Transcript {
		var out agentturn.Transcript
		for _, item := range t {
			if !slices.Contains(types, item.ItemType()) {
				out = append(out, item)
			}
		}
		return out
	}
}

// droppingCall keeps one call and its output from the model.
func droppingCall(id string) func(agentturn.Transcript) agentturn.Transcript {
	return func(t agentturn.Transcript) agentturn.Transcript {
		var out agentturn.Transcript
		for _, item := range t {
			switch v := item.(type) {
			case *openresponses.FunctionCall:
				if v.CallID == id {
					continue
				}
			case *openresponses.FunctionCallOutput:
				if v.CallID == id {
					continue
				}
			}
			out = append(out, item)
		}
		return out
	}
}

func pendingLines(pending []agentturn.PendingCall) []string {
	var out []string
	for _, p := range pending {
		out = append(out, p.Call.CallID+" "+string(p.Reason))
	}
	return out
}

// TestASessionWithKeptCallsGoesOn: whatever a filter keeps from the model,
// a run of tool calls cut at any write leaves a session whose pending
// calls read the same from the record as in the agent seeded with it, and
// which can be answered and prompted again. A call kept from the model has
// no dispatch and no decision on the record, so it is answered that its
// outcome is unknown and never run again, one its tool says is safe to
// replay, or that waited for a person, included.
func TestASessionWithKeptCallsGoesOn(t *testing.T) {
	call, output := openresponses.ItemTypeFunctionCall, openresponses.ItemTypeFunctionCallOutput
	deferGate := func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		return &agentturn.ToolDecision{Action: agentturn.Defer}, nil
	}
	// The first call is allowed with a note, which waits on the second.
	noteThenDefer := func(_ context.Context, in agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		if in.Call.CallID == "c1" {
			return &agentturn.ToolDecision{Note: "remember"}, nil
		}
		return &agentturn.ToolDecision{Action: agentturn.Defer}, nil
	}
	both := dropping(call, output)
	for _, tc := range []struct {
		name   string
		filter func(agentturn.Transcript) agentturn.Transcript
		calls  []string
		hook   func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error)
		kept   []string // the calls the filter keeps from the model
	}{
		{name: "calls and outputs", filter: both, calls: []string{"c1"}, kept: []string{"c1"}},
		{name: "two calls", filter: both, calls: []string{"c1", "c2"}, kept: []string{"c1", "c2"}},
		{name: "held for a person", filter: both, calls: []string{"c1"}, hook: deferGate, kept: []string{"c1"}},
		{name: "a note waiting on a held call", filter: both, calls: []string{"c1", "c2"}, hook: noteThenDefer, kept: []string{"c1", "c2"}},
		{name: "calls alone", filter: dropping(call), calls: []string{"c1", "c2"}, kept: []string{"c1", "c2"}},
		{name: "outputs alone", filter: dropping(output), calls: []string{"c1", "c2"}},
		{name: "the first call of two", filter: droppingCall("c1"), calls: []string{"c1", "c2"}, kept: []string{"c1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			// The nth write is the first the process does not make; past
			// the last one nothing dies.
			for n, died := 1, true; died; n++ {
				left := n
				store := &deadStore{Store: agentsession.NewMemoryStore(), die: func(string, agentsession.Entry) bool { left--; return left == 0 }}
				rec, s, err := Start(ctx, store, agentsession.Header{Records: agentsession.AllRecords})
				if err != nil {
					t.Fatal(err)
				}
				var mu sync.Mutex // the calls of a batch run at once
				runs := map[string]int{}
				safe := agenttool.NewFunc("upper", "upper", []byte(`{"type":"object"}`), func(_ context.Context, c agenttool.Call) (agenttool.Result, error) {
					mu.Lock()
					defer mu.Unlock()
					runs[c.ID]++
					return agenttool.Text("A"), nil
				}, agenttool.WithReplay(func(context.Context, json.RawMessage) agenttool.Replay { return agenttool.ReplaySafe }))
				cfg := agentturn.Config{Model: &callsOnce{calls: tc.calls}, ModelName: "m", Tools: []agenttool.Tool{safe}, Filter: tc.filter, BeforeToolCall: tc.hook}
				a := agentturn.New(cfg)
				detach := rec.Attach(a)
				_, _ = a.Prompt(ctx, openresponses.UserText("go"))
				detach()
				died = store.dead
				store.revive(nil)

				at := fmt.Sprintf("dead at write %d (died %t)", n, died)
				rec, s, err = Resume(ctx, store, s.ID())
				if err != nil {
					t.Fatalf("%s: resume: %v", at, err)
				}
				opts, err := AgentOptions(s, rec.ReadOptions()...)
				if err != nil {
					t.Fatalf("%s: %v", at, err)
				}
				// The next process's model calls nothing more.
				cfg.Model = &callsOnce{asked: true}
				b := agentturn.New(cfg, opts...)
				rec.Attach(b)
				seeded := b.State().Pending
				read, err := Pending(s, rec.ReadOptions()...)
				if err != nil {
					t.Fatalf("%s: %v", at, err)
				}
				if got, want := pendingLines(read), pendingLines(seeded); !slices.Equal(got, want) {
					t.Fatalf("%s: Pending = %q, the agent holds %q", at, got, want)
				}
				answers, err := ReplayAnswers(ctx, s, cfg.Tools, rec.ReadOptions()...)
				if err != nil {
					t.Fatalf("%s: %v", at, err)
				}
				// A held call that is not kept is the caller's to answer;
				// none is held here but a kept one.
				if len(answers) != len(seeded) {
					t.Fatalf("%s: %d answer(s) for %q", at, len(answers), pendingLines(seeded))
				}
				for i, ans := range answers {
					id := seeded[i].Call.CallID
					if !slices.Contains(tc.kept, id) {
						continue
					}
					want := agentturn.OutcomeUnknown(id).Output
					if ans.Output == nil || ans.Output.Output.Text != want.Output.Text || ans.Reason != "not run again: kept from the model" {
						t.Fatalf("%s: answer = %+v (reason %q), want the outcome unknown", at, ans.Output, ans.Reason)
					}
				}
				owed, err := OwedNotes(s, rec.ReadOptions()...)
				if err != nil {
					t.Fatalf("%s: %v", at, err)
				}
				if len(seeded) > 0 && len(owed) > 0 {
					t.Fatalf("%s: %d note(s) owed past the pending calls %q", at, len(owed), pendingLines(seeded))
				}
				before := maps.Clone(runs)
				if len(answers) > 0 {
					if _, err := b.Resume(ctx, answers...); err != nil {
						t.Fatalf("%s: answering %q: %v", at, pendingLines(seeded), err)
					}
				}
				for _, id := range tc.kept {
					if runs[id] != before[id] {
						t.Fatalf("%s: the kept call %s ran again", at, id)
					}
				}
				if _, err := b.Prompt(ctx, openresponses.UserText("again")); err != nil {
					t.Fatalf("%s: prompt: %v", at, err)
				}

				// The next process reads nothing left.
				rec, s, err = Resume(ctx, store, s.ID())
				if err != nil {
					t.Fatalf("%s: second resume: %v", at, err)
				}
				read, err = Pending(s, rec.ReadOptions()...)
				if err != nil {
					t.Fatalf("%s: %v", at, err)
				}
				if len(read) != 0 {
					t.Fatalf("%s: still pending after it was answered: %q", at, pendingLines(read))
				}
				if tc.name == "a note waiting on a held call" && !died {
					items, err := Transcript(s)
					if err != nil {
						t.Fatal(err)
					}
					said := 0
					for _, item := range items {
						if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleDeveloper {
							said++
						}
					}
					if said != 1 {
						t.Fatalf("%s: the note was said %d time(s)", at, said)
					}
				}
			}
		})
	}
}
