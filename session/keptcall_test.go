package session

import (
	"context"
	"encoding/json"
	"errors"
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

// keptTurn answers its first request by how: a call of upper by the ID c1
// in a response that completes, fails or stops short, or else an answer.
type keptTurn struct{ how string }

func (m *keptTurn) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	how := m.how
	m.how = ""
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	step := "c1"
	if how == "" {
		step = "answer"
	}
	if err := emitStep(em, step); err != nil {
		return err
	}
	switch how {
	case "failed":
		return errors.New("the stream broke")
	case "incomplete":
		return em.Incomplete(openresponses.IncompleteReason("max_output_tokens"))
	}
	return em.Complete()
}

// atOutput dies at the write of a call's output, while armed.
func atOutput(armed *bool) func(string, agentsession.Entry) bool {
	return func(_ string, e agentsession.Entry) bool {
		item := itemAt(e)
		if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == openresponses.ItemTypeFunctionCallOutput {
			return *armed
		}
		return *armed && item != nil && item.ItemType() == openresponses.ItemTypeFunctionCallOutput
	}
}

// entryOf returns the ID of the first entry on the path that is accepts.
func entryOf(t *testing.T, s *agentsession.Session, is func(agentsession.Entry) bool) string {
	t.Helper()
	for _, e := range s.Path(s.Leaf()) {
		if is(e) {
			return e.Base().ID
		}
	}
	t.Fatal("no such entry on the path")
	return ""
}

// goesOn seeds an agent from s and holds it to what the record reads as
// pending, the calls want, which it answers and is then prompted.
func goesOn(t *testing.T, rec *Recorder, s *agentsession.Session, cfg agentturn.Config, want []string) {
	t.Helper()
	ctx := context.Background()
	opts, err := AgentOptions(s, rec.ReadOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Model = &keptTurn{}
	a := agentturn.New(cfg, opts...)
	rec.Attach(a)
	read, err := Pending(s, rec.ReadOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	if got := pendingLines(a.State().Pending); !slices.Equal(got, want) {
		t.Fatalf("the agent holds %q, want %q", got, want)
	}
	if got := pendingLines(read); !slices.Equal(got, want) {
		t.Fatalf("Pending = %q, want %q", got, want)
	}
	answers, err := ReplayAnswers(ctx, s, cfg.Tools, rec.ReadOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	if len(answers) != len(want) {
		t.Fatalf("%d answer(s) for %q", len(answers), want)
	}
	if len(answers) > 0 {
		if _, err := a.Resume(ctx, answers...); err != nil {
			t.Fatalf("resume: %v", err)
		}
	}
	if _, err := a.Prompt(ctx, openresponses.UserText("again")); err != nil {
		t.Fatalf("prompt: %v", err)
	}
}

// TestAKeptCallReadsAsTheTranscriptHoldsIt: a kept call with no output is
// pending where the agent's transcript holds it, in a fork's prefix and
// after a rewind too, and not where a compaction folded it away or the
// path ends before it.
func TestAKeptCallReadsAsTheTranscriptHoldsIt(t *testing.T) {
	isCall := func(e agentsession.Entry) bool {
		item := itemAt(e)
		return item != nil && item.ItemType() == openresponses.ItemTypeFunctionCall
	}
	isUser := func(e agentsession.Entry) bool {
		item := itemAt(e)
		return item != nil && item.ItemType() == openresponses.ItemTypeMessage
	}
	isResponse := func(e agentsession.Entry) bool { _, ok := e.(*agentsession.ResponseEntry); return ok }
	isEnd := func(e agentsession.Entry) bool {
		r, ok := e.(*agentsession.RunEntry)
		return ok && r.Phase == agentsession.RunEnd
	}
	moves := []struct {
		name string
		at   func(agentsession.Entry) bool
		how  string // compact, fork or rewind
		// pending says the call is pending there: with its response
		// completed or failed, and with it stopped short, which the run
		// answered before it ended.
		pending, short bool
	}{
		{name: "as recorded", pending: true},
		{name: "a compaction folds the call", how: "compact", at: isEnd},
		{name: "a compaction keeps from the call", how: "compact", at: isCall, pending: true},
		{name: "a compaction keeps the turn", how: "compact", at: isUser, pending: true},
		{name: "a fork before the call", how: "fork", at: isUser},
		{name: "a fork at the call", how: "fork", at: isCall, pending: true, short: true},
		{name: "a fork at the response", how: "fork", at: isResponse, pending: true, short: true},
		{name: "a fork at the run's end", how: "fork", at: isEnd, pending: true},
		{name: "a rewind before the call", how: "rewind", at: isUser},
		{name: "a rewind to the call", how: "rewind", at: isCall, pending: true, short: true},
		{name: "a rewind to the response", how: "rewind", at: isResponse, pending: true, short: true},
		{name: "a rewind to the run's end", how: "rewind", at: isEnd, pending: true},
	}
	for _, how := range []string{"completed", "failed", "incomplete"} {
		for _, move := range moves {
			t.Run(how+"/"+move.name, func(t *testing.T) {
				ctx := context.Background()
				// A completed response's call is left with no output by a
				// process that stops as it writes it.
				armed := how == "completed"
				store := &deadStore{Store: agentsession.NewMemoryStore(), die: atOutput(&armed)}
				rec, s, err := Start(ctx, store, agentsession.Header{Records: agentsession.AllRecords})
				if err != nil {
					t.Fatal(err)
				}
				cfg := agentturn.Config{Model: &keptTurn{how: how}, ModelName: "m", Tools: []agenttool.Tool{upper}, Filter: dropping(openresponses.ItemTypeFunctionCall, openresponses.ItemTypeFunctionCallOutput)}
				a := agentturn.New(cfg)
				detach := rec.Attach(a)
				_, _ = a.Prompt(ctx, openresponses.UserText("go"))
				detach()
				store.revive(nil)
				id := s.ID()
				if rec, s, err = Resume(ctx, store, id); err != nil {
					t.Fatal(err)
				}
				switch move.how {
				case "compact":
					if _, err := store.Append(ctx, id, &agentsession.CompactionEntry{FirstKept: entryOf(t, s, move.at), Summary: openresponses.UserText("summary")}); err != nil {
						t.Fatal(err)
					}
					rec, s, err = Resume(ctx, store, id)
				case "fork":
					var fork *agentsession.Session
					_, fork, err = Start(ctx, store, agentsession.Header{Base: entryOf(t, s, move.at), ParentSession: id, Records: agentsession.AllRecords})
					if err == nil {
						rec, s, err = Resume(ctx, store, fork.ID())
					}
				case "rewind":
					err = rec.Rebase(s, entryOf(t, s, move.at))
				}
				if err != nil {
					t.Fatal(err)
				}
				var want []string
				if how != "incomplete" && move.pending || move.short {
					want = []string{"c1 unknown"}
				}
				goesOn(t, rec, s, cfg, want)
			})
		}
	}
}

// TestACallTakingAFoldedKeptCallsID: a compaction folds an answered kept
// call, so nothing reserves its ID, and a later call takes it. The output
// of the first does not answer the second.
func TestACallTakingAFoldedKeptCallsID(t *testing.T) {
	both := dropping(openresponses.ItemTypeFunctionCall, openresponses.ItemTypeFunctionCallOutput)
	for _, tc := range []struct {
		name  string
		later func(agentturn.Transcript) agentturn.Transcript
		want  string
	}{
		{name: "kept too", later: both, want: "c1 unknown"},
		{name: "not kept", later: dropping(), want: "c1 aborted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			armed := false
			store := &deadStore{Store: agentsession.NewMemoryStore(), die: atOutput(&armed)}
			rec, s, err := Start(ctx, store, agentsession.Header{Records: agentsession.AllRecords})
			if err != nil {
				t.Fatal(err)
			}
			cfg := agentturn.Config{Model: &keptTurn{how: "completed"}, ModelName: "m", Tools: []agenttool.Tool{upper}, Filter: both}
			a := agentturn.New(cfg)
			detach := rec.Attach(a)
			if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			detach()
			id := s.ID()
			if _, err := store.Append(ctx, id, &agentsession.CompactionEntry{FirstKept: s.Leaf(), Summary: openresponses.UserText("summary")}); err != nil {
				t.Fatal(err)
			}
			if rec, s, err = Resume(ctx, store, id); err != nil {
				t.Fatal(err)
			}
			opts, err := AgentOptions(s)
			if err != nil {
				t.Fatal(err)
			}
			cfg.Model, cfg.Filter = &keptTurn{how: "completed"}, tc.later
			a = agentturn.New(cfg, opts...)
			detach = rec.Attach(a)
			armed = true
			_, _ = a.Prompt(ctx, openresponses.UserText("more"))
			detach()
			store.revive(nil)
			if rec, s, err = Resume(ctx, store, id); err != nil {
				t.Fatal(err)
			}
			goesOn(t, rec, s, cfg, []string{tc.want})
		})
	}
}
