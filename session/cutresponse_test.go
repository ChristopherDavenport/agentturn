package session

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// cutModel streams turns[n] for the request that holds n call outputs.
// The last turn fails after its steps when fail is set, as a stream cut
// does; every other response completes.
type cutModel struct {
	turns [][]string
	fail  bool
}

func (m cutModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	n := 0
	for _, item := range req.Input {
		if _, ok := item.(*openresponses.FunctionCallOutput); ok {
			n++
		}
	}
	// Past the script the model answers, so a run that goes on ends.
	steps := []string{"answer"}
	if n < len(m.turns) {
		steps = m.turns[n]
	}
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	for _, step := range steps {
		if err := emitStep(em, step); err != nil {
			return err
		}
	}
	if m.fail && n == len(m.turns)-1 {
		return errors.New("the stream broke")
	}
	return em.Complete()
}

// emitStep streams one item: "reasoning", "answer", "open" (a message
// the stream never completes) or a call of upper by the call ID.
func emitStep(em *openresponses.Emitter, step string) error {
	switch step {
	case "reasoning":
		w, err := em.Reasoning()
		if err != nil {
			return err
		}
		return errors.Join(w.Summary("weighing"), w.EndSummary(), w.Close())
	case "answer":
		w, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		return errors.Join(w.Text("the answer"), w.Close())
	case "open":
		_, err := em.Message(openresponses.PhaseFinalAnswer)
		return err
	}
	w, err := em.FunctionCall(step, "upper")
	if err != nil {
		return err
	}
	return errors.Join(w.Arguments(`{"text":"a"}`), w.Close())
}

// deadStore refuses every append from the first one die accepts: the
// process is gone, and nothing more reaches the record.
type deadStore struct {
	agentsession.Store
	die  func(sessionID string, e agentsession.Entry) bool
	dead bool
}

func (s *deadStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	if s.dead = s.dead || s.die != nil && s.die(id, e); s.dead {
		return "", errors.New("the process died")
	}
	return s.Store.Append(ctx, id, e)
}

// revive is the next process over the same record, which dies in turn at
// what die accepts.
func (s *deadStore) revive(die func(string, agentsession.Entry) bool) {
	s.die, s.dead = die, false
}

// atResponse dies at the nth response entry written.
func atResponse(n int) func(string, agentsession.Entry) bool {
	return func(_ string, e agentsession.Entry) bool {
		if _, ok := e.(*agentsession.ResponseEntry); ok {
			n--
		}
		return n == 0
	}
}

func atRunEnd(_ string, e agentsession.Entry) bool {
	r, ok := e.(*agentsession.RunEntry)
	return ok && r.Phase == agentsession.RunEnd
}

// cutRecord is what a cut leaves, read at the end of the cut run.
type cutRecord struct {
	items, pending, kinds []string
	response              *agentsession.ResponseEntry
}

func readCut(t *testing.T, s *agentsession.Session) cutRecord {
	t.Helper()
	var out cutRecord
	items, err := Transcript(s)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		switch v := item.(type) {
		case *openresponses.Message:
			out.items = append(out.items, string(v.Role))
		case *openresponses.FunctionCall:
			out.items = append(out.items, "call "+v.CallID)
		case *openresponses.FunctionCallOutput:
			out.items = append(out.items, "output "+v.CallID)
		default:
			out.items = append(out.items, item.ItemType())
		}
	}
	pending, err := Pending(s)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pending {
		out.pending = append(out.pending, p.Call.CallID+" "+string(p.Reason))
	}
	// The entries from the first item of the cut response on: the last
	// response ID on the path is the cut one's.
	path := s.Path(s.Leaf())
	last := ""
	for _, e := range path {
		if it, ok := e.(*agentsession.ItemEntry); ok && it.ResponseID != "" {
			last = it.ResponseID
		}
	}
	from := slices.IndexFunc(path, func(e agentsession.Entry) bool {
		it, ok := e.(*agentsession.ItemEntry)
		return ok && it.ResponseID == last
	})
	if last == "" || from < 0 {
		t.Fatal("no response item on the path")
	}
	for _, e := range path[from:] {
		switch v := e.(type) {
		case *agentsession.ItemEntry:
			out.kinds = append(out.kinds, "item "+v.Item.ItemType())
		case *agentsession.ResponseEntry:
			if v.ResponseID != last {
				t.Errorf("response entry of %q after the items of %q", v.ResponseID, last)
			}
			out.response = v
			out.kinds = append(out.kinds, "response "+string(v.Status))
		case *agentsession.RunEntry:
			out.kinds = append(out.kinds, "run "+v.Phase+" "+v.Reason)
		case *agentsession.CustomEntry:
			out.kinds = append(out.kinds, "custom "+v.NS)
		default:
			out.kinds = append(out.kinds, e.EntryType())
		}
	}
	if out.response == nil {
		t.Fatalf("no response entry for the cut response: %v", out.kinds)
	}
	return out
}

// TestADeadCutRecordsWhatALiveCutDoes: a response cut by a process that
// died between its items and its entry reads, once resumed, as one cut
// by a stream error while the process lived, but for the request hash,
// which is not known, and the entry that says so.
func TestADeadCutRecordsWhatALiveCutDoes(t *testing.T) {
	secondCall := func(_ string, e agentsession.Entry) bool {
		it, ok := e.(*agentsession.ItemEntry)
		if !ok {
			return false
		}
		c, ok := it.Item.(*openresponses.FunctionCall)
		return ok && c.CallID == "c2"
	}
	for _, tc := range []struct {
		name string
		// live is what the model streams before the stream breaks, dead
		// what it streams and completes as the process dies at die.
		live, dead     [][]string
		die            func() func(string, agentsession.Entry) bool
		child          bool
		items, pending []string
	}{
		{
			name: "after the first of two calls",
			live: [][]string{{"c1"}}, dead: [][]string{{"c1", "c2"}},
			die:     func() func(string, agentsession.Entry) bool { return secondCall },
			items:   []string{"user", "call c1"},
			pending: []string{"c1 undispatched"},
		},
		{
			name: "after both calls",
			live: [][]string{{"c1", "c2"}}, dead: [][]string{{"c1", "c2"}},
			die:     func() func(string, agentsession.Entry) bool { return atResponse(1) },
			items:   []string{"user", "call c1", "call c2"},
			pending: []string{"c1 undispatched", "c2 undispatched"},
		},
		{
			name: "after an answer",
			live: [][]string{{"answer"}}, dead: [][]string{{"answer"}},
			die:   func() func(string, agentsession.Entry) bool { return atResponse(1) },
			items: []string{"user", "assistant"},
		},
		{
			// The loop holds reasoning until a message or a call opens,
			// which is what puts it on a live record.
			name: "after reasoning only",
			live: [][]string{{"reasoning", "open"}}, dead: [][]string{{"reasoning"}},
			die:   func() func(string, agentsession.Entry) bool { return atResponse(1) },
			items: []string{"user", "reasoning"},
		},
		{
			name: "in the second response of a run",
			live: [][]string{{"c1"}, {"answer"}}, dead: [][]string{{"c1"}, {"answer"}},
			die:   func() func(string, agentsession.Entry) bool { return atResponse(2) },
			items: []string{"user", "call c1", "output c1", "assistant"},
		},
		{
			name: "in a child session",
			live: [][]string{{"c1", "c2"}}, dead: [][]string{{"c1", "c2"}},
			child:   true,
			items:   []string{"user", "call c1", "call c2"},
			pending: []string{"c1 undispatched", "c2 undispatched"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var live, dead cutRecord
			var s *agentsession.Session
			if tc.child {
				live, _ = cutChild(t, cutModel{turns: tc.live, fail: true}, false)
				dead, s = cutChild(t, cutModel{turns: tc.dead}, true)
			} else {
				live, _ = cutRoot(t, cutModel{turns: tc.live, fail: true}, nil)
				dead, s = cutRoot(t, cutModel{turns: tc.dead}, tc.die())
			}

			for name, got := range map[string]cutRecord{"live": live, "dead": dead} {
				if !slices.Equal(got.items, tc.items) {
					t.Errorf("%s: items = %v, want %v", name, got.items, tc.items)
				}
				if !slices.Equal(got.pending, tc.pending) {
					t.Errorf("%s: pending = %v, want %v", name, got.pending, tc.pending)
				}
			}
			// The one entry a dead cut has beside a live one's: why it
			// has no hash.
			i := slices.Index(dead.kinds, "custom "+UnhashedNS)
			if i < 0 || i+1 >= len(dead.kinds) || dead.kinds[i+1] != "response failed" {
				t.Fatalf("dead: kinds = %v, want an unhashed entry before the response", dead.kinds)
			}
			if got := slices.Delete(slices.Clone(dead.kinds), i, i+1); !slices.Equal(got, live.kinds) {
				t.Errorf("kinds: dead %v, live %v", got, live.kinds)
			}
			r := dead.response
			if r.RequestHash != "" || r.Usage != nil || r.LatencyMS != 0 || r.Attempts != 0 || r.Model != "" {
				t.Errorf("dead: response = %+v, want nothing said of the lost request", r)
			}
			if r.Error == nil || r.Error.Message != cutResponseReason || r.Error.Type != live.response.Error.Type {
				t.Errorf("dead: error = %+v", r.Error)
			}
			if !strings.HasPrefix(live.response.RequestHash, HashPrefix) {
				t.Errorf("live: hash = %q", live.response.RequestHash)
			}
			failed := 0
			for _, e := range s.Entries() {
				if r, ok := e.(*agentsession.ResponseEntry); ok && r.Status == openresponses.ResponseStatusFailed {
					failed++
				}
			}
			if failed != 1 {
				t.Errorf("failed response entries = %d, want 1", failed)
			}
		})
	}
}

// cutRoot prompts an agent whose record dies at die, or lives when die
// is nil. A dead record is resumed by a process that dies before the
// run's end, by one that finishes, and by a third that has nothing to
// write.
func cutRoot(t *testing.T, m cutModel, die func(string, agentsession.Entry) bool) (cutRecord, *agentsession.Session) {
	t.Helper()
	ctx := context.Background()
	store := &deadStore{Store: agentsession.NewMemoryStore(), die: die}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: m, ModelName: "m", Tools: []agenttool.Tool{upper}})
	detach := rec.Attach(a)
	_, _ = a.Prompt(ctx, openresponses.UserText("go"))
	detach()
	if die == nil {
		return readCut(t, s), s
	}
	store.revive(atRunEnd)
	if _, _, err := Resume(ctx, store, s.ID()); err == nil {
		t.Fatal("the resume that died returned no error")
	}
	store.revive(nil)
	if _, s, err = Resume(ctx, store, s.ID()); err != nil {
		t.Fatal(err)
	}
	n := len(s.Entries())
	if _, s, err = Resume(ctx, store, s.ID()); err != nil {
		t.Fatal(err)
	}
	if len(s.Entries()) != n {
		t.Errorf("a second resume appended %d entries", len(s.Entries())-n)
	}
	verifyAllUnhashed(t, s, 1)
	return readCut(t, s), s
}

// cutChild is cutRoot for the child session of an agent tool's call: the
// child's run is closed by the call run again, through
// [Recorder.ChildRecord].
func cutChild(t *testing.T, m cutModel, die bool) (cutRecord, *agentsession.Session) {
	t.Helper()
	ctx := context.Background()
	store := &deadStore{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	root := s.ID()
	inChild := func(at func(string, agentsession.Entry) bool) func(string, agentsession.Entry) bool {
		return func(id string, e agentsession.Entry) bool { return id != root && at(id, e) }
	}
	if die {
		store.die = inChild(atResponse(1))
	}
	child := func(rec *Recorder) agenttool.Tool {
		cfg := agentturn.Config{Name: "child", Description: "calls", Model: m, ModelName: "m", Tools: []agenttool.Tool{upper}}
		return agent.New(cfg, agent.WithObserver(rec.Observe), agent.WithRunContext(rec.ChildContext), agent.WithRecord(rec.ChildRecord))
	}
	callID := ""
	cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{child(rec)},
		BeforeToolCall: func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			callID = info.Call.CallID
			return nil, nil
		}}
	a := agentturn.New(cfg)
	detach := rec.Attach(a)
	_, _ = a.Prompt(ctx, openresponses.UserText("go"))
	detach()
	childID := agentsession.SubsessionID(root, callID)
	open := func() *agentsession.Session {
		cs, err := store.Open(ctx, childID)
		if err != nil {
			t.Fatal(err)
		}
		return cs
	}
	if !die {
		cs := open()
		return readCut(t, cs), cs
	}
	// The first process to run the call again dies before the child's
	// run end; the second closes it, and dies before the child goes on.
	runStart := func(_ string, e agentsession.Entry) bool {
		r, ok := e.(*agentsession.RunEntry)
		return ok && r.Phase == agentsession.RunStart
	}
	for _, at := range []func(string, agentsession.Entry) bool{atRunEnd, runStart} {
		store.revive(inChild(at))
		rec, s, err := Resume(ctx, store, root)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Tools, cfg.BeforeToolCall = []agenttool.Tool{child(rec)}, nil
		answers, err := ReplayAnswers(ctx, s, cfg.Tools)
		if err != nil {
			t.Fatal(err)
		}
		opts, err := AgentOptions(s)
		if err != nil {
			t.Fatal(err)
		}
		b := agentturn.New(cfg, opts...)
		detach := rec.Attach(b)
		_, _ = b.Resume(ctx, answers...)
		detach()
		if !store.dead {
			t.Fatal("the child's run was not reached")
		}
	}
	cs := open()
	return readCut(t, cs), cs
}
