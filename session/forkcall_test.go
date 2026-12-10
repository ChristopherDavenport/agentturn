package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
)

// reasonedCalls is a parent's model: a first response of a reasoning
// item, a commentary message and n parallel task calls, and once the
// outputs are in, an answer.
type reasonedCalls struct {
	n      int
	mu     sync.Mutex
	inputs [][]string
}

func kinds(items []openresponses.Item) []string {
	var out []string
	for _, it := range items {
		switch v := it.(type) {
		case *openresponses.Message:
			out = append(out, string(v.Role)+":"+v.Text())
		case *openresponses.ReasoningItem:
			out = append(out, "reasoning")
		case *openresponses.FunctionCall:
			out = append(out, "call:"+v.CallID)
		case *openresponses.FunctionCallOutput:
			out = append(out, "output:"+v.CallID)
		default:
			out = append(out, fmt.Sprintf("%T", it))
		}
	}
	return out
}

func (m *reasonedCalls) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.mu.Lock()
	m.inputs = append(m.inputs, kinds(req.Input))
	m.mu.Unlock()
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	em.Response().Usage = &openresponses.Usage{InputTokens: 100 * len(req.Input), OutputTokens: 1}
	answer := func(text string) error {
		msg, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		if err := msg.Text(text); err != nil {
			return err
		}
		if err := msg.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	last := req.Input[len(req.Input)-1]
	if _, ok := last.(*openresponses.FunctionCallOutput); ok {
		return answer("done")
	}
	if msg, ok := last.(*openresponses.Message); ok && strings.HasPrefix(msg.Text(), "brief") {
		return answer("child answer to " + msg.Text())
	}
	if msg, ok := last.(*openresponses.Message); ok && msg.Text() == "hello" {
		return answer("hi")
	}
	rs, err := em.Reasoning()
	if err != nil {
		return err
	}
	if err := rs.Summary("thinking about two tasks"); err != nil {
		return err
	}
	rs.EncryptedContent("sealed")
	if err := rs.Close(); err != nil {
		return err
	}
	msg, err := em.Message(openresponses.PhaseCommentary)
	if err != nil {
		return err
	}
	if err := msg.Text("I will start two tasks."); err != nil {
		return err
	}
	if err := msg.Close(); err != nil {
		return err
	}
	for i := 0; i < m.n; i++ {
		call, err := em.FunctionCall("", "task")
		if err != nil {
			return err
		}
		if err := call.Arguments(fmt.Sprintf(`{"input":"brief %d"}`, i)); err != nil {
			return err
		}
		if err := call.Close(); err != nil {
			return err
		}
	}
	return em.Complete()
}

func pathTypes(s *agentsession.Session) string {
	var parts []string
	for _, e := range s.Path(s.Leaf()) {
		p := e.EntryType()
		if it, ok := e.(*agentsession.ItemEntry); ok {
			p += "(" + strings.Join(kinds([]openresponses.Item{it.Item}), "") + ")"
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, "\n  ")
}

// lookedUp is a child's model: it calls lookup once, then answers.
type lookedUp struct {
	mu     sync.Mutex
	inputs [][]string
}

func (m *lookedUp) seen() [][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]string(nil), m.inputs...)
}

func (m *lookedUp) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.mu.Lock()
	m.inputs = append(m.inputs, kinds(req.Input))
	m.mu.Unlock()
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	em.Response().Usage = &openresponses.Usage{InputTokens: 100 * len(req.Input), OutputTokens: 1}
	if _, ok := req.Input[len(req.Input)-1].(*openresponses.FunctionCallOutput); ok {
		msg, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		if err := msg.Text("child done"); err != nil {
			return err
		}
		if err := msg.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	call, err := em.FunctionCall("", "lookup")
	if err != nil {
		return err
	}
	if err := call.Arguments(`{"text":"x"}`); err != nil {
		return err
	}
	if err := call.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func resolver(store agentsession.Store) func(string) (*agentsession.Session, error) {
	return func(id string) (*agentsession.Session, error) {
		got, err := store.Open(context.Background(), id)
		if errors.Is(err, agentsession.ErrNoSession) {
			return nil, nil
		}
		return got, err
	}
}

func forkingTask(rec *Recorder, model openresponses.Streamer, tools ...agenttool.Tool) agenttool.Tool {
	cfg := agentturn.Config{Name: "task", Description: "a task", Model: model, ModelName: "m", Tools: tools}
	return agent.New(cfg, agent.WithObserver(rec.Observe), agent.WithRunContext(rec.ChildContext),
		agent.WithRecord(rec.ChildRecord), agent.WithFork(rec.ForkCall))
}

// describe logs what a session's tree looks like to a reader.
func describe(t *testing.T, store agentsession.Store, s *agentsession.Session) {
	t.Helper()
	t.Logf("parent %s path:\n  %s", s.ID(), pathTypes(s))
	for _, l := range links(s) {
		t.Logf("link rel=%s session=%s call_id=%q spawn_id=%q base=%s", l.Rel, l.Session, l.CallID, l.SpawnID, l.Unknown[ForkBaseMember])
		cs, err := store.Open(context.Background(), l.Session)
		if err != nil {
			t.Logf("  child not held: %v", err)
			continue
		}
		h := cs.Header()
		t.Logf("  child header: parent=%s spawned_by=%q base=%s; own: %s", h.ParentSession, h.SpawnedBy, h.Base, ownTypes(cs))
	}
	children, unread := agentsession.DelegatedWork(s.Path(s.Leaf()), resolver(store))
	in := func(calls []agentsession.ModelCall) (n, tokens int) {
		for _, c := range calls {
			if c.Usage != nil {
				tokens += c.Usage.InputTokens
			}
		}
		return len(calls), tokens
	}
	n, tok := in(agentsession.ModelCalls(s.Path(s.Leaf())))
	t.Logf("cost: the parent's own path: %d model calls, %d input tokens", n, tok)
	for _, c := range children {
		n, tok := in(c.Calls)
		t.Logf("delegated: session=%s leaves=%+v: %d model calls, %d input tokens", c.Session, c.Leaves, n, tok)
	}
	for _, u := range unread {
		t.Logf("unread: %s: %v", u.Session, u.Err)
	}
}

// TestForkCallForksBeforeTheResponse pins ForkCall through tools/agent:
// two parallel task calls of one response that also holds reasoning
// and a message, each child a fork before that response.
func TestForkCallForksBeforeTheResponse(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	lookup := agenttool.New("lookup", "", func(context.Context, echoArgs) (string, error) { return "FOUND", nil })
	childModel := &lookedUp{}
	a := agentturn.New(agentturn.Config{Model: &reasonedCalls{n: 2}, ModelName: "m", Tools: []agenttool.Tool{forkingTask(rec, childModel, lookup)}})
	defer rec.Attach(a)()
	end, err := a.Prompt(ctx, openresponses.UserText("go"))
	if err != nil {
		t.Fatal(err)
	}
	if text, _ := end.Answer(); text != "done" {
		t.Errorf("the parent answered %q", text)
	}
	describe(t, store, s)
	made := callIDs(a.State().Transcript)
	if len(made) != 2 {
		t.Fatalf("the parent made %d calls", len(made))
	}
	for i, in := range childModel.seen() {
		t.Logf("child request %d: %v", i, in)
		if in[0] != "user:go" || !strings.HasPrefix(in[1], "user:brief") {
			t.Errorf("child request %d = %v, want it to open with the parent's input and the brief", i, in)
		}
		for _, k := range in {
			if k == "reasoning" || strings.HasPrefix(k, "assistant:I will") || strings.HasPrefix(k, "call:"+made[0]) || strings.HasPrefix(k, "call:"+made[1]) {
				t.Errorf("child request %d holds %q of the response that made its call", i, k)
			}
		}
	}
	base := ""
	for _, id := range made {
		cs, err := store.Open(ctx, agentsession.SubsessionID(s.ID(), id))
		if err != nil {
			t.Fatalf("the child of %s: %v", id, err)
		}
		h := cs.Header()
		if h.SpawnedBy != id || h.ParentSession != s.ID() || h.Base == "" {
			t.Errorf("child header %+v", h)
		}
		if base != "" && h.Base != base {
			t.Errorf("the children's bases differ: %s and %s", base, h.Base)
		}
		base = h.Base
		if n := verifyAll(t, cs); n != 2 {
			t.Errorf("the child verifies %d responses, want its two", n)
		}
	}
	if l := links(s); len(l) != 2 {
		t.Errorf("the parent holds %d links, want one a call", len(l))
	}
	verifyAll(t, s)
	if err := s.VerifyLinks(resolver(store)); err != nil {
		t.Errorf("verify links: %v", err)
	}
}

// TestASecondAttemptOfAForkIsAnotherSession: a
// second Execute under one call ID, the first cut off or complete, is
// a second fork at the same base, with a link of its own.
func TestASecondAttemptOfAForkIsAnotherSession(t *testing.T) {
	for _, cut := range []bool{true, false} {
		name := "both complete"
		if cut {
			name = "the first cut off"
		}
		t.Run(name, func(t *testing.T) {
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(context.Background(), store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			first, cancel := context.WithCancel(context.Background())
			defer cancel()
			cutNow := cut
			lookup := agenttool.New("lookup", "", func(ctx context.Context, _ echoArgs) (string, error) {
				if cutNow {
					cancel()
					<-ctx.Done()
					return "", ctx.Err()
				}
				return "FOUND", nil
			})
			childModel := &lookedUp{}
			task := forkingTask(rec, childModel, lookup)
			a := agentturn.New(agentturn.Config{Model: &reasonedCalls{n: 1}, ModelName: "m", Tools: []agenttool.Tool{task}})
			defer rec.Attach(a)()
			end, err := a.Prompt(first, openresponses.UserText("go"))
			cutNow = false
			if err != nil || cut != (end.Reason == agentturn.ReasonAborted) {
				t.Fatalf("first run: %v, ended %s, want cut %v", err, end.Reason, cut)
			}
			made := callIDs(a.State().Transcript)
			if len(made) != 1 {
				t.Fatalf("the parent made %d calls", len(made))
			}
			call := agenttool.Call{ID: made[0], Args: json.RawMessage(`{"input":"brief 0"}`)}
			before := len(childModel.seen())

			// The call run again, as Agent.Resume runs a call that
			// was cut off.
			if _, err := task.Execute(context.Background(), call); err != nil {
				t.Fatalf("second execute: %v", err)
			}
			describe(t, store, s)
			again := childModel.seen()[before:]
			if len(again) != 2 || len(again[0]) != 2 || again[0][0] != "user:go" || again[0][1] != "user:brief 0" {
				t.Errorf("the second attempt's requests = %v, want the prefix and the brief, nothing of the first attempt", again)
			}
			var bases []string
			for n := 0; n < 2; n++ {
				cs, err := store.Open(context.Background(), agentsession.SubsessionAttemptID(s.ID(), call.ID, n))
				if err != nil {
					t.Fatalf("attempt %d: %v", n, err)
				}
				bases = append(bases, cs.Header().Base)
				if cs.Header().SpawnedBy != call.ID {
					t.Errorf("attempt %d is spawned by %q", n, cs.Header().SpawnedBy)
				}
				if r := roots(cs); r != 1 {
					t.Errorf("attempt %d has %d roots", n, r)
				}
				want := 2
				if cut && n == 0 {
					want = 1
				}
				if got := verifyAll(t, cs); got != want {
					t.Errorf("attempt %d verifies %d responses, want %d", n, got, want)
				}
			}
			if bases[0] == "" || bases[0] != bases[1] {
				t.Errorf("the attempts' bases are %q", bases)
			}
			if _, err := store.Open(context.Background(), agentsession.SubsessionAttemptID(s.ID(), call.ID, 2)); !errors.Is(err, agentsession.ErrNoSession) {
				t.Errorf("a third attempt's session: %v", err)
			}
			if l := links(s); len(l) != 2 || l[0].CallID != call.ID || l[1].CallID != call.ID || l[0].Session == l[1].Session {
				t.Errorf("links = %+v, want one an attempt, both by the call", l)
			}
			verifyAll(t, s)
			if err := s.VerifyLinks(resolver(store)); err != nil {
				t.Errorf("verify links: %v", err)
			}
		})
	}
}

// TestAForkedCallsChildIsRestoredAfterARestart: the process stops with the child's work on the record, and the
// call run again under its dispatch's key restores the child from its
// own session, the prefix with it, in the session it was.
func TestAForkedCallsChildIsRestoredAfterARestart(t *testing.T) {
	for _, tc := range []struct {
		name string
		// inside stops the process inside the child's tool; otherwise
		// it stops once the child has answered.
		inside bool
	}{
		{name: "stopped inside the child's tool", inside: true},
		{name: "stopped once the child answered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := &cutStore{Store: agentsession.NewMemoryStore()}
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			lookups := 0
			var mu sync.Mutex
			lookup := agenttool.New("lookup", "", func(context.Context, echoArgs) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				lookups++
				if tc.inside {
					store.cut.Store(true)
				}
				return "FOUND", nil
			})
			childModel := &lookedUp{}
			parentCfg := agentturn.Config{Model: &reasonedCalls{n: 1}, ModelName: "m", Tools: []agenttool.Tool{forkingTask(rec, childModel, lookup)},
				AfterToolCall: func(context.Context, agentturn.ToolResultInfo) (*agentturn.ToolOverride, error) {
					store.cut.Store(true)
					return nil, nil
				}}
			a := agentturn.New(parentCfg)
			unsub := rec.Attach(a)
			_, _ = a.Prompt(ctx, openresponses.UserText("go"))
			unsub()
			store.cut.Store(false)
			made := callIDs(a.State().Transcript)
			if len(made) != 1 || lookups != 1 {
				t.Fatalf("before the stop the parent made %d calls and lookup ran %d times", len(made), lookups)
			}
			before := len(childModel.seen())

			rec, s, err = Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			tc.inside = false
			parentCfg.Tools, parentCfg.AfterToolCall = []agenttool.Tool{forkingTask(rec, childModel, lookup)}, nil
			answers, err := ReplayAnswers(ctx, s, parentCfg.Tools)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("answers: %+v", answers)
			opts, err := AgentOptions(s)
			if err != nil {
				t.Fatal(err)
			}
			b := agentturn.New(parentCfg, opts...)
			defer rec.Attach(b)()
			end, err := b.Resume(ctx, answers...)
			if err != nil {
				t.Fatal(err)
			}
			text, _ := end.Answer()
			t.Logf("resume ended %s answering %q; lookup ran %d times", end.Reason, text, lookups)
			describe(t, store, s)
			for i, in := range childModel.seen()[before:] {
				t.Logf("child request %d after the restart: %v", i, in)
				if in[0] != "user:go" || in[1] != "user:brief 0" {
					t.Errorf("the restored child's request = %v, want it to open with the prefix and the brief", in)
				}
			}
			cs, err := store.Open(ctx, agentsession.SubsessionAttemptID(s.ID(), made[0], 0))
			if err != nil {
				t.Fatal(err)
			}
			if r := roots(cs); r != 1 {
				t.Errorf("the child has %d roots", r)
			}
			verifyAll(t, cs)
			if _, err := store.Open(ctx, agentsession.SubsessionAttemptID(s.ID(), made[0], 1)); !errors.Is(err, agentsession.ErrNoSession) {
				t.Errorf("a restart made a second attempt's session: %v", err)
			}
			// One link a dispatch, as a child that is no fork has: the
			// first by ForkCall, the second by the dispatch that ran
			// the call again, both naming the one session.
			if l := links(s); len(l) != 2 || l[0].Session != l[1].Session {
				t.Errorf("links = %+v, want one a dispatch, naming one session", l)
			}
			verifyAll(t, s)
			if err := s.VerifyLinks(resolver(store)); err != nil {
				t.Errorf("verify links: %v", err)
			}
		})
	}
}

// TestACutOffForkRunAgainIsRestoredNotRetried says when a second
// attempt happens at all: a call cut off and run again by Agent.Resume
// carries its dispatch's key, so WithRecord restores the child the
// first Execute forked and it goes on in that session. A second
// attempt's session is made only when nothing restores: no record
// loader, a detached call, a call ID the model used again.
func TestACutOffForkRunAgainIsRestoredNotRetried(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	cutNow := true
	lookup := agenttool.New("lookup", "", func(ctx context.Context, _ echoArgs) (string, error) {
		if cutNow {
			cancel()
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "FOUND", nil
	})
	childModel := &lookedUp{}
	parentCfg := agentturn.Config{Model: &reasonedCalls{n: 1}, ModelName: "m", Tools: []agenttool.Tool{forkingTask(rec, childModel, lookup)}}
	a := agentturn.New(parentCfg)
	unsub := rec.Attach(a)
	if end, err := a.Prompt(first, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonAborted {
		t.Fatalf("first run: %v, %v", end, err)
	}
	unsub()
	cutNow = false
	made := callIDs(a.State().Transcript)
	before := len(childModel.seen())

	answers, err := ReplayAnswers(ctx, s, parentCfg.Tools)
	if err != nil {
		t.Fatal(err)
	}
	if len(answers) != 1 || answers[0].Reason != agentturn.RunAgainKeyedReason {
		t.Fatalf("answers = %+v, want the call run again under its key", answers)
	}
	opts, err := AgentOptions(s)
	if err != nil {
		t.Fatal(err)
	}
	b := agentturn.New(parentCfg, opts...)
	defer rec.Attach(b)()
	end, err := b.Resume(ctx, answers...)
	if err != nil {
		t.Fatal(err)
	}
	if text, _ := end.Answer(); end.Reason != agentturn.ReasonDone || text != "done" {
		t.Errorf("resume ended %s answering %q", end.Reason, text)
	}
	describe(t, store, s)
	again := childModel.seen()[before:]
	if len(again) != 1 || len(again[0]) != 4 || again[0][0] != "user:go" || again[0][1] != "user:brief 0" {
		t.Errorf("the child's requests after the resume = %v, want one, going on from its record", again)
	}
	cs, err := store.Open(ctx, agentsession.SubsessionAttemptID(s.ID(), made[0], 0))
	if err != nil {
		t.Fatal(err)
	}
	if r := roots(cs); r != 1 {
		t.Errorf("the child has %d roots", r)
	}
	verifyAll(t, cs)
	if _, err := store.Open(ctx, agentsession.SubsessionAttemptID(s.ID(), made[0], 1)); !errors.Is(err, agentsession.ErrNoSession) {
		t.Errorf("the resume made a second attempt's session: %v", err)
	}
	verifyAll(t, s)
	if err := s.VerifyLinks(resolver(store)); err != nil {
		t.Errorf("verify links: %v", err)
	}
}

// TestEntryBeforeResponse pins the anchor: the entry before the first
// item of the response that made the call, whichever of the response's
// calls is asked for and whatever the response put out ahead of them,
// where EntryBefore keeps what came ahead of the call.
func TestEntryBeforeResponse(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	type none struct {
		Input string `json:"input"`
	}
	task := agenttool.New("task", "", func(context.Context, none) (string, error) { return "ok", nil })
	a := agentturn.New(agentturn.Config{Model: &reasonedCalls{n: 2}, ModelName: "m", Tools: []agenttool.Tool{task}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	made := callIDs(a.State().Transcript)
	if len(made) != 2 {
		t.Fatalf("the parent made %d calls", len(made))
	}
	// The input the response answered: the entry every call of it is
	// anchored at.
	var input string
	for _, e := range s.Path(s.Leaf()) {
		if it, ok := e.(*agentsession.ItemEntry); ok {
			if m, ok := it.Item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser {
				input = it.ID
			}
		}
	}
	for i, id := range made {
		at, ok := EntryBeforeResponse(s, id)
		if !ok || at != input {
			t.Errorf("call %d is anchored at %q (%v), want the input %q", i, at, ok, input)
		}
		if before, _ := EntryBefore(s, id); before == at {
			t.Errorf("call %d: EntryBefore is the anchor too, though the response put reasoning and a message ahead of it", i)
		}
	}
	if at, ok := EntryBeforeResponse(s, "no-such-call"); ok || at != "" {
		t.Errorf("a call the path does not hold is anchored at %q", at)
	}
}

// TestForkCallTakesUpAnAttemptThatNeverRan: a fork whose session a
// stop left with no run of its own is no attempt made, so the call's
// next fork is that session again, and the one after a run is the
// next attempt's.
func TestForkCallTakesUpAnAttemptThatNeverRan(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	type none struct {
		Input string `json:"input"`
	}
	task := agenttool.New("task", "", func(context.Context, none) (string, error) { return "ok", nil })
	a := agentturn.New(agentturn.Config{Model: &reasonedCalls{n: 1}, ModelName: "m", Tools: []agenttool.Tool{task}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	call := agenttool.Call{ID: callIDs(a.State().Transcript)[0], Args: json.RawMessage(`{"input":"brief 0"}`)}
	cfg := agentturn.Config{Name: "task", Model: &lookedUp{}, ModelName: "m"}
	first := agentsession.SubsessionAttemptID(s.ID(), call.ID, 0)
	for i := 0; i < 2; i++ {
		if _, err := rec.ForkCall(ctx, call, cfg); err != nil {
			t.Fatal(err)
		}
		if got := SessionIDFromContext(rec.ChildContext(ctx, call.ID)); got != first {
			t.Fatalf("fork %d of a call whose child never ran is %s, want the first attempt's %s", i, got, first)
		}
	}
	if _, err := store.Open(ctx, agentsession.SubsessionAttemptID(s.ID(), call.ID, 1)); !errors.Is(err, agentsession.ErrNoSession) {
		t.Errorf("a second attempt's session was made: %v", err)
	}
	// The record holds nothing of it to continue.
	keyed := call
	keyed.IdempotencyKey = "run/" + call.ID
	if r, err := rec.ChildRecord(ctx, keyed, cfg); r != nil && err == nil {
		t.Errorf("ChildRecord of a fork that never ran = %+v, want nothing to continue", r)
	}
	if err := s.VerifyLinks(resolver(store)); err != nil {
		t.Errorf("verify links: %v", err)
	}
	if _, err := rec.ForkCall(ctx, agenttool.Call{ID: "no-such-call"}, cfg); !errors.Is(err, ErrNoCall) {
		t.Errorf("ForkCall of a call the path does not hold = %v, want ErrNoCall", err)
	}
}

// TestARestoredSecondAttemptIsFiledInItsOwnSession: the first attempt
// of a call is cut off, the second, made where nothing restored, is
// running when the process stops, and the call run again under its
// dispatch's key restores the second attempt, whose link is the last.
// Its run goes on in the second attempt's session, and the first's is
// left as it was.
func TestARestoredSecondAttemptIsFiledInItsOwnSession(t *testing.T) {
	ctx := context.Background()
	store := &cutStore{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	mode := "cut"
	lookup := agenttool.New("lookup", "", func(ctx context.Context, _ echoArgs) (string, error) {
		switch mode {
		case "cut":
			cancel()
			<-ctx.Done()
			return "", ctx.Err()
		case "die":
			store.cut.Store(true)
		}
		return "FOUND", nil
	})
	childModel := &lookedUp{}
	task := forkingTask(rec, childModel, lookup)
	parentCfg := agentturn.Config{Model: &reasonedCalls{n: 1}, ModelName: "m", Tools: []agenttool.Tool{task}}
	a := agentturn.New(parentCfg)
	unsub := rec.Attach(a)
	if end, err := a.Prompt(first, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonAborted {
		t.Fatalf("first run: %v, %v", end, err)
	}
	unsub()
	made := callIDs(a.State().Transcript)
	ids := []string{agentsession.SubsessionAttemptID(s.ID(), made[0], 0), agentsession.SubsessionAttemptID(s.ID(), made[0], 1)}

	// The second attempt, with no key, so nothing restores: the
	// process stops inside its tool.
	mode = "die"
	_, _ = task.Execute(ctx, agenttool.Call{ID: made[0], Args: json.RawMessage(`{"input":"brief 0"}`)})
	store.cut.Store(false)
	mode = ""
	zero, err := store.Open(ctx, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	before := len(zero.Entries())
	if _, err := store.Open(ctx, ids[1]); err != nil {
		t.Fatalf("the second attempt's session: %v", err)
	}

	rec, s, err = Resume(ctx, store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	parentCfg.Tools = []agenttool.Tool{forkingTask(rec, childModel, lookup)}
	answers, err := ReplayAnswers(ctx, s, parentCfg.Tools)
	if err != nil {
		t.Fatal(err)
	}
	if len(answers) != 1 || answers[0].Reason != agentturn.RunAgainKeyedReason {
		t.Fatalf("answers = %+v, want the call run again under its key", answers)
	}
	opts, err := AgentOptions(s)
	if err != nil {
		t.Fatal(err)
	}
	b := agentturn.New(parentCfg, opts...)
	defer rec.Attach(b)()
	end, err := b.Resume(ctx, answers...)
	if err != nil {
		t.Fatal(err)
	}
	if text, _ := end.Answer(); end.Reason != agentturn.ReasonDone || text != "done" {
		t.Errorf("resume ended %s answering %q", end.Reason, text)
	}
	if zero, err = store.Open(ctx, ids[0]); err != nil {
		t.Fatal(err)
	}
	if got := len(zero.Entries()); got != before {
		t.Errorf("the first attempt's session grew from %d to %d entries: the restored run was filed in it", before, got)
	}
	one, err := store.Open(ctx, ids[1])
	if err != nil {
		t.Fatal(err)
	}
	starts := 0
	for _, e := range OwnPath(one) {
		if run, ok := e.(*agentsession.RunEntry); ok && run.IsStart() {
			starts++
		}
	}
	if starts != 2 || roots(one) != 1 {
		t.Errorf("the second attempt holds %d runs of its own and %d roots, want the cut run and the one that went on: %s", starts, roots(one), ownTypes(one))
	}
	verifyAll(t, one)
	verifyAll(t, zero)
	if _, err := store.Open(ctx, agentsession.SubsessionAttemptID(s.ID(), made[0], 2)); !errors.Is(err, agentsession.ErrNoSession) {
		t.Errorf("the restart made a third attempt's session: %v", err)
	}
	verifyAll(t, s)
	if err := s.VerifyLinks(resolver(store)); err != nil {
		t.Errorf("verify links: %v", err)
	}
}

// TestAForksPrefixIsCountedOnce: a fork's prefix holds its parent's
// model calls, and a reader adding the parent's path and its delegated
// work counts each once (RFC 0001, link, since 0.24).
func TestAForksPrefixIsCountedOnce(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	lookup := agenttool.New("lookup", "", func(context.Context, echoArgs) (string, error) { return "FOUND", nil })
	a := agentturn.New(agentturn.Config{Model: &reasonedCalls{n: 2}, ModelName: "m", Tools: []agenttool.Tool{forkingTask(rec, &lookedUp{}, lookup)}})
	defer rec.Attach(a)()
	for _, text := range []string{"hello", "go"} {
		if _, err := a.Prompt(ctx, openresponses.UserText(text)); err != nil {
			t.Fatal(err)
		}
	}
	own := map[string]bool{}
	for _, c := range agentsession.ModelCalls(s.Path(s.Leaf())) {
		own[c.Entry.Base().ID] = true
	}
	children, unread := agentsession.DelegatedWork(s.Path(s.Leaf()), resolver(store))
	if len(children) != 2 || len(unread) != 0 {
		t.Fatalf("children %+v, unread %+v", children, unread)
	}
	for _, c := range children {
		if len(c.Calls) != 2 {
			t.Errorf("child %s is counted for %d model calls, want its own two", c.Session, len(c.Calls))
		}
		for _, call := range c.Calls {
			if own[call.Entry.Base().ID] {
				t.Errorf("child %s is counted for the parent's call %s", c.Session, call.Entry.Base().ID)
			}
		}
	}
}
