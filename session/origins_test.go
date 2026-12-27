package session

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

const originURL = "http://in-process.example/a2a"

// originOf is an origin as a claim.
func originClaim(r agentsession.EntryRef) string {
	return fmt.Sprintf(`{"session":%q,"entry":%q}`, r.Session, r.Entry)
}

// claims is a2a-mcp's record with origins, with a relation when it is a
// send's.
func claims(relation string, origins ...string) rawRecord {
	raw := make([]json.RawMessage, len(origins))
	for i, o := range origins {
		raw[i] = json.RawMessage(o)
	}
	data, _ := json.Marshal(reached{URL: originURL, Task: "task-1", Context: "ctx-1", Relation: relation, Origins: raw})
	return rawRecord{a2aReachedNS, string(data)}
}

// spawned runs a child the host starts under ctx, as an agent it made and
// serves is run, and returns the entry of its answer.
func spawned(t *testing.T, ctx context.Context, rec *Recorder, spawnID string) agentsession.EntryRef {
	t.Helper()
	cctx, err := rec.StartChild(ctx, spawnID)
	if err != nil {
		t.Fatal(err)
	}
	child := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Name: spawnID})
	child.Subscribe(func(ctx context.Context, ev agentturn.Event) error { rec.Observe(ctx, ev); return nil })
	if _, err := child.Prompt(cctx, openresponses.UserText("work")); err != nil {
		t.Fatal(err)
	}
	return answerOf(t, rec, SessionIDFromContext(cctx))
}

// answerOf is the entry of the last item the session's model wrote.
func answerOf(t *testing.T, rec *Recorder, id string) agentsession.EntryRef {
	t.Helper()
	s, err := rec.Store().Open(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range slices.Backward(s.Path(s.Leaf())) {
		if ie, ok := e.(*agentsession.ItemEntry); ok && ie.ResponseID != "" {
			return agentsession.EntryRef{Session: id, Entry: ie.ID}
		}
	}
	t.Fatalf("session %s holds no answer", id)
	return agentsession.EntryRef{}
}

// refusedOrigins are the origins of the custom entries that keep the
// claims not verified, with the calls they name.
func refusedOrigins(t *testing.T, s *agentsession.Session) (origins, calls []string) {
	t.Helper()
	for _, c := range customs(s, a2aReachedNS) {
		var r reached
		if err := json.Unmarshal(c.Data, &r); err != nil {
			t.Fatal(err)
		}
		if r.Relation != "" || r.URL != originURL {
			t.Errorf("a refused claim's record is %s", c.Data)
		}
		for _, o := range r.Origins {
			origins, calls = append(origins, string(o)), append(calls, c.CallID)
		}
	}
	return origins, calls
}

func parentsAre(t *testing.T, what string, e agentsession.Entry, want ...agentsession.EntryRef) {
	t.Helper()
	if got := e.Base().Parents; !slices.Equal(got, want) {
		t.Errorf("%s: parents = %+v, want %+v", what, got, want)
	}
}

// TestAnOutputNamesWhereItsWordsWereWritten: the output of a call to an
// agent the host made names the entry of the agent's own session, and what
// cannot be verified is kept beside it as a claim of the call.
func TestAnOutputNamesWhereItsWordsWereWritten(t *testing.T) {
	for _, relation := range []string{"subsession", ""} { // a send, a read
		t.Run("relation "+relation, func(t *testing.T) {
			ctx := context.Background()
			rec, s, err := Start(ctx, agentsession.NewMemoryStore(), agentsession.Header{}, WithCalleeTools("remote"))
			if err != nil {
				t.Fatal(err)
			}
			at := spawned(t, ctx, rec, "made")
			own := agentsession.EntryRef{Session: s.ID(), Entry: s.Leaf()}
			bad := []string{
				originClaim(agentsession.EntryRef{Session: at.Session, Entry: "0123"}),
				originClaim(own),
				originClaim(agentsession.EntryRef{Session: "elsewhere", Entry: at.Entry}),
				fmt.Sprintf(`{"session":%q}`, at.Session),
				fmt.Sprintf(`{"session":%q,"entry":%q,"more":1}`, at.Session, at.Entry),
				`"text"`,
			}
			tool := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(context.Context, agenttool.Call) (agenttool.Result, error) {
				res := agenttool.Text("done")
				res.Details = claims(relation, append([]string{originClaim(at), originClaim(at)}, bad...)...)
				return res, nil
			})
			a := agentturn.New(agentturn.Config{Model: allCalls{}, Tools: []agenttool.Tool{tool}})
			defer rec.Attach(a)()
			if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			call := callsOf(t, s)["remote"]
			parentsAre(t, "output", call.Output, at)
			refused, of := refusedOrigins(t, s)
			if !slices.Equal(refused, bad) || slices.ContainsFunc(of, func(id string) bool { return id != call.ID() }) {
				t.Errorf("claims kept = %q of %q, want %q", refused, of, bad)
			}
			want := 0
			if relation != "" {
				want = 1
			}
			if callees, err := s.Callees(s.Leaf()); err != nil || len(callees) != want {
				t.Errorf("callees = %+v, %v, want %d", callees, err, want)
			}
			verifyAll(t, s)
		})
	}
}

// TestALateOutputNamesWhereItsWordsWereWritten: the record beside a
// task's end names the origin of the late output, and not of the interim
// one.
func TestALateOutputNamesWhereItsWordsWereWritten(t *testing.T) {
	r := newLateRig(t, agentsession.NewMemoryStore(), claims("subsession"))
	at := spawned(t, context.Background(), r.rec, "made")
	r.work.finish(agenttool.TaskCompleted, "42", claims("", originClaim(at)))
	r.settle()
	var seen []string
	for _, e := range r.s.Path(r.s.Leaf()) {
		switch v := e.(type) {
		case *agentsession.QueuedEntry:
			parentsAre(t, "queued", v, at)
		case *agentsession.ItemEntry:
			if _, late := agentsession.LateOf(v.Item); late {
				seen = append(seen, "late")
				parentsAre(t, "late output", v, at)
			} else if _, ok := v.Item.(*openresponses.FunctionCallOutput); ok {
				seen = append(seen, "interim")
				parentsAre(t, "interim output", v)
			}
		}
	}
	if fmt.Sprint(seen) != "[interim late]" {
		t.Errorf("outputs %v in %s", seen, entryTypes(r.s))
	}
	if refused, _ := refusedOrigins(t, r.s); len(refused) != 0 {
		t.Errorf("claims kept = %q", refused)
	}
	verifyAll(t, r.s)
}

// eventTrigger is the trigger of an event a call emitted, with the
// emitter's record on it as the agent puts it there.
func eventTrigger(callID string, r rawRecord) agentturn.Trigger {
	return agentturn.Trigger{Kind: agentturn.TriggerToolEvent, Source: "tool:remote", Ref: callID, Extra: map[string]any{
		"event_id": "e1", eventRecordMember: map[string]any{"ns": r.ns, "data": json.RawMessage(r.data)},
	}}
}

// TestAnEventNamesWhereItsWordsWereWritten: the emitter's record comes on
// the event's trigger, and is no part of the trigger written; the item
// names the origin, whether it is taken at once or owed across a restart.
func TestAnEventNamesWhereItsWordsWereWritten(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart %v", restart), func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			r := newLateRig(t, store, claims("subsession"))
			s, a := r.s, r.a
			at := spawned(t, ctx, r.rec, "made")
			callID := callsOf(t, s)["remote"].ID()
			elsewhere := originClaim(agentsession.EntryRef{Session: "elsewhere", Entry: "0123"})
			item := agenttool.EventItem(agenttool.EventOccurrence{ID: "e1", Name: "a2a.message", Data: json.RawMessage(`{"text":"half way"}`)})
			if err := r.rec.Queue(agentturn.ContextWithTrigger(ctx, eventTrigger(callID, claims("", originClaim(at), elsewhere))), a, agentturn.QueueFollowUp, item); err != nil {
				t.Fatal(err)
			}
			if restart {
				rec, again, err := Resume(ctx, store, s.ID(), WithCalleeTools("remote"))
				if err != nil {
					t.Fatal(err)
				}
				s = again
				opts, err := AgentOptions(s)
				if err != nil {
					t.Fatal(err)
				}
				a = agentturn.New(agentturn.Config{Model: allCalls{}, ToolRecorder: rec.RecordFunc()}, opts...)
				defer rec.Attach(a)()
				if n, _ := rec.Requeue(ctx, a); n != 1 {
					t.Fatalf("requeued %d", n)
				}
			}
			cfg := a.Config()
			cfg.Tools = nil
			if err := a.SetConfig(cfg); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Prompt(ctx, openresponses.UserText("next")); err != nil {
				t.Fatal(err)
			}
			found := 0
			for _, e := range s.Path(s.Leaf()) {
				var trigger *agentsession.Trigger
				switch v := e.(type) {
				case *agentsession.QueuedEntry:
					trigger = v.Trigger
				case *agentsession.ItemEntry:
					if v.Item.ItemType() != agenttool.EventItemType {
						continue
					}
					found++
					trigger = v.Source
				default:
					continue
				}
				parentsAre(t, e.EntryType(), e, at)
				if trigger == nil || trigger.Ref != callID || trigger.Unknown[eventRecordMember] != nil || trigger.Unknown["event_id"] == nil {
					t.Errorf("%s: trigger %+v", e.EntryType(), trigger)
				}
			}
			if found != 1 {
				t.Errorf("%d event items in %s", found, entryTypes(s))
			}
			if refused, of := refusedOrigins(t, s); !slices.Equal(refused, []string{elsewhere}) || of[0] != callID {
				t.Errorf("claims kept = %q of %q", refused, of)
			}
			verifyAll(t, s)
		})
	}
}

// TestAnAgentMadeByAnAgent: an agent the host made that makes one of its own
// has the link on its own session's path, so its session names the origin
// there, and the one that made it names its own.
func TestAnAgentMadeByAnAgent(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{}, WithCalleeTools("remote"))
	if err != nil {
		t.Fatal(err)
	}
	cctx, err := rec.StartChild(ctx, "maker")
	if err != nil {
		t.Fatal(err)
	}
	var inner agentsession.EntryRef
	send := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		inner = spawned(t, ctx, rec, "made")
		res := agenttool.Text("from the inner one")
		res.Details = claims("subsession", originClaim(inner))
		return res, nil
	})
	maker := agentturn.New(agentturn.Config{Model: allCalls{}, Name: "maker", Tools: []agenttool.Tool{send}, ToolRecorder: rec.RecordFunc()})
	maker.Subscribe(func(ctx context.Context, ev agentturn.Event) error { rec.Observe(ctx, ev); return nil })
	if _, err := maker.Prompt(cctx, openresponses.UserText("make one")); err != nil {
		t.Fatal(err)
	}
	makers, err := store.Open(ctx, SessionIDFromContext(cctx))
	if err != nil {
		t.Fatal(err)
	}
	parentsAre(t, "the maker's output", callsOf(t, makers)["remote"].Output, inner)

	// The main session made the maker alone.
	outer := answerOf(t, rec, makers.ID())
	tool := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("done")
		res.Details = claims("subsession", originClaim(outer), originClaim(inner))
		return res, nil
	})
	a := agentturn.New(agentturn.Config{Model: allCalls{}, Tools: []agenttool.Tool{tool}})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	parentsAre(t, "the main output", callsOf(t, s)["remote"].Output, outer)
	if refused, _ := refusedOrigins(t, s); !slices.Equal(refused, []string{originClaim(inner)}) {
		t.Errorf("claims kept = %q", refused)
	}
	verifyAll(t, s)
	verifyAll(t, makers)
}

// TestAnAgentHandedToAnotherLoop: an agent the main loop made and another of
// its agents sends to has its spawn link on the main session's path when it was
// started from there. The other session's path does not name it, so the claim
// is kept there and no reference is written.
func TestAnAgentHandedToAnotherLoop(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, _, err := Start(ctx, store, agentsession.Header{}, WithCalleeTools("remote"))
	if err != nil {
		t.Fatal(err)
	}
	shared := spawned(t, ctx, rec, "shared")
	cctx, err := rec.StartChild(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	send := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("shared words")
		res.Details = claims("subsession", originClaim(shared))
		return res, nil
	})
	other := agentturn.New(agentturn.Config{Model: allCalls{}, Name: "other", Tools: []agenttool.Tool{send}})
	other.Subscribe(func(ctx context.Context, ev agentturn.Event) error { rec.Observe(ctx, ev); return nil })
	if _, err := other.Prompt(cctx, openresponses.UserText("ask the shared one")); err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(ctx, SessionIDFromContext(cctx))
	if err != nil {
		t.Fatal(err)
	}
	parentsAre(t, "output", callsOf(t, s)["remote"].Output)
	if refused, _ := refusedOrigins(t, s); !slices.Equal(refused, []string{originClaim(shared)}) {
		t.Errorf("claims kept = %q", refused)
	}
	verifyAll(t, s)
}

// TestAForkNamesItsOriginsAgent: on a fork's prefix the spawn link is the
// origin's, and names the session it always did.
func TestAForkNamesItsOriginsAgent(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, origin, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}})
	unsub := rec.Attach(a)
	if _, err := a.Prompt(ctx, openresponses.UserText("hello")); err != nil {
		t.Fatal(err)
	}
	unsub()
	at := spawned(t, ctx, rec, "made")
	frec, fork, err := Start(ctx, store, agentsession.Header{Base: origin.Leaf(), ParentSession: origin.ID()}, WithCalleeTools("remote"))
	if err != nil {
		t.Fatal(err)
	}
	opts, err := AgentOptions(fork)
	if err != nil {
		t.Fatal(err)
	}
	tool := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(context.Context, agenttool.Call) (agenttool.Result, error) {
		res := agenttool.Text("done")
		res.Details = claims("subsession", originClaim(at))
		return res, nil
	})
	b := agentturn.New(agentturn.Config{Model: allCalls{}, Tools: []agenttool.Tool{tool}}, opts...)
	defer frec.Attach(b)()
	if _, err := b.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	parentsAre(t, "the fork's output", callsOf(t, fork)["remote"].Output, at)
	verifyAll(t, fork)
}

// TestAnEmittersRecordReachesTheRecorder: the record a tool's event has beside
// it goes by the agent's own inbox to the recorder, and the model reads none of
// it.
func TestAnEmittersRecordReachesTheRecorder(t *testing.T) {
	ctx := context.Background()
	rec, s, err := Start(ctx, agentsession.NewMemoryStore(), agentsession.Header{}, WithCalleeTools("remote"))
	if err != nil {
		t.Fatal(err)
	}
	at := spawned(t, ctx, rec, "made")
	said := claims("", originClaim(at))
	emitted := false
	tool := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		sink, ok := agenttool.EventsFrom(ctx)
		if !ok || emitted {
			// The model answers an event with one more call.
			return agenttool.Text("done"), nil
		}
		emitted = true
		return agenttool.Text("done"), sink.Emit(ctx, agenttool.EventOccurrence{ID: "e1", Name: "a2a.message", Data: json.RawMessage(`{"text":"half way"}`),
			Record: &agenttool.Record{NS: said.ns, Data: json.RawMessage(said.data)}})
	})
	model := &requestLog{}
	a := agentturn.New(agentturn.Config{Model: model, Tools: []agenttool.Tool{tool}, Events: true, ToolRecorder: rec.RecordFunc()})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range s.Path(s.Leaf()) {
		if ie, ok := e.(*agentsession.ItemEntry); ok && ie.Item.ItemType() == agenttool.EventItemType {
			found = true
			parentsAre(t, "event", ie, at)
		}
	}
	if !found {
		t.Errorf("no event item in %s", entryTypes(s))
	}
	if len(model.requests) < 2 {
		t.Errorf("%d requests", len(model.requests))
	}
	for _, r := range model.requests {
		if strings.Contains(r, at.Entry) || strings.Contains(r, at.Session) {
			t.Errorf("a model was sent the origin: %s", r)
		}
	}
	verifyAll(t, s)
}

// requestLog is allCalls, keeping each request as it was sent, its offers
// included.
type requestLog struct {
	allCalls
	requests []string
}

func (m *requestLog) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	offers, err := openresponses.RequestOffers(req)
	if err != nil {
		return err
	}
	offered, err := json.Marshal(offers)
	if err != nil {
		return err
	}
	m.requests = append(m.requests, string(raw)+string(offered))
	return m.allCalls.CreateStream(ctx, req, sink)
}
