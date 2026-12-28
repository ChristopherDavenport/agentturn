package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentsession/jsonl"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// fileStore is a store on files, and again is the session of an ID as another
// process reads it.
func fileStore(t *testing.T) (store agentsession.Store, again func(id string) *agentsession.Session) {
	t.Helper()
	dir := t.TempDir()
	open := func(opts ...jsonl.Option) *jsonl.Store {
		st, err := jsonl.Open(dir, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}
	return open(), func(id string) *agentsession.Session {
		s, err := open(jsonl.WithReadOnly()).Open(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

// trailOf is each step back from an entry, as its edge and why it stops.
func trailOf(t *testing.T, s *agentsession.Session, entry string, resolve func(string) *agentsession.Session) []string {
	t.Helper()
	steps, err := agentsession.Trace(s, entry, func(id string) (*agentsession.Session, error) { return resolve(id), nil },
		agentsession.TraceWords{Claims: []string{a2aReachedNS}, Callers: []string{agentturn.TriggerA2A}})
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, st := range steps[1:] {
		if st.Depth != 1 {
			continue
		}
		said := st.Edge
		for _, why := range []error{agentsession.ErrChildElsewhere, agentsession.ErrClaimed, agentsession.ErrNotTaken, agentsession.ErrNoPoint} {
			if errors.Is(st.Err, why) {
				said += ": " + why.Error()
			}
		}
		if st.Link != nil && st.Link.URL != "" {
			said += " at " + st.Link.URL
		}
		out = append(out, said)
	}
	return out
}

// TestAnEventNamesTheLinkOfItsAgent: an event of a call or of a watched source
// names the link of the agent whose words it gives, whatever became of its
// origins, also when it was owed across a restart; and the trail of one whose
// agent has no link ends at the record kept beside it.
func TestAnEventNamesTheLinkOfItsAgent(t *testing.T) {
	const (
		noPoint   = "subsession: agentsession: no point named in the session at " + originURL
		elsewhere = "subsession: agentsession: delegated session held in another system at " + originURL
		claimed   = "claim: agentsession: claimed, not verified"
	)
	for _, kind := range []string{agentturn.TriggerToolEvent, agentturn.TriggerSourceEvent} {
		for _, restart := range []bool{false, true} {
			for _, tc := range []struct {
				name string
				// made says the host made the agent, which then answered.
				made bool
				// origins are the record's, of the answer.
				origins func(at agentsession.EntryRef) []string
				task    string
				// trail is how each step back from the event begins, the
				// latest first, and kept is how many records stand beside
				// it.
				trail  []string
				kept   int
				linked bool
			}{
				{"accepted", true, func(at agentsession.EntryRef) []string { return []string{originClaim(at)} }, "task-1",
					[]string{"parents at " + originURL}, 0, true},
				{"refused", true, func(at agentsession.EntryRef) []string {
					return []string{originClaim(agentsession.EntryRef{Session: at.Session, Entry: "0123"})}
				}, "task-1", []string{noPoint, claimed + " at " + originURL}, 1, true},
				{"missing", true, nil, "task-1", []string{noPoint}, 0, true},
				{"an agent elsewhere", false, nil, "task-1", []string{elsewhere}, 0, true},
				{"no link", false, nil, "task-9", []string{claimed}, 1, false},
			} {
				t.Run(fmt.Sprintf("%s, %s, restart %v", kind, tc.name, restart), func(t *testing.T) {
					t.Parallel()
					ctx := context.Background()
					store, again := fileStore(t)
					r := newLateRig(t, store, claims("subsession"))
					s, a := r.s, r.a
					callID := callsOf(t, s)["remote"].ID()
					said := reached{URL: originURL, Task: tc.task, Context: "ctx-1"}
					if tc.made {
						at := spawned(t, ctx, r.rec, "made", askedBy(s.ID(), callID))
						if tc.origins != nil {
							for _, o := range tc.origins(at) {
								said.Origins = append(said.Origins, json.RawMessage(o))
							}
						}
					}
					data, err := json.Marshal(said)
					if err != nil {
						t.Fatal(err)
					}
					by := eventTrigger(callID, rawRecord{a2aReachedNS, string(data)})
					if by.Kind = kind; kind == agentturn.TriggerSourceEvent {
						by.Source, by.Ref = "agents", "e1"
					}
					item := agenttool.EventItem(agenttool.EventOccurrence{ID: "e1", Name: "a2a.message", Data: json.RawMessage(`{"text":"half way"}`)})
					if err := r.rec.Queue(agentturn.ContextWithTrigger(ctx, by), a, agentturn.QueueFollowUp, item); err != nil {
						t.Fatal(err)
					}
					if restart {
						rec, was, err := Resume(ctx, store, s.ID(), WithCalleeTools("remote"))
						if err != nil {
							t.Fatal(err)
						}
						opts, err := AgentOptions(was)
						if err != nil {
							t.Fatal(err)
						}
						a = agentturn.New(agentturn.Config{Model: allCalls{}}, opts...)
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

					s = again(s.ID())
					verifyAll(t, s)
					link := ""
					for _, l := range links(s) {
						if l.CallID == callID {
							link = l.ID
						}
					}
					i := slices.IndexFunc(s.Entries(), func(e agentsession.Entry) bool {
						ie, ok := e.(*agentsession.ItemEntry)
						return ok && ie.Item.ItemType() == agenttool.EventItemType
					})
					if i < 0 {
						t.Fatalf("no event in %s", entryTypes(s))
					}
					event := s.Entries()[i].(*agentsession.ItemEntry)
					if want := map[bool]string{true: link}[tc.linked]; event.FromLink != want {
						t.Errorf("from_link = %q, want %q", event.FromLink, want)
					}
					if n := len(customs(s, a2aReachedNS)); n != tc.kept {
						t.Errorf("%d records kept, want %d", n, tc.kept)
					}
					got := trailOf(t, s, event.ID, again)
					// What the call's own output and the host's child lead to
					// comes after.
					if len(got) < len(tc.trail) || !slices.EqualFunc(got[:len(tc.trail)], tc.trail, strings.HasPrefix) {
						t.Errorf("trail = %q, want %q first", got, tc.trail)
					}
				})
			}
		}
	}
}

// TestACallThatReadsAnothersWorkNamesItsLink: the output of a call that reads
// or cancels the task another call began names that call's link, though the
// agent gives no origins, and answers its own call alone. The output of the
// call that reached the agent names none.
func TestACallThatReadsAnothersWorkNamesItsLink(t *testing.T) {
	for _, tc := range []struct {
		name   string
		second reached
		linked bool
		kept   int
	}{
		{"a read", reached{URL: originURL, Task: "task-1"}, true, 0},
		{"a cancel", reached{URL: originURL, Task: "task-1", Cancel: "sent"}, true, 0},
		{"more work for the agent", reached{URL: originURL, Task: "task-1", Relation: "subsession"}, false, 0},
		{"a read of a task no call began", reached{URL: originURL, Task: "task-9"}, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			store, again := fileStore(t)
			rec, s, err := Start(ctx, store, agentsession.Header{}, WithCalleeTools("remote"))
			if err != nil {
				t.Fatal(err)
			}
			var calls []string
			tool := agenttool.NewFunc("remote", "", json.RawMessage(`{"type":"object"}`), func(_ context.Context, call agenttool.Call) (agenttool.Result, error) {
				said := reached{URL: originURL, Task: "task-1", Relation: "subsession"}
				if calls = append(calls, call.ID); len(calls) == 2 {
					said = tc.second
				}
				data, err := json.Marshal(said)
				res := agenttool.Text("what the agent said")
				res.Details = rawRecord{a2aReachedNS, string(data)}
				return res, err
			})
			a := agentturn.New(agentturn.Config{Model: allCalls{}, Tools: []agenttool.Tool{tool}})
			defer rec.Attach(a)()
			for range 2 {
				if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
					t.Fatal(err)
				}
			}
			s = again(s.ID())
			verifyAll(t, s)
			first := links(s)[0]
			for _, e := range s.Entries() {
				ie, ok := e.(*agentsession.ItemEntry)
				if !ok {
					continue
				}
				out, ok := ie.Item.(*openresponses.FunctionCallOutput)
				if !ok {
					continue
				}
				want := ""
				if out.CallID == calls[1] && tc.linked {
					want = first.ID
				}
				if ie.FromLink != want {
					t.Errorf("output of %s: from_link = %q, want %q", out.CallID, ie.FromLink, want)
				}
				if got := trailOf(t, s, ie.ID, again); out.CallID == calls[1] && len(got) == 0 {
					t.Error("the trail back from the second output is empty")
				}
			}
			if n := len(customs(s, a2aReachedNS)); n != tc.kept {
				t.Errorf("%d records kept, want %d", n, tc.kept)
			}
		})
	}
}
