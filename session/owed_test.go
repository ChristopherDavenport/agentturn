package session

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// answering is a session whose model calls upper, by the call IDs given,
// under a hook that defers each call the test does not allow.
type answering struct {
	t     *testing.T
	ctx   context.Context
	store *deadStore
	id    string
	calls []string
	rec   *Recorder
	agent *agentturn.Agent
	// hook says what the hook does with a call: "allow", or defer it,
	// the default.
	hook map[string]string
	// during is run by a call's tool as it runs.
	during map[string]func(context.Context)
}

func newAnswering(t *testing.T, calls ...string) *answering {
	t.Helper()
	g := &answering{t: t, ctx: context.Background(), calls: calls, hook: map[string]string{}, during: map[string]func(context.Context){}}
	g.store = &deadStore{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(g.ctx, g.store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	g.id, g.rec = s.ID(), rec
	g.agent = agentturn.New(g.config())
	t.Cleanup(rec.Attach(g.agent))
	return g
}

func (g *answering) config() agentturn.Config {
	upper := agenttool.New("upper", "uppercase", func(ctx context.Context, a echoArgs) (string, error) {
		call, _ := agenttool.CallFrom(ctx)
		if f := g.during[call.ID]; f != nil {
			f(ctx)
		}
		return strings.ToUpper(a.Text), nil
	})
	return agentturn.Config{
		Model: cutModel{turns: [][]string{g.calls}}, ModelName: "m", Tools: []agenttool.Tool{upper},
		MaxParallelTools: 1,
		BeforeToolCall: func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			if g.hook[info.Call.CallID] == "allow" {
				return nil, nil
			}
			return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "needs a person", By: agentsession.ByPolicy}, nil
		},
	}
}

func (g *answering) session() *agentsession.Session {
	g.t.Helper()
	s, err := g.store.Open(g.ctx, g.id)
	if err != nil {
		g.t.Fatal(err)
	}
	return s
}

func (g *answering) prompt() {
	g.t.Helper()
	if end, err := g.agent.Prompt(g.ctx, openresponses.UserText("go")); err != nil && end == nil {
		g.t.Fatal(err)
	}
}

// restart is the next process over the record.
func (g *answering) restart() {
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

// atCopy dies at the nth queued entry written after a run end: the nth
// copy of an input the end closed.
func atCopy(n int) func(string, agentsession.Entry) bool {
	ended := false
	return func(_ string, e agentsession.Entry) bool {
		switch v := e.(type) {
		case *agentsession.RunEntry:
			ended = ended || v.Phase == agentsession.RunEnd
		case *agentsession.QueuedEntry:
			if ended {
				n--
				return n == 0
			}
		}
		return false
	}
}

func queuedTexts(queued []*agentsession.QueuedEntry) []string {
	var out []string
	for _, q := range queued {
		if m, ok := q.Item.(*openresponses.Message); ok {
			out = append(out, m.Text())
		}
	}
	return out
}

func checkOwed(t *testing.T, s *agentsession.Session, want []string) {
	t.Helper()
	owed, err := owedQueued(s)
	if err != nil {
		t.Fatal(err)
	}
	if got := queuedTexts(owed); !slices.Equal(got, want) {
		t.Errorf("owed = %v, want %v", got, want)
	}
}

// lastEnd is the last run end on the path to s's leaf.
func lastEnd(t *testing.T, s *agentsession.Session) *agentsession.RunEntry {
	t.Helper()
	path := s.Path(s.Leaf())
	for i := len(path) - 1; i >= 0; i-- {
		if r, ok := path[i].(*agentsession.RunEntry); ok && r.IsEnd() {
			return r
		}
	}
	t.Fatal("no run end on the path")
	return nil
}

func namedOnEnd(t *testing.T, end *agentsession.RunEntry) []string {
	t.Helper()
	var ids []string
	if raw, ok := end.Unknown[owedMember]; ok {
		if err := json.Unmarshal(raw, &ids); err != nil {
			t.Fatal(err)
		}
	}
	return ids
}

// steerTwo has c1's tool take in a marked steer and a delivery, which
// the run, ending on c2's deferral, does not append.
func steerTwo(t *testing.T, g *answering) {
	g.hook["c1"] = "allow"
	g.during["c1"] = func(ctx context.Context) {
		marked, err := agentturn.WithProvenance(openresponses.UserText("one"), agentturn.Provenance{Trust: &agentturn.Trust{Reads: []agenttool.Label{agenttool.LabelUntrusted}}})
		if err != nil {
			t.Error(err)
		}
		if err := g.rec.Queue(context.WithoutCancel(ctx), g.agent, agentturn.QueueSteer, agentturn.Hidden(marked)); err != nil {
			t.Error(err)
		}
		tc := agentturn.ContextWithTrigger(context.WithoutCancel(ctx), agentturn.Trigger{Kind: "schedule", Ref: "nightly"})
		if _, err := g.rec.Accept(tc, g.agent, openresponses.UserText("two")); err != nil {
			t.Error(err)
		}
	}
}

// TestAnInputOwedAtARunEndSurvivesADeathBeforeItsCopy: a run end closes
// the queued entries of the inputs the run did not append, and the
// recorder writes the ones the agent holds again. A process that stops
// between the two still owes them.
func TestAnInputOwedAtARunEndSurvivesADeathBeforeItsCopy(t *testing.T) {
	for _, tc := range []struct {
		name string
		// cut says the process died inside the run, so the one that
		// resumes it writes the end and the copies.
		cut bool
		// die is the copy the writing process dies at, 0 for none.
		die int
	}{
		{name: "live, after the end", die: 1},
		{name: "live, after the first copy", die: 2},
		{name: "live, after both copies"},
		{name: "cut run, after the end", cut: true, die: 1},
		{name: "cut run, after the first copy", cut: true, die: 2},
		{name: "cut run, after both copies", cut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newAnswering(t, "c1", "c2")
			steerTwo(t, g)
			var die func(string, agentsession.Entry) bool
			if tc.die > 0 {
				die = atCopy(tc.die)
			}
			if tc.cut {
				g.store.die = atRunEnd
			} else {
				g.store.die = die
			}
			g.prompt()
			if tc.cut {
				g.store.revive(die)
				if _, _, err := Resume(g.ctx, g.store, g.id); (err != nil) != (tc.die > 0) {
					t.Fatalf("resume of the cut run: %v", err)
				}
			}
			g.store.revive(nil)

			// What a host reading the record, and one of an older
			// release, sees.
			read := g.session()
			want := []string{"one", "two"}
			checkOwed(t, read, want)
			older, err := read.PendingQueued(read.Leaf())
			if err != nil {
				t.Fatal(err)
			}
			if n := max(tc.die-1, 0); tc.die > 0 && len(older) != n {
				t.Errorf("the format reads %d inputs waiting, want %d", len(older), n)
			}
			if err := read.VerifyRecords(read.Leaf()); err != nil {
				t.Errorf("verify records of the killed record: %v", err)
			}
			end := lastEnd(t, read)
			named := namedOnEnd(t, end)
			if len(named) != 2 {
				t.Fatalf("the run end names %v, want two entries", named)
			}

			g.restart()
			waiting, err := g.session().PendingQueued(g.session().Leaf())
			if err != nil {
				t.Fatal(err)
			}
			if got := queuedTexts(waiting); !slices.Equal(got, want) {
				t.Fatalf("after resume the format reads %v waiting, want %v", got, want)
			}
			for i, q := range waiting {
				var id string
				if err := json.Unmarshal(q.Unknown[requeuesMember], &id); err != nil || id != named[i] {
					t.Errorf("copy %d requeues %q (%v), want %q", i, id, err, named[i])
				}
			}
			one, two := waiting[0], waiting[1]
			if one.Mode != agentsession.ModeSteer || one.Deliver || one.Visible == nil || *one.Visible || one.Trust == nil || !slices.Equal(one.Trust.Reads, []string{"untrusted"}) {
				t.Errorf("copy of the steer = mode %q deliver %v visible %v trust %+v", one.Mode, one.Deliver, one.Visible, one.Trust)
			}
			if !two.Deliver || two.Trigger == nil || two.Trigger.Kind != "schedule" || two.Trigger.Ref != "nightly" {
				t.Errorf("copy of the delivery = deliver %v trigger %+v", two.Deliver, two.Trigger)
			}

			n := len(g.session().Entries())
			g.restart()
			if got := len(g.session().Entries()); got != n {
				t.Errorf("a second resume appended %d entries", got-n)
			}

			if got, _ := g.rec.Requeue(g.ctx, g.agent); got != 2 {
				t.Fatalf("requeued %d inputs, want 2", got)
			}
			g.hook["c2"] = "allow"
			if _, err := g.agent.Resume(g.ctx, agentturn.Approve("c2")); err != nil {
				t.Fatal(err)
			}
			s := g.session()
			var from []string
			for _, e := range s.Entries() {
				if it, ok := e.(*agentsession.ItemEntry); ok && it.QueuedFrom != "" {
					from = append(from, it.QueuedFrom)
				}
			}
			slices.Sort(from)
			copies := []string{one.ID, two.ID}
			slices.Sort(copies)
			if !slices.Equal(from, copies) {
				t.Errorf("items drained from %v, want the copies %v", from, copies)
			}
			checkOwed(t, s, nil)
			if ids := namedOnEnd(t, lastEnd(t, s)); ids != nil {
				t.Errorf("a run end with nothing owed names %v", ids)
			}
			verifyAllUnhashed(t, s, 0)
		})
	}
}

// TestADroppedOrDeclinedInputIsNotOwed: a run end names only what the
// agent holds.
func TestADroppedOrDeclinedInputIsNotOwed(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, g *answering)
		// calls is what the model calls.
		calls, owed []string
	}{
		{
			name: "dropped",
			run: func(t *testing.T, g *answering) {
				steerTwo(t, g)
				g.hook["c3"] = "allow"
				g.during["c3"] = func(ctx context.Context) {
					ctx = context.WithoutCancel(ctx)
					if items, err := g.rec.Control(g.agent).DropQueued(ctx); err != nil || len(items) != 2 {
						t.Errorf("dropped %d items: %v", len(items), err)
					}
					if err := g.rec.Queue(ctx, g.agent, agentturn.QueueSteer, openresponses.UserText("three")); err != nil {
						t.Error(err)
					}
				}
				g.prompt()
			},
			calls: []string{"c1", "c3", "c2"},
			owed:  []string{"three"},
		},
		{
			// Owed after a restart and not taken up by the next run is
			// how a host declines an input.
			name:  "declined",
			calls: []string{"c1", "c2"},
			run: func(t *testing.T, g *answering) {
				steerTwo(t, g)
				g.prompt()
				g.restart()
				g.hook["c2"] = "allow"
				if _, err := g.agent.Resume(g.ctx, agentturn.Approve("c2")); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newAnswering(t, tc.calls...)
			tc.run(t, g)
			s := g.session()
			checkOwed(t, s, tc.owed)
			if got := namedOnEnd(t, lastEnd(t, s)); len(got) != len(tc.owed) {
				t.Errorf("the run end names %v, want %d entries", got, len(tc.owed))
			}
			g.restart()
			checkOwed(t, g.session(), tc.owed)
		})
	}
}

// TestARewindsOwedInputs: the end a rewind writes for the run it leaves
// names what the agent holds, and a rewind or a fork to an end whose
// inputs were copied on another branch does not owe them again.
func TestARewindsOwedInputs(t *testing.T) {
	// dispatchOf is c1's dispatch, inside the run and before the inputs
	// were accepted.
	dispatchOf := func(t *testing.T, s *agentsession.Session) string {
		for _, e := range s.Entries() {
			if d, ok := e.(*agentsession.DispatchEntry); ok && d.CallID == "c1" {
				return d.ID
			}
		}
		t.Fatal("no dispatch")
		return ""
	}
	t.Run("a death before the rewind's copies", func(t *testing.T) {
		for _, die := range []int{1, 2} {
			g := newAnswering(t, "c1", "c2")
			steerTwo(t, g)
			g.prompt()
			s := g.session()
			// The die counts the copies after the rewind's own end.
			g.store.die = atCopy(die)
			if err := g.rec.Rebase(s, dispatchOf(t, s)); err == nil {
				t.Fatal("the rebase that died returned no error")
			}
			g.store.revive(nil)
			s = g.session()
			checkOwed(t, s, []string{"one", "two"})
			g.restart()
			s = g.session()
			checkOwed(t, s, []string{"one", "two"})
			waiting, err := s.PendingQueued(s.Leaf())
			if err != nil {
				t.Fatal(err)
			}
			if got := queuedTexts(waiting); !slices.Equal(got, []string{"one", "two"}) {
				t.Errorf("die at copy %d: waiting = %v", die, got)
			}
			if err := s.VerifyRecords(s.Leaf()); err != nil {
				t.Errorf("verify records: %v", err)
			}
		}
	})
	t.Run("back to an end whose inputs were copied", func(t *testing.T) {
		g := newAnswering(t, "c1", "c2")
		steerTwo(t, g)
		g.prompt()
		end := lastEnd(t, g.session()).ID
		g.restart()

		_, fork, err := Start(g.ctx, g.store, agentsession.Header{Base: end, ParentSession: g.id})
		if err != nil {
			t.Fatal(err)
		}
		checkOwed(t, fork, nil)

		s := g.session()
		if err := g.rec.Rebase(s, end); err != nil {
			t.Fatal(err)
		}
		checkOwed(t, g.session(), nil)
	})
}

// TestAChildsInputOwedAtAClosedRunIsHandedBack: a child session's cut run
// is closed by a process that dies before the copy; the next one that
// runs the call again writes it and hands the input to the child.
func TestAChildsInputOwedAtAClosedRunIsHandedBack(t *testing.T) {
	ctx := context.Background()
	store := &deadStore{Store: agentsession.NewMemoryStore()}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	root := s.ID()
	var spawned *agentturn.Agent
	var steer atomic.Bool
	steer.Store(true)
	lookup := agenttool.New("lookup", "", func(context.Context, echoArgs) (string, error) {
		if steer.Swap(false) {
			spawned.Steer(openresponses.UserText("also X"))
		}
		return "FOUND", nil
	})
	childCfg := agentturn.Config{Name: "child", Description: "looks up", Model: steeredChild{}, ModelName: "m", Tools: []agenttool.Tool{lookup}}
	child := func(rec *Recorder) agenttool.Tool {
		return agent.New(childCfg, agent.WithRunContext(rec.ChildContext), agent.WithRecord(rec.ChildRecord),
			agent.WithSpawn(func(_ string, a *agentturn.Agent) { spawned = a }), agent.WithObserver(rec.Observe))
	}
	// The process dies at the append after the steer's queued entry.
	queued := false
	store.die = func(id string, e agentsession.Entry) bool {
		if queued {
			return true
		}
		_, queued = e.(*agentsession.QueuedEntry)
		return false
	}
	cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{child(rec)}}
	a := agentturn.New(cfg)
	detach := rec.Attach(a)
	_, _ = a.Prompt(ctx, openresponses.UserText("find"))
	detach()

	var childID string
	// The second process closes the child's run and dies at the copy;
	// the third goes on.
	for _, die := range []func(string, agentsession.Entry) bool{atCopy(1), nil} {
		store.revive(nil)
		rec, s, err := Resume(ctx, store, root)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Tools = []agenttool.Tool{child(rec)}
		answers, err := ReplayAnswers(ctx, s, cfg.Tools)
		if err != nil {
			t.Fatal(err)
		}
		opts, err := AgentOptions(s)
		if err != nil {
			t.Fatal(err)
		}
		childID = agentsession.SubsessionID(root, answers[0].CallID)
		b := agentturn.New(cfg, opts...)
		detach := rec.Attach(b)
		store.die = die
		end, err := b.Resume(ctx, answers...)
		detach()
		if die != nil {
			if !store.dead {
				t.Fatal("the copy was not reached")
			}
			store.revive(nil)
			cs, err := store.Open(ctx, childID)
			if err != nil {
				t.Fatal(err)
			}
			if lastEnd(t, cs).Ref != cutOffRef {
				t.Errorf("the child's run was not closed as cut off")
			}
			checkOwed(t, cs, []string{"also X"})
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if text, _ := end.Answer(); text != "Tool result: took X" {
			t.Errorf("the parent read %q, want the child to have taken its owed steer", text)
		}
	}
	cs, err := store.Open(ctx, childID)
	if err != nil {
		t.Fatal(err)
	}
	var entries []string
	from := ""
	for _, e := range cs.Entries() {
		switch v := e.(type) {
		case *agentsession.QueuedEntry:
			entries = append(entries, v.ID)
		case *agentsession.ItemEntry:
			if m, ok := v.Item.(*openresponses.Message); ok && m.Text() == "also X" {
				from = v.QueuedFrom
			}
		}
	}
	if len(entries) != 2 || from != entries[1] {
		t.Errorf("queued entries %v, the steer drained from %q: want it taken from the copy", entries, from)
	}
	checkOwed(t, cs, nil)
	verifyAll(t, cs)
}
