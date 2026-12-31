package session_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/agentturn/session"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// waitingInput is one way an input reaches an agent that waits on a call.
type waitingInput struct {
	name string
	mode string
	// arrive brings the input.
	arrive func(*lostRig, *session.Recorder, *agentturn.Agent)
	// delivery is set for one a resumed process is owed a run for.
	delivery bool
	// settled is set for one whose arrive returns with it on the record;
	// the others are written on a goroutine of their own.
	settled bool
}

func waitingInputs() []waitingInput {
	message := func() openresponses.Item { return openresponses.UserText("also this") }
	finish := func(r *lostRig, _ *session.Recorder, a *agentturn.Agent) {
		r.far.complete()
		close(r.release)
		r.must(a.WaitForTasks(r.ctx))
	}
	return []waitingInput{
		{name: "another owner's late result", mode: "far", arrive: finish, delivery: true, settled: true},
		{name: "the agent's own late result", mode: "own", arrive: finish, delivery: true, settled: true},
		{name: "a message accepted by the agent", mode: "far", delivery: true, arrive: func(r *lostRig, _ *session.Recorder, a *agentturn.Agent) {
			d, err := a.Accept(r.ctx, message())
			r.must(err)
			if _, _, err := d.Wait(r.ctx); !errors.Is(err, agentturn.ErrInputRequired) {
				r.t.Fatalf("delivery = %v, want input required", err)
			}
		}},
		{name: "a message steered to the agent", mode: "far", arrive: func(_ *lostRig, _ *session.Recorder, a *agentturn.Agent) {
			a.Steer(message())
		}},
		{name: "a message queued through the recorder", mode: "far", arrive: func(r *lostRig, rec *session.Recorder, a *agentturn.Agent) {
			r.must(rec.Queue(r.ctx, a, agentturn.QueueSteer, message()))
		}, settled: true},
	}
}

// waits starts a session whose agent waits on approval and brings it in,
// with a subscriber ahead of the recorder that is slow on a queued report.
func waits(t *testing.T, in waitingInput) (*lostRig, *session.Recorder, *agentturn.Agent) {
	t.Helper()
	r := newLostRig(t, in.mode)
	r.calls = callsModel{"work", "gate"}
	r.watch = func(_ context.Context, ev agentturn.Event) error {
		if _, ok := ev.(*agentturn.Queued); ok {
			time.Sleep(50 * time.Millisecond)
		}
		return nil
	}
	rec, a := r.start()
	if len(a.State().Pending) != 1 {
		t.Fatalf("pending = %v, want the gate call", a.State().Pending)
	}
	in.arrive(r, rec, a)
	return r, rec, a
}

// queuedEntries waits until the session holds n queued entries, and
// fails at once with fewer when now is set.
func (r *lostRig) queuedEntries(n int, now bool) []*agentsession.QueuedEntry {
	r.t.Helper()
	for until := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		var out []*agentsession.QueuedEntry
		for _, e := range r.read().Entries() {
			if q, ok := e.(*agentsession.QueuedEntry); ok {
				out = append(out, q)
			}
		}
		if len(out) == n {
			return out
		}
		if now || time.Now().After(until) {
			r.t.Fatalf("the record holds %d queued inputs, want %d", len(out), n)
		}
	}
}

// taken returns the item entries of s that name the queued entry id.
func taken(s *agentsession.Session, id string) (out []*agentsession.ItemEntry) {
	for _, e := range s.Entries() {
		if ie, ok := e.(*agentsession.ItemEntry); ok && ie.QueuedFrom == id {
			out = append(out, ie)
		}
	}
	return out
}

func TestAnInputAcceptedWhileAnApprovalWaitsIsOnTheRecord(t *testing.T) {
	for _, in := range waitingInputs() {
		t.Run(in.name, func(t *testing.T) {
			r, rec, a := waits(t, in)
			q := r.queuedEntries(1, in.settled)[0]
			if a.State().Running {
				t.Error("a run started")
			}
			r.goOn(resumed{rec: rec, s: r.read(), a: a})
			r.queuedEntries(1, true)
			if got := taken(r.read(), q.ID); len(got) != 1 {
				t.Errorf("%d items name the queued entry, want 1", len(got))
			}
		})
	}
}

// A process that dies while the approval waits leaves the input owed: the
// resumed one hands the model what arrived, once, and for a task its
// result, with nothing saying it was lost.
func TestAnInputAcceptedWhileAnApprovalWaitsSurvivesADeath(t *testing.T) {
	for _, in := range waitingInputs() {
		t.Run(in.name, func(t *testing.T) {
			r, _, first := waits(t, in)
			r.queuedEntries(1, in.settled)
			// The first process dies: the store takes nothing more of it.
			r.store.dead.Store(true)
			_, _ = first.CloseTasks(r.ctx)

			n := r.resume()
			if n.n != 1 || n.deliver != in.delivery {
				t.Errorf("Requeue = %d, %v; want the input owed, a run owed %v", n.n, n.deliver, in.delivery)
			}
			q := r.queuedEntries(1, true)[0]
			r.goOn(n)
			got := taken(r.read(), q.ID)
			if len(got) != 1 {
				t.Fatalf("%d items name the queued entry, want 1", len(got))
			}
			var late []string
			for _, e := range r.read().Entries() {
				if ie, ok := e.(*agentsession.ItemEntry); ok {
					if _, ok := agentsession.LateOf(ie.Item); ok {
						late = append(late, ie.Item.(*openresponses.FunctionCallOutput).Output.Text)
					}
				}
			}
			want := []string(nil)
			if strings.Contains(in.name, "late result") {
				want = []string{"the answer"}
			}
			if !slices.Equal(late, want) {
				t.Errorf("late results = %q, want %q", late, want)
			}
			before := len(r.read().Entries())
			if again := r.resume(); again.n != 0 || len(again.s.Entries()) != before {
				t.Errorf("the next resume handed over %d and wrote %d entries, want nothing", again.n, len(again.s.Entries())-before)
			}
		})
	}
}

// An approval answered as inputs arrive: each is reported once, before
// its item, one event at a time, and recorded once. Meant for -race.
func TestAnApprovalAnsweredAsInputsArrive(t *testing.T) {
	for i := range 100 {
		r := newLostRig(t, "own")
		r.calls = callsModel{"work", "gate"}
		var (
			mu     sync.Mutex
			inside atomic.Bool
			events []string
		)
		r.watch = func(_ context.Context, ev agentturn.Event) error {
			if !inside.CompareAndSwap(false, true) {
				t.Error("two events at once")
			}
			defer inside.Store(false)
			mu.Lock()
			defer mu.Unlock()
			switch e := ev.(type) {
			case *agentturn.Queued:
				events = append(events, "queued "+inputName(e.Item))
			case *agentturn.ItemEnd:
				if name := inputName(e.Item); name != "" {
					events = append(events, "item "+name)
				}
			}
			return nil
		}
		rec, a := r.start()
		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); close(r.release) }()
		go func() { defer wg.Done(); a.Steer(openresponses.UserText("steered")) }()
		go func() {
			defer wg.Done()
			if _, err := a.Resume(r.ctx, agentturn.Approve("call_gate")); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()
		r.must(a.WaitForTasks(r.ctx))
		// A run for whatever no run has taken.
		_, err := a.Prompt(r.ctx, openresponses.UserText("and?"))
		r.must(err)
		r.must(a.WaitForTasks(r.ctx))

		mu.Lock()
		got := slices.Clone(events)
		mu.Unlock()
		for _, name := range []string{"steered", "late"} {
			q, it := slices.Index(got, "queued "+name), slices.Index(got, "item "+name)
			if q < 0 || it < q || count(got, "queued "+name) != 1 || count(got, "item "+name) != 1 {
				t.Fatalf("try %d: events = %q, want %s queued once, then its item once", i, got, name)
			}
		}
		s := r.read()
		var queued []*agentsession.QueuedEntry
		for _, e := range s.Entries() {
			if q, ok := e.(*agentsession.QueuedEntry); ok && inputName(q.Item) != "" {
				queued = append(queued, q)
			}
		}
		seen := map[string]int{}
		for _, q := range queued {
			seen[inputName(q.Item)] += len(taken(s, q.ID))
		}
		// An entry a run end closed is written again, and one is taken.
		if seen["steered"] != 1 || seen["late"] != 1 {
			t.Fatalf("try %d: items naming a queued entry = %v, want one of each", i, seen)
		}
		rec.Attach(a)
		_, _ = a.CloseTasks(r.ctx)
		if t.Failed() {
			return
		}
	}
}

// inputName names the two inputs of the race: the message steered and the
// task's late result.
func inputName(item openresponses.Item) string {
	if _, ok := agentsession.LateOf(item); ok {
		return "late"
	}
	if m, ok := item.(*openresponses.Message); ok && m.Text() == "steered" {
		return "steered"
	}
	return ""
}

func count(all []string, s string) (n int) {
	for _, v := range all {
		if v == s {
			n++
		}
	}
	return n
}

// queueFails refuses the next queued entry, once armed.
type queueFails struct {
	*agentsession.MemoryStore
	armed atomic.Bool
}

var errStoreFull = errors.New("the store is full")

func (s *queueFails) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	if _, ok := e.(*agentsession.QueuedEntry); ok && s.armed.CompareAndSwap(true, false) {
		return "", errStoreFull
	}
	return s.MemoryStore.Append(ctx, id, e)
}

// A write that fails while the approval waits is the answer's run to tell:
// it fails at its start with the calls still pending, and the next one
// runs them, with the input on the record once.
func TestAFailedWriteWhileAnApprovalWaitsIsToldByTheNextRun(t *testing.T) {
	r := newLostRig(t, "far")
	r.calls = callsModel{"work", "gate"}
	store := &queueFails{MemoryStore: r.store.MemoryStore}
	rec, s, err := session.Start(r.ctx, store, agentsession.Header{})
	r.must(err)
	r.id = s.ID()
	a := r.agent(rec)
	_, err = a.Prompt(r.ctx, openresponses.UserText("go"))
	r.must(err)
	store.armed.Store(true)
	r.far.complete()
	if err := a.WaitForTasks(r.ctx); !errors.Is(err, errStoreFull) {
		t.Fatalf("WaitForTasks = %v, want the write's error", err)
	}
	r.queuedEntries(0, true)

	end, err := a.Resume(r.ctx, agentturn.Approve("call_gate"))
	if !errors.Is(err, errStoreFull) || end == nil || end.Reason != agentturn.ReasonError {
		t.Fatalf("Resume = %+v, %v; want the write's error", end, err)
	}
	if pending := a.State().Pending; len(pending) != 1 || pending[0].Call.CallID != "call_gate" {
		t.Fatalf("pending = %v, want the gate call still", pending)
	}
	_, err = a.Resume(r.ctx, agentturn.Approve("call_gate"))
	r.must(err)
	_, err = a.Prompt(r.ctx, openresponses.UserText("and?"))
	r.must(err)
	appended, _ := lateEntries(r.read())
	if len(appended) != 1 {
		t.Fatalf("%d late results appended, want 1", len(appended))
	}
	if out := appended[0].Item.(*openresponses.FunctionCallOutput); out.Output.Text != "the answer" {
		t.Errorf("late result = %q, want the task's", out.Output.Text)
	}
}

// An input whose write failed is not reported again, and the recorder
// writes it with its next queued write.
func TestAnInputWhoseWriteFailedIsWrittenWithTheNext(t *testing.T) {
	r := newLostRig(t, "far")
	r.calls = callsModel{"gate"}
	store := &queueFails{MemoryStore: r.store.MemoryStore}
	rec, s, err := session.Start(r.ctx, store, agentsession.Header{})
	r.must(err)
	r.id = s.ID()
	a := r.agent(rec)
	_, err = a.Prompt(r.ctx, openresponses.UserText("go"))
	r.must(err)

	store.armed.Store(true)
	a.Steer(openresponses.UserText("one"))
	if err := a.WaitForTasks(r.ctx); !errors.Is(err, errStoreFull) {
		t.Fatalf("WaitForTasks = %v, want the write's error", err)
	}
	r.queuedEntries(0, true)
	a.Steer(openresponses.UserText("two"))
	var got []string
	for _, q := range r.queuedEntries(2, false) {
		got = append(got, q.Item.(*openresponses.Message).Text())
	}
	if !slices.Equal(got, []string{"one", "two"}) {
		t.Errorf("queued = %q, want one and two", got)
	}
}

// A compaction or a rewind made in the live process while the input waits,
// then a death: the resumed session hands the input over once.
func TestAWaitingInputSurvivesACompactionOrARewindAndADeath(t *testing.T) {
	compaction := func(r *lostRig, rec *session.Recorder, a *agentturn.Agent) {
		tr := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(1), compact.WithKeepLast(1), compact.WithMinFold(0),
			compact.WithEstimator(func(openresponses.Items) int { return 100 }), compact.WithOnFold(rec.Fold))
		_, err := tr.Transform(r.ctx, a.State().Transcript)
		r.must(err)
		if !slices.ContainsFunc(r.read().Entries(), func(e agentsession.Entry) bool {
			_, ok := e.(*agentsession.CompactionEntry)
			return ok
		}) {
			r.t.Fatal("nothing was compacted")
		}
	}
	// rewind moves to the entry the queued one follows, where the call
	// still waits, and back to the first, before the call was made.
	rewind := func(before bool) func(*lostRig, *session.Recorder, *agentturn.Agent) {
		return func(r *lostRig, rec *session.Recorder, a *agentturn.Agent) {
			s := r.read()
			var to string
			for _, e := range s.Path(s.Leaf()) {
				if _, ok := e.(*agentsession.QueuedEntry); ok {
					break
				}
				ie, ok := e.(*agentsession.ItemEntry)
				if before && ok {
					to = ie.ID
					break
				}
				to = e.Base().ID
			}
			r.must(session.MoveTo(r.ctx, a, rec, to))
			if got := len(a.State().Pending); (got == 0) != before {
				r.t.Fatalf("%d calls pending after the rewind", got)
			}
		}
	}
	for _, tc := range []struct {
		name string
		move func(*lostRig, *session.Recorder, *agentturn.Agent)
	}{
		{"a compaction", compaction},
		{"a rewind to where the call waits", rewind(false)},
		{"a rewind to before the call", rewind(true)},
	} {
		for _, in := range waitingInputs() {
			t.Run(tc.name+"/"+in.name, func(t *testing.T) {
				r, rec, first := waits(t, in)
				r.queuedEntries(1, in.settled)
				tc.move(r, rec, first)
				r.store.dead.Store(true)
				_, _ = first.CloseTasks(r.ctx)

				n := r.resume()
				r.goOn(n)
				s := r.read()
				var got []string
				for _, e := range s.Path(s.Leaf()) {
					ie, ok := e.(*agentsession.ItemEntry)
					if !ok {
						continue
					}
					if out, ok := ie.Item.(*openresponses.FunctionCallOutput); ok {
						if _, late := agentsession.LateOf(out); late {
							got = append(got, out.Output.Text)
						}
					}
					if m, ok := ie.Item.(*openresponses.Message); ok && m.Text() == "also this" {
						got = append(got, m.Text())
					}
				}
				want := []string{"also this"}
				if strings.Contains(in.name, "late result") {
					want = []string{"the answer"}
				}
				if !slices.Equal(got, want) {
					t.Errorf("the path holds %q, want %q", got, want)
				}
			})
		}
	}
}
