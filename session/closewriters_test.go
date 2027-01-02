package session

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// gate holds the first open or write of a child session, once set.
type gate struct {
	at      string // "open" or "write"
	in, let chan struct{}
}

type gateStore struct {
	*deadStore
	root string
	gate atomic.Pointer[gate]
}

func (s *gateStore) hold(at, id string) {
	g := s.gate.Load()
	if g == nil || g.at != at || id == s.root || !s.gate.CompareAndSwap(g, nil) {
		return
	}
	close(g.in)
	<-g.let
}

func (s *gateStore) Open(ctx context.Context, id string) (*agentsession.Session, error) {
	s.hold("open", id)
	return s.deadStore.Open(ctx, id)
}

func (s *gateStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	s.hold("write", id)
	return s.deadStore.Append(ctx, id, e)
}

// cutFor is a parent and its agent tool's child, left by a process that died
// so that the call run again has a write to make on the child: the end of the
// run it cut, or, with owed, the copy of an input that end names.
func cutFor(t *testing.T, owed bool) (store *gateStore, childCfg agentturn.Config, call agenttool.Call) {
	t.Helper()
	ctx := context.Background()
	store = &gateStore{deadStore: &deadStore{Store: agentsession.NewMemoryStore()}}
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	root := s.ID()
	store.root = root
	var spawned *agentturn.Agent
	var steer atomic.Bool
	steer.Store(true)
	lookup := agenttool.New("lookup", "", func(context.Context, echoArgs) (string, error) {
		if steer.Swap(false) {
			spawned.Steer(openresponses.UserText("also X"))
		}
		return "FOUND", nil
	})
	childCfg = agentturn.Config{Name: "child", Description: "looks up", Model: steeredChild{}, ModelName: "m", Tools: []agenttool.Tool{lookup}}
	child := func(rec *Recorder) agenttool.Tool {
		return agent.New(childCfg, agent.WithRunContext(rec.ChildContext), agent.WithRecord(rec.ChildRecord),
			agent.WithSpawn(func(_ string, a *agentturn.Agent) { spawned = a }), agent.WithObserver(rec.Observe))
	}
	// The process dies at the append after the steer's queued entry.
	queued := false
	store.die = func(_ string, e agentsession.Entry) bool {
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
	store.revive(nil)

	rec, s, err = Resume(ctx, store, root)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := Pending(s)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending = %+v, %v", pending, err)
	}
	call = agenttool.Call{ID: pending[0].Call.CallID, IdempotencyKey: pending[0].IdempotencyKey}
	// The second hand-off, which the loop writes before it runs the call
	// again and ChildRecord is asked for the child.
	calls, err := s.PendingCalls(s.Leaf())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(ctx, root, agentsession.NewDispatch(call.ID, calls[0].Entry.ID).WithIdempotencyKey(call.IdempotencyKey)); err != nil {
		t.Fatal(err)
	}
	if owed {
		// A second process closes the child's run and dies at the copy.
		store.die = atCopy(1)
		_, _ = rec.ChildRecord(ctx, call, childCfg)
		if !store.dead {
			t.Fatal("the copy was not reached")
		}
		store.revive(nil)
	}
	return store, childCfg, call
}

// ChildRecord's own writes are the recorder's: Close waits for one under way,
// and none is made once it has returned.
func TestCloseAndChildRecord(t *testing.T) {
	for _, owed := range []bool{false, true} {
		for _, at := range []string{"open", "write"} {
			name := "a cut run, held at the " + at
			if owed {
				name = "an owed copy, held at the " + at
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				store, childCfg, call := cutFor(t, owed)
				rec, _, err := Resume(ctx, store, store.root)
				if err != nil {
					t.Fatal(err)
				}
				childID := agentsession.SubsessionID(store.root, call.ID)
				before := entryCount(t, store.deadStore, childID)
				g := &gate{at: at, in: make(chan struct{}), let: make(chan struct{})}
				store.gate.Store(g)
				done := make(chan error, 1)
				go func() {
					got, err := rec.ChildRecord(ctx, call, childCfg)
					if err == nil && got == nil {
						err = errors.New("no record of the child")
					}
					done <- err
				}()
				select {
				case <-g.in:
				case err := <-done:
					t.Fatalf("the child was not reached: call %+v: %v", call, err)
				}
				closed := make(chan struct{})
				go func() { rec.Close(); close(closed) }()
				if at == "open" {
					// Nothing is being written: Close does not wait.
					<-closed
					close(g.let)
					if err := <-done; !errors.Is(err, ErrRecorderClosed) {
						t.Errorf("err = %v, want ErrRecorderClosed", err)
					}
					if got := entryCount(t, store.deadStore, childID); got != before {
						t.Errorf("the child went from %d entries to %d after the close", before, got)
					}
					return
				}
				select {
				case <-closed:
					t.Error("Close returned with a write under way")
				case <-time.After(50 * time.Millisecond):
				}
				close(g.let)
				<-closed
				atClose := entryCount(t, store.deadStore, childID)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if got := entryCount(t, store.deadStore, childID); got != atClose || got == before {
					t.Errorf("the child held %d entries before, %d when Close returned, %d at the end", before, atClose, got)
				}
			})
		}
	}
}

// closingContext calls look each time the context is read.
type closingContext struct {
	context.Context
	look func()
}

func (c closingContext) Value(key any) any {
	c.look()
	return c.Context.Value(key)
}

// A writer that lets go of the lock before it writes, or between two writes,
// is refused what it has left to write once the recorder closes.
func TestCloseWhileAWriterLetsGo(t *testing.T) {
	two := []openresponses.Item{openresponses.UserText("one"), openresponses.UserText("two")}
	for _, tc := range []struct {
		name string
		// queued is how many queued entries are on the record when the
		// recorder closes.
		queued int
		write  func(context.Context, *Recorder, *agentturn.Agent) error
	}{
		{"between two inputs queued", 1, func(ctx context.Context, rec *Recorder, a *agentturn.Agent) error {
			return rec.Queue(ctx, a, agentturn.QueueFollowUp, two...)
		}},
		{"between two inputs redelivered", 1, func(ctx context.Context, rec *Recorder, a *agentturn.Agent) error {
			return rec.Redeliver(ctx, a, two...)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(context.Background(), store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m"})
			defer rec.Attach(a)()
			queued := func() (n, all int) {
				s, err := store.Open(context.Background(), s.ID())
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range s.Entries() {
					if _, ok := e.(*agentsession.QueuedEntry); ok {
						n++
					}
				}
				return n, len(s.Entries())
			}
			atClose, closed := -1, false
			ctx := closingContext{context.Background(), func() {
				if closed || !rec.mu.TryLock() {
					return
				}
				rec.mu.Unlock()
				if n, all := queued(); n >= tc.queued {
					closed, atClose = true, all
					rec.Close()
				}
			}}
			if err := tc.write(ctx, rec, a); !errors.Is(err, ErrRecorderClosed) {
				t.Errorf("err = %v, want ErrRecorderClosed", err)
			}
			if _, got := queued(); got != atClose {
				t.Errorf("%d entries at the close, %d after", atClose, got)
			}
		})
	}
}

// The agent's drop is done before its entry is written, without the lock: a
// close between the two refuses the entry, and the drop says so.
func TestCloseBetweenADropAndItsEntry(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m"})
	atClose := -1
	// Before the recorder's own subscriber, so it closes first.
	defer a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if _, ok := ev.(*agentturn.QueueDropped); ok {
			rec.Close()
			atClose = entryCount(t, store, s.ID())
		}
		return nil
	})()
	defer rec.Attach(a)()
	if err := rec.Queue(ctx, a, agentturn.QueueFollowUp, openresponses.UserText("one")); err != nil {
		t.Fatal(err)
	}
	items, err := rec.Control(a).DropQueued(ctx)
	if len(items) != 1 || !errors.Is(err, ErrRecorderClosed) {
		t.Errorf("dropped %d, err = %v, want one and ErrRecorderClosed", len(items), err)
	}
	if got := entryCount(t, store, s.ID()); got != atClose {
		t.Errorf("%d entries at the close, %d after", atClose, got)
	}
}

// What a run in progress meets when the recorder closes under it: the agent's
// own fails and its tool is not run, and the next Resume closes it as cut. A
// child's goes on, its tool run with nothing on the record.
func TestCloseUnderARun(t *testing.T) {
	for _, child := range []bool{false, true} {
		name := "the agent's"
		if child {
			name = "a child's"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			var ran []string
			work := agenttool.New("work", "", func(context.Context, echoArgs) (string, error) {
				ran = append(ran, "work")
				return "done", nil
			})
			atClose := map[string]int{}
			ids := []string{s.ID()}
			closing := agentturn.Config{Name: "child", Description: "works", Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{work},
				BeforeToolCall: func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
					rec.Close()
					for _, id := range ids {
						atClose[id] = entryCount(t, store, id)
					}
					return nil, nil
				}}
			cfg := closing
			if child {
				cfg = agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{
					agent.New(closing, agent.WithObserver(rec.Observe), agent.WithRunContext(rec.ChildContext),
						agent.WithSpawn(func(callID string, _ *agentturn.Agent) { ids = append(ids, agentsession.SubsessionID(s.ID(), callID)) })),
				}}
			}
			a := agentturn.New(cfg)
			defer rec.Attach(a)()
			end, _ := a.Prompt(ctx, openresponses.UserText("go"))
			if end == nil || end.Reason != agentturn.ReasonError || !errors.Is(end.Err, ErrRecorderClosed) {
				t.Fatalf("end = %+v", end)
			}
			want := []string(nil)
			if child {
				want = []string{"work"}
			}
			if !slices.Equal(ran, want) {
				t.Errorf("ran = %v, want %v", ran, want)
			}
			for id, n := range atClose {
				if got := entryCount(t, store, id); got != n {
					t.Errorf("session %s: %d entries at the close, %d after", id, n, got)
				}
			}
			_, s, err = Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			if got := lastEnd(t, s); got.Reason != agentsession.ReasonError || got.Ref != cutOffRef {
				t.Errorf("the run ends %s %q, want closed as cut", got.Reason, got.Ref)
			}
		})
	}
}
