package session

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// TestADropWhileTheQueuedReportIsInFlight: a tool queues an input and
// drops it while the input's queued event is being delivered, before the
// recorder has seen it. A subscriber ahead of the recorder holds that
// event until the drop has returned, so the order does not depend on
// luck.
func TestADropWhileTheQueuedReportIsInFlight(t *testing.T) {
	queue := func(t *testing.T, ctx context.Context, c RecordedControl, item openresponses.Item) {
		if err := c.Queue(ctx, agentturn.QueueSteer, item); err != nil {
			t.Error(err)
		}
	}
	accept := func(t *testing.T, ctx context.Context, c RecordedControl, item openresponses.Item) {
		if _, err := c.Accept(ctx, item); err != nil {
			t.Error(err)
		}
	}
	type input func(*testing.T, context.Context, RecordedControl, openresponses.Item)
	for _, tc := range []struct {
		name string
		// first is the input whose report is held; second, when set, is
		// accepted after it and not reported before the drop.
		first, second input
		// again queues the first input anew after the drop, the very
		// item, while its first report is still held.
		again bool
		// said are the user messages the run ends with.
		said []string
	}{
		{name: "a steer", first: queue, said: []string{"go"}},
		{name: "a delivery", first: accept, said: []string{"go"}},
		{name: "a steer, and a delivery not yet reported", first: queue, second: accept, said: []string{"go"}},
		{name: "queued again after the drop", first: queue, again: true, said: []string{"go", "dropped"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			held, dropped := make(chan struct{}), make(chan struct{})
			item := openresponses.UserText("dropped")
			var a *agentturn.Agent
			acted := false
			tool := agenttool.New("upper", "uppercase", func(ctx context.Context, _ echoArgs) (string, error) {
				// The input queued again is answered by another call.
				if acted {
					return "A", nil
				}
				acted = true
				defer close(dropped)
				ctx = context.WithoutCancel(ctx)
				c := rec.Control(a)
				tc.first(t, ctx, c, item)
				select {
				case <-held:
				case <-time.After(10 * time.Second):
					t.Error("the queued event was not delivered while the tool ran")
					return "A", nil
				}
				n := 1
				if tc.second != nil {
					tc.second(t, ctx, c, openresponses.UserText("dropped too"))
					n++
				}
				if items, err := c.DropQueued(ctx); err != nil || len(items) != n {
					t.Errorf("dropped %d items, want %d: %v", len(items), n, err)
				}
				if tc.again {
					queue(t, ctx, c, item)
				}
				return "A", nil
			})
			a = agentturn.New(agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Tools: []agenttool.Tool{tool}})
			var once sync.Once
			defer a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
				if _, ok := ev.(*agentturn.Queued); ok {
					once.Do(func() {
						close(held)
						<-dropped
					})
				}
				return nil
			})()
			defer rec.Attach(a)()
			if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			if s, err = store.Open(ctx, s.ID()); err != nil {
				t.Fatal(err)
			}
			owed, err := s.PendingQueued(s.Leaf())
			if err != nil {
				t.Fatal(err)
			}
			if len(owed) != 0 {
				t.Errorf("the session owes %d inputs, want none", len(owed))
			}
			items, err := Transcript(s)
			if err != nil {
				t.Fatal(err)
			}
			var said []string
			for _, item := range items {
				if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser {
					said = append(said, m.Text())
				}
			}
			if !slices.Equal(said, tc.said) {
				t.Errorf("user messages = %q, want %q", said, tc.said)
			}
		})
	}
}
