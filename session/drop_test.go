package session

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// TestDroppedInputIsNotHandedBack pins the drop's record: the format
// owes a resume every queued entry no run end closed, so input
// agentturn.Agent.DropQueued took out of the queues must be written
// withdrawn, or a session resumed after a front's cancel hands it back.
// The recorder's Control writes it before DropQueued returns, and the
// agent's QueueDropped report writes it for a drop made on the agent
// itself; input queued again after the drop is owed as any other.
func TestDroppedInputIsNotHandedBack(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(context.Context, *Recorder, *agentturn.Agent) (openresponses.Items, error)
	}{
		{"recorded control", func(ctx context.Context, rec *Recorder, a *agentturn.Agent) (openresponses.Items, error) {
			var d agentturn.Dropper = rec.Control(a)
			return d.DropQueued(ctx)
		}},
		{"agent", func(ctx context.Context, _ *Recorder, a *agentturn.Agent) (openresponses.Items, error) {
			return a.DropQueued(ctx)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			cfg := agentturn.Config{Model: allCalls{}, ModelName: "m", MaxTurns: 1}
			a := agentturn.New(cfg)
			unsub := rec.Attach(a)
			ctl := rec.Control(a)
			if err := ctl.Queue(ctx, agentturn.QueueFollowUp, openresponses.UserText("then the docs")); err != nil {
				t.Fatal(err)
			}
			if err := ctl.Queue(ctx, agentturn.QueueSteer, openresponses.UserText("use tabs")); err != nil {
				t.Fatal(err)
			}
			dropped, err := tc.drop(ctx, rec, a)
			if err != nil {
				t.Fatal(err)
			}
			if len(dropped) != 2 {
				t.Fatalf("dropped %d items, want 2", len(dropped))
			}
			// Queued again after the drop, it is owed as any input.
			if err := ctl.Queue(ctx, agentturn.QueueFollowUp, openresponses.UserText("then the docs")); err != nil {
				t.Fatal(err)
			}
			unsub()

			q := deliveries(s)
			var ids []string
			for _, e := range s.Entries() {
				c, ok := e.(*agentsession.CustomEntry)
				if !ok || c.NS != DroppedNS {
					continue
				}
				var d Dropped
				if err := json.Unmarshal(c.Data, &d); err != nil {
					t.Fatal(err)
				}
				ids = append(ids, d.Queued...)
			}
			if len(ids) != 2 || ids[0] != q["use tabs"].ID {
				t.Errorf("dropped entries %v, want the steer's %s first, then the follow-up's", ids, q["use tabs"].ID)
			}

			rec, s, err = Resume(ctx, store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			opts, err := AgentOptions(s)
			if err != nil {
				t.Fatal(err)
			}
			b := agentturn.New(cfg, opts...)
			defer rec.Attach(b)()
			if n, _ := rec.Requeue(ctx, b); n != 1 {
				t.Errorf("Requeue handed back %d inputs after the restart, want the one queued after the drop", n)
			}
			verifyAll(t, s)
		})
	}
}
