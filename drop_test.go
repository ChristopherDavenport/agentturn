package agentturn

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// TestDropQueuedEmptiesTheQueues pins what DropQueued drops from an
// idle agent: both queues, steers first, the items returned as given;
// the unreported Queued reports never reach a subscriber, a
// QueueDropped event does, and the next run takes nothing.
func TestDropQueuedEmptiesTheQueues(t *testing.T) {
	a := New(Config{Model: &echo.Adapter{}, MaxTurns: 3})
	var mu sync.Mutex
	var queued, dropped []openresponses.Items
	var inputs []TurnInput
	a.Subscribe(func(_ context.Context, ev Event) error {
		mu.Lock()
		defer mu.Unlock()
		switch e := ev.(type) {
		case *Queued:
			queued = append(queued, openresponses.Items{e.Item})
		case *QueueDropped:
			dropped = append(dropped, e.Items)
		case *TurnStart:
			for _, in := range e.Arrived {
				if in.Mode != InputPrompt {
					inputs = append(inputs, in)
				}
			}
		}
		return nil
	})
	follow, steer := openresponses.UserText("later"), openresponses.UserText("now")
	a.FollowUp(follow)
	a.Steer(steer)
	items, err := a.DropQueued(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[0] != steer || items[1] != follow {
		t.Fatalf("dropped %v, want the steer then the follow-up", items)
	}
	if st := a.State(); st.Steering != 0 || st.FollowUps != 0 {
		t.Fatalf("state after the drop: %+v", st)
	}
	if again, err := a.DropQueued(context.Background()); err != nil || again != nil {
		t.Fatalf("second drop = %v, %v; want nothing", again, err)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queued) != 0 {
		t.Errorf("queued reports %v for dropped items", queued)
	}
	if len(dropped) != 1 || len(dropped[0]) != 2 {
		t.Errorf("queue_dropped events %v, want one with both items", dropped)
	}
	if len(inputs) != 0 {
		t.Errorf("the next run took %v", inputs)
	}
}

// TestDropQueuedSettlesADelivery pins that a delivery waiting on the
// run in flight, whose items are dropped before the run takes them,
// is settled with ErrDropped and starts no run.
func TestDropQueuedSettlesADelivery(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	a := New(Config{Model: &echo.Adapter{}, MaxTurns: 3, BeforeModelCall: func(ctx context.Context, _ *openresponses.Request) error {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil
	}})
	var starts atomic.Int32
	a.Subscribe(func(_ context.Context, ev Event) error {
		if _, ok := ev.(*RunStart); ok {
			starts.Add(1)
		}
		return nil
	})
	done := make(chan *RunEnd, 1)
	go func() {
		end, _ := a.Prompt(context.Background(), openresponses.UserText("go"))
		done <- end
	}()
	<-entered
	d, err := a.Accept(context.Background(), openresponses.UserText("steer"))
	if err != nil {
		t.Fatal(err)
	}
	if items, err := a.DropQueued(context.Background()); err != nil || len(items) != 1 {
		t.Fatalf("drop = %v, %v", items, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	joined, end, err := d.Wait(ctx)
	if !errors.Is(err, ErrDropped) || joined || end != nil {
		t.Fatalf("delivery: joined %v, end %+v, err %v; want ErrDropped", joined, end, err)
	}
	close(release)
	if end := <-done; end == nil || end.Reason != ReasonDone {
		t.Fatalf("prompt end = %+v", end)
	}
	time.Sleep(50 * time.Millisecond)
	if n := starts.Load(); n != 1 {
		t.Errorf("%d runs started, want only the prompt's", n)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("%d model calls, want the prompt's one", n)
	}
}

// TestDropQueuedKeepsTheSteerSignalOfAWaitingTool pins that dropping
// only follow-ups leaves the steer signal a waiting tool holds: no
// steer was taken, so a later steer still reaches it.
func TestDropQueuedKeepsTheSteerSignalOfAWaitingTool(t *testing.T) {
	waiting := make(chan struct{})
	heard := make(chan struct{}, 1)
	var batches atomic.Int32
	wait := agenttool.New("wait", "", func(ctx context.Context, _ echoArgs) (string, error) {
		if batches.Add(1) > 1 {
			return "done", nil
		}
		ch := Steered(ctx)
		if ch == nil {
			return "", errors.New("no steer signal")
		}
		close(waiting)
		select {
		case <-ch:
			heard <- struct{}{}
			return "interrupted by a steer", nil
		case <-time.After(5 * time.Second):
			return "", errors.New("never heard the steer")
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	a := New(Config{Model: callsTwice{}, Tools: []agenttool.Tool{wait}})
	go func() {
		<-waiting
		a.FollowUp(openresponses.UserText("later"))
		if items, err := a.DropQueued(context.Background()); err != nil || len(items) != 1 {
			t.Errorf("drop = %v, %v; want the follow-up", items, err)
		}
		a.Steer(openresponses.UserText("stop waiting"))
	}()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-heard:
	default:
		t.Error("the waiting tool did not hear the steer made after the drop")
	}
}

// TestDropQueuedCountsOnlyOutsideReports pins the accounting of
// queuedOutside: a drop subtracts only the withdrawn reports whose
// accepts came from outside the subscribers, not every report it
// withdraws, so an outside report still owed keeps its count.
func TestDropQueuedCountsOnlyOutsideReports(t *testing.T) {
	a := New(Config{Model: &echo.Adapter{}})
	a.mu.Lock()
	// An outside steer a run has taken, its report still owed.
	a.queue(Trigger{}, QueueSteer, InputSteer, true, openresponses.Items{openresponses.UserText("taken")})
	a.takeSteer()
	// A subscriber's own follow-up, which the drop withdraws.
	a.queue(Trigger{}, QueueFollowUp, InputFollowUp, false, openresponses.Items{openresponses.UserText("inside")})
	a.mu.Unlock()
	if items, err := a.DropQueued(context.Background()); err != nil || len(items) != 1 {
		t.Fatalf("drop = %v, %v; want the follow-up", items, err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.queued) != 1 || a.queuedOutside != 1 {
		t.Errorf("after the drop: %d reports owed, %d outside; want 1 and 1", len(a.queued), a.queuedOutside)
	}
}
