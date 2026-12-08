package agent

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// TestDetachAsTask (PROTOTYPE, round 12): under a parent that takes
// tasks, a detached call hands back a task; the parent agent delivers
// the child's answer as the call's late result, under a trigger naming
// the call, and the WithDetach function is never called.
func TestDetachAsTask(t *testing.T) {
	release := make(chan struct{})
	child := New(agentturn.Config{Name: "worker", Model: gate{release}},
		WithDetach(func(callID string, _ *agentturn.RunEnd) {
			t.Errorf("WithDetach fn called for %s under a harness that takes tasks", callID)
		}))
	parent := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}, Tasks: true})
	var mu sync.Mutex
	var late []agentturn.TurnInput
	got := make(chan struct{}, 1)
	parent.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if ts, ok := ev.(*agentturn.TurnStart); ok {
			for _, in := range ts.Arrived {
				if in.Mode == agentturn.InputDeliver {
					mu.Lock()
					late = append(late, in)
					mu.Unlock()
					select {
					case got <- struct{}{}:
					default:
					}
				}
			}
		}
		return nil
	})
	end, err := parent.Prompt(context.Background(), openresponses.UserText("start it"))
	if err != nil {
		t.Fatal(err)
	}
	var out *openresponses.FunctionCallOutput
	for _, item := range end.Items {
		if o, ok := item.(*openresponses.FunctionCallOutput); ok {
			out = o
		}
	}
	if out == nil || !strings.Contains(out.Output.Text, "(task ") {
		t.Fatalf("the call's immediate output = %+v", out)
	}
	t.Logf("immediate output: %q", out.Output.Text)
	if n := len(parent.Tasks()); n != 1 {
		t.Fatalf("parent's running tasks = %d, want 1", n)
	}
	close(release)
	select {
	case <-got:
	case <-time.After(3 * time.Second):
		t.Fatal("the child's answer was never delivered to the parent")
	}
	mu.Lock()
	in := late[0]
	mu.Unlock()
	text := in.Item.(*openresponses.Message).Text()
	t.Logf("late result: trigger=%s ref=%s extra=%v text=%q", in.Trigger.Kind, in.Trigger.Ref, in.Trigger.Extra, text)
	if in.Trigger.Ref != out.CallID || !strings.Contains(text, out.CallID) || !strings.Contains(text, "completed") {
		t.Errorf("late result %+v does not name the call %s as completed", in, out.CallID)
	}
	if _, err := parent.CloseTasks(context.Background()); err != nil {
		t.Fatal(err)
	}
}
