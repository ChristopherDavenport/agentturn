package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// refusingTasks is a task capability that starts nothing.
type refusingTasks struct{}

func (refusingTasks) Start(context.Context, agenttool.TaskFunc) (agenttool.Task, error) {
	return nil, errors.New("no more tasks")
}

// TestDetachAsTask pins WithDetach under a harness that takes tasks
// (agenttool RFC 0002): the child's run is the task's work, the call
// returns with the task once the run has started, the run's end is the
// task's result, the task's cancellation cuts the child, and the
// WithDetach function is never called; under an agentturn parent with
// Config.Tasks, the child's answer comes back to the parent as the
// call's late result.
func TestDetachAsTask(t *testing.T) {
	cases := []struct {
		name string
		// cancel cancels the task rather than let the child answer.
		cancel     bool
		wantStatus agenttool.TaskStatus
		wantText   string
	}{
		{name: "the run's end is the task's result", wantStatus: agenttool.TaskCompleted, wantText: "do the thing"},
		{name: "cancelling the task cuts the child", cancel: true, wantStatus: agenttool.TaskCancelled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			child := New(agentturn.Config{Name: "worker", Model: gate{release}},
				WithDetach(func(callID string, _ *agentturn.RunEnd) {
					t.Errorf("WithDetach function called for %s under a harness that takes tasks", callID)
				}))
			var mu sync.Mutex
			var records []agenttool.Background
			rec := func(ctx context.Context, r *agenttool.Record) error {
				var b agenttool.Background
				if r.NS != agenttool.BackgroundNS || json.Unmarshal(r.Data, &b) != nil {
					return nil
				}
				if c, _ := agenttool.CallFrom(ctx); c.ID != "c1" {
					t.Errorf("record %+v filed beside call %q, want c1", b, c.ID)
				}
				mu.Lock()
				records = append(records, b)
				mu.Unlock()
				return nil
			}
			call := agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"do the thing"}`)}
			ctx := agenttool.ContextWithRecorder(agenttool.WithCall(context.Background(), call), rec)
			ctx = agenttool.ContextWithTasks(ctx, &agenttool.LocalTasks{})

			res, err := child.Execute(ctx, call)
			if err != nil {
				t.Fatal(err)
			}
			task := res.Task
			if task == nil {
				t.Fatalf("result %+v hands back no task", res)
			}
			info, ok := res.Details.(ChildInfo)
			if !ok || info.RunID == "" {
				t.Fatalf("details = %+v, want the child's run", res.Details)
			}
			if text := res.Output.Text; !strings.Contains(text, "task "+task.ID()) || !strings.Contains(text, info.RunID) {
				t.Errorf("output %q names neither the task %s nor the run %s", text, task.ID(), info.RunID)
			}

			if tc.cancel {
				if err := task.Cancel(context.Background()); err != nil {
					t.Fatal(err)
				}
			} else {
				close(release)
			}
			select {
			case <-task.Done():
			case <-time.After(3 * time.Second):
				t.Fatal("the task never ended")
			}
			st, err := task.State(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if st.Status != tc.wantStatus {
				t.Fatalf("task status = %s (%s), want %s", st.Status, st.Message, tc.wantStatus)
			}
			if tc.wantText != "" && (st.Result == nil || !strings.Contains(st.Result.Output.Text, tc.wantText)) {
				t.Errorf("task result = %+v, want the child's answer %q", st.Result, tc.wantText)
			}

			mu.Lock()
			defer mu.Unlock()
			if len(records) != 2 || records[0].Phase != agenttool.BackgroundStarted || records[1].Phase != agenttool.BackgroundEnded ||
				records[0].Kind != agenttool.BackgroundKindTask || records[0].ID != task.ID() {
				t.Errorf("records = %+v, want task %s started and ended", records, task.ID())
			}
		})
	}

	t.Run("a task that cannot start fails the call", func(t *testing.T) {
		child := New(agentturn.Config{Name: "worker", Model: gate{make(chan struct{})}},
			WithDetach(func(callID string, _ *agentturn.RunEnd) {
				t.Errorf("WithDetach function called for %s", callID)
			}))
		ctx := agenttool.ContextWithTasks(context.Background(), refusingTasks{})
		res, err := child.Execute(ctx, agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"x"}`)})
		if err == nil || !strings.Contains(err.Error(), "no more tasks") {
			t.Errorf("Execute = %+v, %v; want the Start error", res, err)
		}
		if res.Task != nil {
			t.Errorf("result hands back a task: %+v", res)
		}
	})
	t.Run("the parent delivers the child's answer", func(t *testing.T) {
		release := make(chan struct{})
		child := New(agentturn.Config{Name: "worker", Model: gate{release}},
			WithDetach(func(callID string, _ *agentturn.RunEnd) {
				t.Errorf("WithDetach function called for %s", callID)
			}))
		parent := agentturn.New(agentturn.Config{Model: &echo.Adapter{}, Tools: []agenttool.Tool{child}, Tasks: true})
		late := make(chan agentturn.TurnInput, 1)
		parent.Subscribe(func(_ context.Context, ev agentturn.Event) error {
			if ts, ok := ev.(*agentturn.TurnStart); ok {
				for _, in := range ts.Arrived {
					if in.Mode == agentturn.InputDeliver {
						select {
						case late <- in:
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
		if n := len(parent.Tasks()); n != 1 {
			t.Fatalf("parent's running tasks = %d, want 1", n)
		}
		close(release)
		var in agentturn.TurnInput
		select {
		case in = <-late:
		case <-time.After(3 * time.Second):
			t.Fatal("the child's answer never reached the parent")
		}
		// The delivered item is the call's late output: the child's answer
		// as it returned it, marked late and completed, for the call.
		got, ok := in.Item.(*openresponses.FunctionCallOutput)
		if !ok || in.Trigger.Ref != out.CallID || got.CallID != out.CallID {
			t.Fatalf("late result %+v is not a late output for the call %s", in, out.CallID)
		}
		if l, ok := openresponses.ItemLate(got); !ok || l.Status != openresponses.LateCompleted || l.Task == "" {
			t.Errorf("late output marked %+v, want completed with its task", l)
		}
		if in, ok := openresponses.ItemInterim(out); !ok || in.Task == "" {
			t.Errorf("the immediate output is not marked interim with the task: %+v", out)
		}
		if _, err := parent.CloseTasks(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}
