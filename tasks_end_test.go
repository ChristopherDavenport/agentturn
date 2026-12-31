package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// farDone is a task of another owner: it works until done closes, or is
// cancelled, and ends with the status it then has.
type farDone struct {
	once     sync.Once
	done     chan struct{}
	status   agenttool.TaskStatus
	onCancel agenttool.TaskStatus
}

func (f *farDone) ID() string            { return "far-1" }
func (f *farDone) Done() <-chan struct{} { return f.done }

func (f *farDone) end(status agenttool.TaskStatus) {
	f.once.Do(func() {
		f.status = status
		close(f.done)
	})
}

func (f *farDone) Cancel(context.Context) error {
	f.end(f.onCancel)
	return nil
}

func (f *farDone) State(context.Context) (agenttool.TaskState, error) {
	st := agenttool.TaskState{ID: f.ID(), Status: agenttool.TaskWorking}
	select {
	case <-f.done:
		st.Status = f.status
		if st.Status == agenttool.TaskCompleted {
			res := taskText("done")
			st.Result = &res
		}
	default:
	}
	return st, nil
}

// TestWhenATasksEndedRecordIsWritten: the ended record of a task a resume
// can ask after waits for the late result to be on the record, by the report
// every subscriber took or by RedeliverLate. Every other is written at once.
func TestWhenATasksEndedRecordIsWritten(t *testing.T) {
	refused := errors.New("refused")
	for _, tc := range []struct {
		name string
		// noResumer has the tool not find its tasks again.
		noResumer bool
		// resumed has the task found again by a resume, not started by a
		// call of this agent's.
		resumed bool
		// closes ends the task by closing the agent's tasks, which cancels
		// it, and cancelled is how it then ends.
		closes    bool
		cancelled agenttool.TaskStatus
		// subscribed has a subscriber that answers the late result's report
		// with reportErr.
		subscribed bool
		reportErr  error
		// redeliver sets Config.RedeliverLate, which answers redeliverErr.
		redeliver    bool
		redeliverErr error
		// drop drops what is queued before any run reports it.
		drop bool
		// want is what happened once the task's end was dealt with, and
		// after what a further run added.
		want, after []string
	}{
		{name: "the report is taken", subscribed: true, want: []string{"report", "ended"}},
		{name: "a resume found the task", resumed: true, subscribed: true, want: []string{"report", "ended"}},
		{name: "the report is refused", subscribed: true, reportErr: refused, want: []string{"report"}},
		{name: "the tool resumes nothing", noResumer: true, subscribed: true, want: []string{"ended", "report"}},
		{name: "nothing records items", closes: true, cancelled: agenttool.TaskCompleted, want: []string{"ended"}},
		{name: "cancelled by the close, told to nobody", closes: true, cancelled: agenttool.TaskCancelled, subscribed: true, want: []string{"ended"}},
		{name: "RedeliverLate takes it", closes: true, cancelled: agenttool.TaskCompleted, redeliver: true, want: []string{"redeliver", "ended"}},
		{name: "RedeliverLate refuses it", closes: true, cancelled: agenttool.TaskCompleted, redeliver: true, redeliverErr: refused, want: []string{"redeliver"}},
		{name: "queued until a run reports it", closes: true, cancelled: agenttool.TaskCompleted, subscribed: true, after: []string{"report", "ended"}},
		{name: "queued and dropped", closes: true, cancelled: agenttool.TaskCompleted, subscribed: true, drop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var mu sync.Mutex
			var got []string
			log := func(what string) {
				mu.Lock()
				defer mu.Unlock()
				got = append(got, what)
			}
			list := func() []string {
				mu.Lock()
				defer mu.Unlock()
				return slices.Clone(got)
			}
			far := &farDone{done: make(chan struct{}), onCancel: tc.cancelled}
			var opts []agenttool.Option
			if !tc.noResumer {
				opts = append(opts, agenttool.WithTaskResumer(func(context.Context, agenttool.Background) (agenttool.Task, error) { return far, nil }))
			}
			tool := agenttool.NewFunc("far", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
				res := taskText("started")
				res.Task = far
				return res, nil
			}, opts...)
			cfg := Config{Model: &taskModel{calls: []string{"far"}}, Tools: []agenttool.Tool{tool}, Tasks: true,
				ToolRecorder: func(_ context.Context, rec *agenttool.Record) error {
					var b agenttool.Background
					if rec.NS == agenttool.BackgroundNS && json.Unmarshal(rec.Data, &b) == nil && b.Phase == agenttool.BackgroundEnded {
						log("ended")
					}
					return nil
				}}
			if tc.redeliver {
				cfg.RedeliverLate = func(context.Context, *Agent, ...openresponses.Item) error {
					log("redeliver")
					return tc.redeliverErr
				}
			}
			a := New(cfg)
			if tc.subscribed {
				a.Subscribe(func(_ context.Context, ev Event) error {
					if _, ok := ev.(*Queued); ok {
						log("report")
						return tc.reportErr
					}
					return nil
				})
			}
			if tc.resumed {
				started := agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: far.ID()}
				if err := a.ResumeTask(ctx, "call_far", tool, started); err != nil {
					t.Fatal(err)
				}
			} else if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			if tc.closes {
				if _, err := a.CloseTasksFunc(ctx, func(KeptTask) bool { return true }); err != nil {
					t.Fatal(err)
				}
			} else {
				far.end(agenttool.TaskCompleted)
				// The refused report is the delivery's error, not the wait's.
				_ = a.WaitForTasks(ctx)
			}
			if got := list(); !slices.Equal(got, tc.want) {
				t.Errorf("at the end: %q, want %q", got, tc.want)
			}
			if tc.drop {
				if items, err := a.DropQueued(ctx); err != nil || len(items) != 1 {
					t.Fatalf("DropQueued = %d items, %v; want the late result", len(items), err)
				}
				a.mu.Lock()
				if len(a.onReport) != 0 {
					t.Errorf("%d reports still waited for", len(a.onReport))
				}
				a.mu.Unlock()
			}
			if !tc.closes {
				return
			}
			before := len(list())
			if _, err := a.Prompt(ctx, openresponses.UserText("again")); err != nil {
				t.Fatal(err)
			}
			if got := list()[before:]; !slices.Equal(got, tc.after) {
				t.Errorf("after a further run: %q, want %q", got, tc.after)
			}
		})
	}
}
