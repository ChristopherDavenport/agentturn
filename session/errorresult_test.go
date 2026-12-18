package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// TestAnErrorResultsOutputIsRecordedAsSent pins that the output the loop
// appends for an error result is the item the record holds: marked
// is_error (agentsession format 0.27), its entry failed, and every
// request after it, which holds it, still verifies.
func TestAnErrorResultsOutputIsRecordedAsSent(t *testing.T) {
	cases := []struct {
		name string
		run  func(context.Context, echoArgs) (agenttool.Result, error)
		want bool
	}{
		{"an error result", func(context.Context, echoArgs) (agenttool.Result, error) {
			r := agenttool.Text("no such file")
			r.IsError = true
			return r, nil
		}, true},
		{"a Go error", func(context.Context, echoArgs) (agenttool.Result, error) {
			return agenttool.Result{}, errors.New("no such file")
		}, true},
		{"a success", func(context.Context, echoArgs) (agenttool.Result, error) { return agenttool.Text("fine"), nil }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			a := agentturn.New(agentturn.Config{Model: allCalls{}, ModelName: "m", Tools: []agenttool.Tool{agenttool.New("read", "", tc.run)}})
			defer rec.Attach(a)()
			if end, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
				t.Fatalf("prompt: %v, %+v", err, end)
			}
			c := callsOf(t, s)["read"]
			if c == nil || c.Output == nil {
				t.Fatalf("no output in %q", entryTypes(s))
			}
			if got := agentsession.IsErrorOf(c.Output.Item); got != tc.want {
				t.Errorf("is_error = %v on the recorded output, want %v", got, tc.want)
			}
			if c.Failed() != tc.want {
				t.Errorf("failed = %v, want %v", c.Failed(), tc.want)
			}
			// The loop's transcript holds the same marked item.
			var sent *openresponses.FunctionCallOutput
			for _, it := range a.State().Transcript {
				if o, ok := it.(*openresponses.FunctionCallOutput); ok {
					sent = o
				}
			}
			if sent == nil || openresponses.ItemIsError(sent) != tc.want {
				t.Errorf("transcript output = %#v, want is_error %v", sent, tc.want)
			}
			if n := verifyAll(t, s); n < 2 {
				t.Errorf("verified %d responses, want the one made after the output too", n)
			}
			if err := s.VerifyRecords(s.Leaf()); err != nil {
				t.Errorf("verify records: %v", err)
			}
		})
	}
}

// TestALateOutputOfAnErrorResultIsFailed: a task that ends with an error
// result, or a Go error, ends completed, its late output marked is_error
// and its entry failed. (A task that ends failed is not marked and its
// entry is failed too; no tool function can end one so, see
// TestALateOutputWhoseStatusIsFailedIsFailed.)
func TestALateOutputOfAnErrorResultIsFailed(t *testing.T) {
	cases := []struct {
		name       string
		end        func() (agenttool.Result, error)
		wantStatus string
		wantMarked bool
	}{
		{"an error result", func() (agenttool.Result, error) {
			r := agenttool.Text("Error: it broke")
			r.IsError = true
			return r, nil
		}, agentsession.LateCompleted, true},
		// agenttool ends a task function's Go error as an error result:
		// the task completed (no way yet to end one failed).
		{"a Go error", func() (agenttool.Result, error) { return agenttool.Result{}, errors.New("it broke") }, agentsession.LateCompleted, true},
		{"a success", func() (agenttool.Result, error) { return agenttool.Text("fine"), nil }, agentsession.LateCompleted, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			rec, s, err := Start(ctx, store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			tool := agenttool.NewFunc("slow", "slow work", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				return agenttool.RunAsTask(ctx, agenttool.Text("started"), func(context.Context) (agenttool.Result, error) { return tc.end() })
			})
			cfg := agentturn.Config{Model: allCalls{}, ModelName: "m", Tools: []agenttool.Tool{tool}, Tasks: true,
				ToolRecorder: rec.RecordFunc(), RedeliverLate: rec.Redeliver, PresentRequest: rec.PresentRequest}
			a := agentturn.New(cfg)
			rec.Attach(a)
			if end, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
				t.Fatalf("prompt: %v, %+v", err, end)
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			if err := a.WaitForTasks(wctx); err != nil {
				t.Fatal(err)
			}
			s, err = store.Open(ctx, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			e := lateEntry(t, s)
			l, _ := agentsession.LateOf(e.Item)
			wantStatus := tc.wantStatus
			if wantStatus == "" {
				wantStatus = agentsession.LateFailed
			}
			if l.Status != wantStatus {
				t.Errorf("late status = %q, want %q", l.Status, wantStatus)
			}
			if got := agentsession.IsErrorOf(e.Item); got != tc.wantMarked {
				t.Errorf("is_error = %v, want %v", got, tc.wantMarked)
			}
			if wantFailed := tc.wantMarked || wantStatus == agentsession.LateFailed; e.Failed != wantFailed {
				t.Errorf("entry failed = %v, want %v", e.Failed, wantFailed)
			}
			verifyWhole(t, s, store)
		})
	}
}

// TestALateOutputWhoseStatusIsFailedIsFailed: an agentturn.LateOutput of a
// task that ended failed carries no is_error mark, and its entry is
// still written failed.
func TestALateOutputWhoseStatusIsFailedIsFailed(t *testing.T) {
	g := newPresentedRig(t, &presenter{issuer: "echo"})
	ctx := context.Background()
	if end, err := g.a.Prompt(ctx, openresponses.UserText("go")); err != nil || end.Reason != agentturn.ReasonDone {
		t.Fatalf("prompt: %v, %+v", err, end)
	}
	var callID string
	for _, item := range g.a.State().Transcript {
		if c, ok := item.(*openresponses.FunctionCall); ok {
			callID = c.CallID
		}
	}
	tr := agentturn.CalleeTrigger(callID, "t1")
	late := agentturn.LateOutput(agentturn.LateResult{CallID: callID, Tool: "slow", State: agenttool.TaskState{ID: "t1", Status: agenttool.TaskFailed, Err: errors.New("it broke"), Message: "it broke"}, Trigger: tr})
	if err := g.rec.Redeliver(agentturn.ContextWithTrigger(ctx, tr), g.a, late); err != nil {
		t.Fatal(err)
	}
	if _, err := g.a.Continue(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := g.store.Open(ctx, g.s.ID())
	if err != nil {
		t.Fatal(err)
	}
	e := lateEntry(t, s)
	if agentsession.IsErrorOf(e.Item) {
		t.Errorf("a failed task's late output is marked is_error")
	}
	if !e.Failed {
		t.Errorf("entry failed = false, want true")
	}
	verifyWhole(t, s, g.store)
}
