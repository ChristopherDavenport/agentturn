package session

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// TestReplayAnswersAndOpenTasks pins agenttool RFC 0002's "Replay and
// resume" rule: a call that may have run and started a task is not run
// again, though its tool says replay is safe, whether or not its task
// ended, and OpenTasks lists the tasks no record ends, with the Ref of
// the latest started record; a call with no task record is run again as
// before.
func TestReplayAnswersAndOpenTasks(t *testing.T) {
	const (
		notRun = "[task t1 was started before the session stopped; its result follows as a message]"
		reason = "not run again: started as task t1"
	)
	cases := []struct {
		name       string
		records    []agenttool.Background
		wantOutput string // "" for an approval
		wantReason string
		wantOpen   bool
		wantRef    string
	}{
		{
			name:       "no record",
			wantReason: agentturn.RunAgainSafeReason,
		},
		{
			name:       "a record of another kind",
			records:    []agenttool.Background{{Phase: agenttool.BackgroundStarted, Kind: "process", ID: "p1"}},
			wantReason: agentturn.RunAgainSafeReason,
		},
		{
			name:       "started",
			records:    []agenttool.Background{t1Record(agenttool.BackgroundStarted, "")},
			wantOutput: notRun,
			wantReason: reason,
			wantOpen:   true,
		},
		{
			name: "started again with a ref",
			records: []agenttool.Background{
				t1Record(agenttool.BackgroundStarted, ""),
				t1Record(agenttool.BackgroundStarted, `{"job":"j-9"}`),
			},
			wantOutput: notRun,
			wantReason: reason,
			wantOpen:   true,
			wantRef:    `{"job":"j-9"}`,
		},
		{
			name: "started and ended",
			records: []agenttool.Background{
				t1Record(agenttool.BackgroundStarted, `{"job":"j-9"}`),
				t1Record(agenttool.BackgroundEnded, ""),
			},
			wantOutput: notRun,
			wantReason: reason,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, id, tools := crashedTaskSession(t, tc.records)
			_, s, err := Resume(context.Background(), store, id)
			if err != nil {
				t.Fatal(err)
			}
			answers, err := ReplayAnswers(context.Background(), s, tools)
			if err != nil {
				t.Fatal(err)
			}
			if len(answers) != 1 {
				t.Fatalf("answers = %+v, want one", answers)
			}
			ans := answers[0]
			switch {
			case tc.wantOutput == "" && ans.Output != nil:
				t.Errorf("output = %q, want an approval", ans.Output.Output.Text)
			case tc.wantOutput != "" && ans.Output == nil:
				t.Errorf("answer approves running the call again, want output %q", tc.wantOutput)
			case tc.wantOutput != "" && ans.Output.Output.Text != tc.wantOutput:
				t.Errorf("output = %q, want %q", ans.Output.Output.Text, tc.wantOutput)
			}
			if ans.Reason != tc.wantReason {
				t.Errorf("reason = %q, want %q", ans.Reason, tc.wantReason)
			}

			open, err := OpenTasks(s)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.wantOpen {
				if len(open) != 0 {
					t.Errorf("OpenTasks = %+v, want none", open)
				}
				return
			}
			if len(open) != 1 {
				t.Fatalf("OpenTasks = %+v, want one", open)
			}
			o := open[0]
			if o.CallID != ans.CallID || o.Tool != "fetch" || o.Started.ID != "t1" || string(o.Started.Ref) != tc.wantRef {
				t.Errorf("OpenTasks = %+v, want call %s, tool fetch, task t1, ref %q", o, ans.CallID, tc.wantRef)
			}
		})
	}
}

// crashedTaskSession records a run whose one call, of a tool that says
// replay is safe, writes records and is then cut before its output, and
// returns the store, the session's ID and the tools.
func crashedTaskSession(t *testing.T, records []agenttool.Background) (agentsession.Store, string, []agenttool.Tool) {
	t.Helper()
	started := make(chan struct{}, 1)
	fetch := agenttool.New("fetch", "", func(ctx context.Context, _ echoArgs) (string, error) {
		for _, b := range records {
			if err := agenttool.WriteRecord(ctx, b); err != nil {
				return "", err
			}
		}
		started <- struct{}{}
		<-ctx.Done()
		return "", ctx.Err()
	}, agenttool.WithReplay(func(context.Context, json.RawMessage) agenttool.Replay { return agenttool.ReplaySafe }))
	tools := []agenttool.Tool{fetch}

	store := agentsession.NewMemoryStore()
	rec, s, err := Start(context.Background(), store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: allCalls{}, Tools: tools, ToolRecorder: rec.RecordFunc()})
	detach := rec.Attach(a)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.Prompt(context.Background(), openresponses.UserText("go"))
	}()
	<-started
	// Detaching before the abort leaves the run cut as a crash leaves it.
	detach()
	a.Abort()
	<-done
	var n int
	for _, e := range s.Path(s.Leaf()) {
		if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == agenttool.BackgroundNS && c.CallID != "" {
			n++
		}
	}
	if n != len(records) {
		t.Fatalf("path holds %d background records, want %d", n, len(records))
	}
	return store, s.ID(), tools
}

// t1Record is a record of task t1 in phase, carrying ref when it is
// not empty.
func t1Record(phase, ref string) agenttool.Background {
	b := agenttool.Background{Phase: phase, Kind: agenttool.BackgroundKindTask, ID: "t1", At: time.Now().UTC()}
	if ref != "" {
		b.Ref = json.RawMessage(ref)
	}
	return b
}
