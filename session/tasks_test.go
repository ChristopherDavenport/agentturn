package session

import (
	"context"
	"encoding/json"
	"slices"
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
		notRun = `[task "t1" was started before the session stopped; its result follows when the task ends]`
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

// branchedRecords starts a session, appends onFork on a branch off a
// fork entry, onPath on another, and leaves the leaf on the second.
func branchedRecords(t *testing.T, onFork, onPath []agentsession.Entry) *agentsession.Session {
	t.Helper()
	store, id := branchedStore(t, onFork, onPath)
	_, s, err := Resume(context.Background(), store, id)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// branchedStore is [branchedRecords] before anything resumes the session.
func branchedStore(t *testing.T, onFork, onPath []agentsession.Entry) (*agentsession.MemoryStore, string) {
	t.Helper()
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	_, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	fork, err := store.Append(ctx, s.ID(), &agentsession.CustomEntry{NS: "test", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	head := ""
	for _, list := range [][]agentsession.Entry{onFork, onPath} {
		parent := fork
		for _, e := range list {
			setParent(e, parent)
			if parent, err = store.Append(ctx, s.ID(), e); err != nil {
				t.Fatal(err)
			}
		}
		if head == "" {
			head = parent
		}
	}
	last := fork
	if len(onPath) > 0 {
		last = onPath[len(onPath)-1].Base().ID
	}
	if err := store.SetHead(ctx, s.ID(), head, last); err != nil {
		t.Fatal(err)
	}
	return store, s.ID()
}

func setParent(e agentsession.Entry, parent string) {
	switch e := e.(type) {
	case *agentsession.CustomEntry:
		e.Parent = parent
	case *agentsession.ItemEntry:
		e.Parent = parent
	}
}

func bgEntry(t *testing.T, callID string, b agenttool.Background) *agentsession.CustomEntry {
	t.Helper()
	data, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return &agentsession.CustomEntry{NS: agenttool.BackgroundNS, Data: data, CallID: callID}
}

// TestOpenTasksEndedOnAnotherBranch: a task whose call is on the path
// but whose ended record is on another branch is not open.
func TestOpenTasksEndedOnAnotherBranch(t *testing.T) {
	started := agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t1"}
	ended := agenttool.Background{Phase: agenttool.BackgroundEnded, Kind: agenttool.BackgroundKindTask, ID: "t1", Reason: "done"}
	other := agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t2"}
	// A cancel its owner refused ended nothing: the task is open still.
	refused := agenttool.Background{Phase: agentturn.BackgroundCancelRefused, Kind: agenttool.BackgroundKindTask, ID: "t2", Reason: "not taken"}
	call := &agentsession.ItemEntry{Item: &openresponses.FunctionCall{CallID: "c1", Name: "slow", Arguments: "{}"}}
	call2 := &agentsession.ItemEntry{Item: &openresponses.FunctionCall{CallID: "c2", Name: "slow", Arguments: "{}"}}
	s := branchedRecords(t,
		[]agentsession.Entry{bgEntry(t, "c1", ended)},
		[]agentsession.Entry{call, bgEntry(t, "c1", started), call2, bgEntry(t, "c2", other), bgEntry(t, "c2", refused)},
	)
	open, err := OpenTasks(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(open) != 1 || open[0].CallID != "c2" || open[0].Started.ID != "t2" {
		t.Errorf("OpenTasks = %+v, want only c2's t2", open)
	}
}

// TestOpenOffPath: work started on a branch the person left is listed;
// work ended there, work on the path, and sources are not.
func TestOpenOffPath(t *testing.T) {
	bg := func(phase, kind, id string) agenttool.Background {
		return agenttool.Background{Phase: phase, Kind: kind, ID: id}
	}
	call := &agentsession.ItemEntry{Item: &openresponses.FunctionCall{CallID: "c1", Name: "slow", Arguments: "{}"}}
	s := branchedRecords(t,
		[]agentsession.Entry{
			call,
			bgEntry(t, "c1", bg(agenttool.BackgroundStarted, agenttool.BackgroundKindTask, "t1")),
			bgEntry(t, "c1", bg(agentturn.BackgroundCancelRefused, agenttool.BackgroundKindTask, "t1")),
			bgEntry(t, "c1", bg(agenttool.BackgroundStarted, "process", "p1")),
			bgEntry(t, "c1", bg(agenttool.BackgroundStarted, "process", "p2")),
			bgEntry(t, "c1", bg(agenttool.BackgroundEnded, "process", "p2")),
			bgEntry(t, "c1", bg(agenttool.BackgroundStarted, agenttool.BackgroundKindSource, "s1")),
		},
		[]agentsession.Entry{
			bgEntry(t, "c3", bg(agenttool.BackgroundStarted, agenttool.BackgroundKindTask, "t3")),
		},
	)
	open, err := OpenOffPath(s)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, o := range open {
		got = append(got, o.CallID+" "+o.Tool+" "+o.Started.Kind+" "+o.Started.ID)
	}
	if want := []string{"c1 slow task t1", "c1 slow process p1"}; !slices.Equal(got, want) {
		t.Errorf("OpenOffPath = %q, want %q", got, want)
	}
	onPath, err := OpenTasks(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(onPath) != 1 || onPath[0].CallID != "c3" {
		t.Errorf("OpenTasks = %+v, want c3's alone", onPath)
	}
}

// TestATaskWhoseLateOutputIsHeldIsNotOpen: its ended record was never
// written, the process stopping first, and the result has arrived all the
// same, on the path or off it. A process of the call's is still listed.
func TestATaskWhoseLateOutputIsHeldIsNotOpen(t *testing.T) {
	started := func(kind, id string) agenttool.Background {
		return agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: kind, ID: id}
	}
	work := func(callID, task string) []agentsession.Entry {
		return []agentsession.Entry{
			&agentsession.ItemEntry{Item: &openresponses.FunctionCall{CallID: callID, Name: "slow", Arguments: "{}"}},
			bgEntry(t, callID, started(agenttool.BackgroundKindTask, task)),
			&agentsession.ItemEntry{Item: agentturn.LateOutput(agentturn.LateResult{CallID: callID, State: agenttool.TaskState{ID: task,
				Status: agenttool.TaskCompleted, Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "done"}}}})},
		}
	}
	// Read as it is: a resume would write the ended records.
	store, id := branchedStore(t, append(work("c1", "t1"), bgEntry(t, "c1", started("process", "p1"))), work("c2", "t2"))
	s, err := store.Read(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	onPath, err := OpenTasks(s)
	if err != nil || len(onPath) != 0 {
		t.Errorf("OpenTasks = %+v, %v; want none", onPath, err)
	}
	off, err := OpenOffPath(s)
	if err != nil || len(off) != 1 || off[0].Started.ID != "p1" {
		t.Errorf("OpenOffPath = %+v, %v; want the process alone", off, err)
	}
}

// TestResumeEndsADeliveredTaskOnce: a task that wrote its started record more
// than once, as one does that learns its Ref late, and whose late output is
// held with no ended record, gets one.
func TestResumeEndsADeliveredTaskOnce(t *testing.T) {
	started := agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t1"}
	store, id := branchedStore(t, []agentsession.Entry{&agentsession.CustomEntry{NS: "test", Data: json.RawMessage(`{}`)}}, []agentsession.Entry{
		&agentsession.ItemEntry{Item: &openresponses.FunctionCall{CallID: "c1", Name: "slow", Arguments: "{}"}},
		bgEntry(t, "c1", started),
		bgEntry(t, "c1", started),
		&agentsession.ItemEntry{Item: agentturn.LateOutput(agentturn.LateResult{CallID: "c1", State: agenttool.TaskState{ID: "t1",
			Status: agenttool.TaskCompleted, Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "done"}}}})},
	})
	for range 2 {
		_, s, err := Resume(context.Background(), store, id)
		if err != nil {
			t.Fatal(err)
		}
		ended := 0
		for _, e := range s.Entries() {
			if _, b, ok := taskRecord(e); ok && b.Phase == agenttool.BackgroundEnded {
				ended++
			}
		}
		if ended != 1 {
			t.Errorf("%d ended records, want 1", ended)
		}
	}
}

// TestOpenOffPathAfterAPartSweep: a sweep cut off after ending the first
// of a call's two works filed that ended record at the leaf, naming the
// call; the call is still off the path, and its second work is listed.
func TestOpenOffPathAfterAPartSweep(t *testing.T) {
	bg := func(phase, kind, id string) agenttool.Background {
		return agenttool.Background{Phase: phase, Kind: kind, ID: id}
	}
	call := &agentsession.ItemEntry{Item: &openresponses.FunctionCall{CallID: "c1", Name: "slow", Arguments: "{}"}}
	s := branchedRecords(t,
		[]agentsession.Entry{
			call,
			bgEntry(t, "c1", bg(agenttool.BackgroundStarted, agenttool.BackgroundKindTask, "t1")),
			bgEntry(t, "c1", bg(agenttool.BackgroundStarted, "process", "p1")),
		},
		[]agentsession.Entry{
			bgEntry(t, "c1", bg(agenttool.BackgroundEnded, agenttool.BackgroundKindTask, "t1")),
		},
	)
	open, err := OpenOffPath(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(open) != 1 || open[0].CallID != "c1" || open[0].Started.ID != "p1" {
		t.Errorf("OpenOffPath = %+v, want c1's p1 alone", open)
	}
}
