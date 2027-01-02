package session

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// TestReadLeftOfARecord reads records written entry by entry: the run,
// whether the model had said all it had to in it, and the inputs owed. What
// [Resume] then does with a record is held to [ReadLeft] on the records of
// the kill tests.
func TestReadLeftOfARecord(t *testing.T) {
	const (
		done  = agentsession.ReasonDone
		cut   = "cut"
		wrong = agentsession.ReasonError
	)
	user := func() agentsession.Entry { return agentsession.NewItemEntry(openresponses.UserText("go")) }
	said := func(response string) agentsession.Entry {
		e := agentsession.NewItemEntry(&openresponses.Message{Role: openresponses.RoleAssistant, Content: []openresponses.Content{&openresponses.OutputText{Text: "said"}}})
		e.ResponseID = response
		return e
	}
	call := func(response string) agentsession.Entry {
		e := agentsession.NewItemEntry(&openresponses.FunctionCall{CallID: "c1", Name: "upper", Arguments: "{}"})
		e.ResponseID = response
		return e
	}
	// A call the filter kept from the model.
	appCall := func(response string) agentsession.Entry {
		data, err := json.Marshal(&openresponses.FunctionCall{CallID: "c2", Name: "upper", Arguments: "{}"})
		if err != nil {
			t.Fatal(err)
		}
		e := &agentsession.CustomEntry{NS: openresponses.ItemTypeFunctionCall, Data: data}
		id, _ := json.Marshal(response)
		setMember(&e.EntryBase, ResponseIDMember, id)
		return e
	}
	output := func() agentsession.Entry {
		return agentsession.NewItemEntry(&openresponses.FunctionCallOutput{CallID: "c1", Output: openresponses.FunctionCallOutputData{Text: "A"}})
	}
	response := func(id string, status openresponses.ResponseStatus) agentsession.Entry {
		return &agentsession.ResponseEntry{ResponseID: id, Status: status}
	}
	completed := func(id string) agentsession.Entry { return response(id, openresponses.ResponseStatusCompleted) }
	queued := func(text string) agentsession.Entry {
		return agentsession.NewQueued(openresponses.UserText(text), agentsession.ModeSteer)
	}

	tests := []struct {
		name    string
		entries []agentsession.Entry
		// end is how the run ended: "" for a run left open, cut for one
		// closed for a process that stopped, and a reason otherwise.
		end     string
		whole   bool
		pending int
		// note says that the last pending call carries the note of a cut
		// response.
		note bool
		// later follows the run's end, which then names the inputs
		// queued in entries as written again, none of them having been.
		later []agentsession.Entry
		// queued are the inputs owed, and resumed those after Resume
		// where they are not the same.
		queued, resumed []string
	}{
		{name: "done", entries: []agentsession.Entry{user(), said("r1"), completed("r1")}, end: done, whole: true},
		{name: "stopped", entries: []agentsession.Entry{user(), call("r1"), completed("r1"), output()}, end: agentsession.ReasonStopped, whole: true},
		{name: "failed after an answer", entries: []agentsession.Entry{user(), said("r1"), completed("r1")}, end: wrong},
		{name: "a call left waiting", entries: []agentsession.Entry{user(), call("r1"), completed("r1")}, end: agentsession.ReasonInputRequired, pending: 1},
		{name: "cut before any response", entries: []agentsession.Entry{user()}, end: cut},
		{name: "cut after the answer", entries: []agentsession.Entry{user(), said("r1"), completed("r1")}, end: cut, whole: true},
		{name: "open after the answer", entries: []agentsession.Entry{user(), said("r1"), completed("r1")}, whole: true},
		{name: "open after an answer of no items", entries: []agentsession.Entry{user(), completed("r1")}, whole: true},
		{name: "open after the answer to a call", entries: []agentsession.Entry{user(), call("r1"), completed("r1"), output(), said("r2"), completed("r2")}, whole: true},
		{name: "cut inside a response", entries: []agentsession.Entry{user(), said("r1")}},
		{name: "open inside a response that made a call", entries: []agentsession.Entry{user(), call("r1")}, pending: 1, note: true},
		// A response that completed made all the calls it had to.
		{name: "open after a call", entries: []agentsession.Entry{user(), call("r1"), completed("r1")}, pending: 1},
		{name: "cut after a call", entries: []agentsession.Entry{user(), call("r1"), completed("r1")}, pending: 1},
		{name: "cut after a call's output", entries: []agentsession.Entry{user(), call("r1"), completed("r1"), output()}},
		// A kept call with no kept output is pending as any call is, and
		// the run that made it is not whole.
		{name: "cut after a call kept from the model", entries: []agentsession.Entry{user(), appCall("r1"), said("r1"), completed("r1")}, pending: 1},
		{name: "cut after an input that followed the answer", entries: []agentsession.Entry{user(), said("r1"), completed("r1"), user()}},
		{name: "cut after a failed response", entries: []agentsession.Entry{user(), said("r1"), response("r1", openresponses.ResponseStatusFailed)}},
		{name: "cut after an incomplete response", entries: []agentsession.Entry{user(), said("r1"), response("r1", openresponses.ResponseStatusIncomplete)}},
		// Only a writer that skipped Resume, or one an append failed for,
		// accepts an input before the copies of those the end names. The
		// record is append-only, so Resume writes the copy after it.
		{name: "an input accepted before the copies were written", entries: []agentsession.Entry{user(), said("r1"), completed("r1"), queued("x")}, end: done, whole: true,
			later: []agentsession.Entry{queued("y")}, queued: []string{"x", "y"}, resumed: []string{"y", "x"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := agentsession.NewMemoryStore()
			s, err := store.Create(ctx, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			entries := append([]agentsession.Entry{agentsession.NewRunStart("run_1", agentsession.SourceInput, "")}, tc.entries...)
			switch tc.end {
			case "":
			case cut:
				entries = append(entries, agentsession.NewRunEnd("run_1", agentsession.ReasonError, cutOffRef, nil))
			default:
				entries = append(entries, agentsession.NewRunEnd("run_1", tc.end, "", nil))
			}
			var waiting []string
			for _, e := range append(entries, tc.later...) {
				if end, ok := e.(*agentsession.RunEntry); ok && end.IsEnd() && tc.later != nil {
					setOwed(end, waiting)
				}
				id, err := store.Append(ctx, s.ID(), e)
				if err != nil {
					t.Fatal(err)
				}
				if _, ok := e.(*agentsession.QueuedEntry); ok {
					waiting = append(waiting, id)
				}
			}
			if s, err = store.Open(ctx, s.ID()); err != nil {
				t.Fatal(err)
			}
			got, err := ReadLeft(s)
			if err != nil {
				t.Fatal(err)
			}
			if texts := textsOf(got.Queued); !slices.Equal(texts, tc.queued) {
				t.Errorf("queued = %v, want %v", texts, tc.queued)
			}
			if got.Run == nil || got.Run.RunID() != "run_1" {
				t.Fatalf("run = %v", got.Run)
			}
			if open, wasCut := tc.end == "", tc.end == cut; got.Run.Open != open || got.Run.Cut != wasCut {
				t.Errorf("open %t cut %t, want %t %t", got.Run.Open, got.Run.Cut, open, wasCut)
			}
			if got.Run.Whole != tc.whole {
				t.Errorf("whole = %t, want %t", got.Run.Whole, tc.whole)
			}
			if len(got.Pending) != tc.pending || len(got.Tasks) != 0 {
				t.Errorf("pending %d tasks %d, want %d 0", len(got.Pending), len(got.Tasks), tc.pending)
			}
			if n := len(got.Pending); n > 0 {
				notes := got.Pending[n-1].Notes
				if has := len(notes) == 1 && isCutNote(notes[0]) && notes[0].CallID == "c1"; has != tc.note || !tc.note && len(notes) != 0 {
					t.Errorf("notes = %+v, want the cut note: %t", notes, tc.note)
				}
			}
			if tc.resumed == nil {
				return
			}
			if _, s, err = Resume(ctx, store, s.ID()); err != nil {
				t.Fatal(err)
			}
			if got, err = ReadLeft(s); err != nil {
				t.Fatal(err)
			}
			if texts := textsOf(got.Queued); !slices.Equal(texts, tc.resumed) {
				t.Errorf("queued after Resume = %v, want %v", texts, tc.resumed)
			}
		})
	}
}

// textsOf is the text of each queued message.
func textsOf(queued []*agentsession.QueuedEntry) []string {
	var out []string
	for _, q := range queued {
		out = append(out, q.Item.(*openresponses.Message).Text())
	}
	return out
}

// TestReadLeftOfNothingAndOfAFork: a session with no leaf leaves nothing,
// and a run that ended in a fork's prefix is the origin's.
func TestReadLeftOfNothingAndOfAFork(t *testing.T) {
	origin := agentsession.New(agentsession.Header{ID: "origin"})
	if got, err := ReadLeft(origin); err != nil || got.Run != nil || got.Pending != nil || got.Queued != nil || got.Tasks != nil {
		t.Fatalf("an empty session = %+v, %v", got, err)
	}
	add := func(e agentsession.Entry) string {
		t.Helper()
		id, err := origin.Append(e)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	add(agentsession.NewRunStart("run_1", agentsession.SourceInput, ""))
	inRun := add(agentsession.NewItemEntry(openresponses.UserText("go")))
	ended := add(agentsession.NewRunEnd("run_1", agentsession.ReasonDone, "", nil))

	for _, tc := range []struct {
		name, at string
		run      bool
	}{
		{name: "after the origin's run", at: ended},
		// Resume closes it, so it is the fork's to close.
		{name: "inside the origin's run", at: inRun, run: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fork, err := agentsession.Fork(origin, tc.at, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			got, err := ReadLeft(fork)
			if err != nil {
				t.Fatal(err)
			}
			if (got.Run != nil) != tc.run || got.Run != nil && !got.Run.Open {
				t.Fatalf("run = %+v, want an open one: %t", got.Run, tc.run)
			}
		})
	}
}

// A task that ended with its result nowhere, and that no record on the path
// started, as the call's interim output alone names it: Started names its ID.
// Resume queues the late output for it.
func TestReadLeftOfAnEndedTaskThePathDoesNotStart(t *testing.T) {
	ctx := context.Background()
	store := readStore(t)
	s, err := store.Create(ctx, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	ended, err := json.Marshal(agenttool.Background{Kind: agenttool.BackgroundKindTask, ID: "t1", Phase: agenttool.BackgroundEnded})
	if err != nil {
		t.Fatal(err)
	}
	call := agentsession.NewItemEntry(&openresponses.FunctionCall{CallID: "c1", Name: "upper", Arguments: "{}"})
	call.ResponseID = "r1"
	interim := &openresponses.FunctionCallOutput{CallID: "c1", Output: openresponses.FunctionCallOutputData{Text: "started"}}
	agentsession.MarkInterim(interim, "t1")
	for _, e := range []agentsession.Entry{
		agentsession.NewRunStart("run_1", agentsession.SourceInput, ""),
		agentsession.NewItemEntry(openresponses.UserText("go")),
		call,
		&agentsession.ResponseEntry{ResponseID: "r1", Status: openresponses.ResponseStatusCompleted},
		agentsession.NewItemEntry(interim),
		&agentsession.CustomEntry{NS: agenttool.BackgroundNS, CallID: "c1", Data: ended},
		agentsession.NewRunEnd("run_1", agentsession.ReasonDone, "", nil),
	} {
		if _, err := store.Append(ctx, s.ID(), e); err != nil {
			t.Fatal(err)
		}
	}
	if s, err = store.Open(ctx, s.ID()); err != nil {
		t.Fatal(err)
	}
	got, err := ReadLeft(s)
	if err != nil {
		t.Fatal(err)
	}
	want := LeftTask{OpenTask: OpenTask{CallID: "c1", Tool: "upper", Started: agenttool.Background{Kind: agenttool.BackgroundKindTask, ID: "t1"}}, Ended: true}
	if len(got.Tasks) != 1 || !reflect.DeepEqual(got.Tasks[0], want) {
		t.Errorf("tasks = %+v, want %+v", got.Tasks, want)
	}
}
