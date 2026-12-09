package session

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
)

// TestOpenSources pins which watched sources a path leaves open: those
// whose latest session-scoped source record is a started one, in the
// order of each one's first started record.
func TestOpenSources(t *testing.T) {
	src := func(phase, id, consent string) agenttool.Background {
		return agenttool.Background{Phase: phase, Kind: agenttool.BackgroundKindSource, ID: id, Source: "watch " + id, Consent: consent}
	}
	type rec struct {
		call string // "" for the session's own
		b    agenttool.Background
	}
	cases := []struct {
		name    string
		records []rec
		want    []string // "id source consent"
	}{
		{name: "none"},
		{
			name:    "started",
			records: []rec{{b: src(agenttool.BackgroundStarted, "s1", agenttool.ConsentPerson)}},
			want:    []string{"s1 watch s1 person"},
		},
		{
			name: "started and ended",
			records: []rec{
				{b: src(agenttool.BackgroundStarted, "s1", "")},
				{b: src(agenttool.BackgroundEnded, "s1", "")},
			},
		},
		{
			name: "ended, then started again",
			records: []rec{
				{b: src(agenttool.BackgroundStarted, "s1", "")},
				{b: src(agenttool.BackgroundEnded, "s1", "")},
				{b: src(agenttool.BackgroundStarted, "s1", agenttool.ConsentPerson)},
			},
			want: []string{"s1 watch s1 person"},
		},
		{
			name: "first-started order",
			records: []rec{
				{b: src(agenttool.BackgroundStarted, "s2", "")},
				{b: src(agenttool.BackgroundStarted, "s1", "")},
				{b: src(agenttool.BackgroundStarted, "s3", "")},
				{b: src(agenttool.BackgroundEnded, "s1", "")},
			},
			want: []string{"s2 watch s2 ", "s3 watch s3 "},
		},
		{
			name: "a call's source record and a task record are not the session's sources",
			records: []rec{
				{call: "c1", b: src(agenttool.BackgroundStarted, "s1", "")},
				{b: agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t1"}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := agentsession.NewMemoryStore()
			r, s, err := Start(context.Background(), store, agentsession.Header{})
			if err != nil {
				t.Fatal(err)
			}
			for _, rc := range tc.records {
				if rc.call != "" {
					data, err := json.Marshal(rc.b)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := store.Append(context.Background(), s.ID(), &agentsession.CustomEntry{NS: agenttool.BackgroundNS, Data: data, CallID: rc.call}); err != nil {
						t.Fatal(err)
					}
					continue
				}
				ctx := agenttool.ContextWithRecorder(context.Background(), r.RecordFunc())
				if err := agenttool.WriteRecord(ctx, rc.b); err != nil {
					t.Fatal(err)
				}
			}
			_, s, err = Resume(context.Background(), store, s.ID())
			if err != nil {
				t.Fatal(err)
			}
			open, err := OpenSources(s)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, o := range open {
				if o.Started.ID != o.ID || o.Started.Phase != agenttool.BackgroundStarted {
					t.Errorf("open source %+v carries another record", o)
				}
				got = append(got, o.ID+" "+o.Source+" "+o.Consent)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("OpenSources = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestOpenSourcesOnALeftBranch: a source started on a branch the person
// has left is still open, since OpenSources reads the whole session.
func TestOpenSourcesOnALeftBranch(t *testing.T) {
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
	data, err := json.Marshal(agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindSource, ID: "s1", Source: "watch s1"})
	if err != nil {
		t.Fatal(err)
	}
	started, err := store.Append(ctx, s.ID(), &agentsession.CustomEntry{EntryBase: agentsession.EntryBase{Parent: fork}, NS: agenttool.BackgroundNS, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	other, err := store.Append(ctx, s.ID(), &agentsession.CustomEntry{EntryBase: agentsession.EntryBase{Parent: fork}, NS: "test", Data: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	// The person leaves the source's branch for the other.
	if err := store.SetHead(ctx, s.ID(), started, other); err != nil {
		t.Fatal(err)
	}
	_, s, err = Resume(ctx, store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range s.Path(s.Leaf()) {
		if e.Base().ID == started {
			t.Fatal("the source's started record is on the path; want it on the branch left")
		}
	}
	open, err := OpenSources(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(open) != 1 || open[0].ID != "s1" {
		t.Errorf("OpenSources = %+v, want s1 from the branch left", open)
	}
}

// TestEndLostSources: each open source gets one ended record, lost, and
// none is open after.
func TestEndLostSources(t *testing.T) {
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	r, s, err := Start(ctx, store, agentsession.Header{})
	if err != nil {
		t.Fatal(err)
	}
	wctx := agenttool.ContextWithRecorder(ctx, r.RecordFunc())
	for _, id := range []string{"s1", "s2", "s3"} {
		if err := agenttool.SourceStart(wctx, id, "watch "+id, ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := agenttool.SourceEnd(wctx, "s2", "stopped"); err != nil {
		t.Fatal(err)
	}
	r, s, err = Resume(ctx, store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	ended, err := EndLostSources(agenttool.WithCall(ctx, agenttool.Call{ID: "c1"}), s, r.RecordFunc())
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, o := range ended {
		ids = append(ids, o.ID)
	}
	if !slices.Equal(ids, []string{"s1", "s3"}) {
		t.Errorf("EndLostSources ended %q, want s1 and s3", ids)
	}
	_, s, err = Resume(ctx, store, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	lost := map[string]int{}
	for _, e := range s.Entries() {
		if b, ok := sourceRecord(e); ok && b.Phase == agenttool.BackgroundEnded && b.Reason == "lost: the session restarted" {
			lost[b.ID]++
		}
	}
	if lost["s1"] != 1 || lost["s3"] != 1 || len(lost) != 2 {
		t.Errorf("lost ended records = %v, want one each for s1 and s3", lost)
	}
	if open, err := OpenSources(s); err != nil || len(open) != 0 {
		t.Errorf("OpenSources after = %+v, %v; want none", open, err)
	}
}
