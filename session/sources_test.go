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
