package session

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/openresponses"
)

// leftSeen holds the shape of every prefix checked, so records that differ
// only in their IDs and times are read once.
var leftSeen sync.Map

// ReadsAsResumed has t, once it has passed, hold [ReadLeft] to [Resume] on
// every prefix of every record in store: what a kill after each write
// leaves. A test that builds records calls it with its store.
func ReadsAsResumed(t *testing.T, store *agentsession.MemoryStore) {
	t.Cleanup(func() {
		if t.Failed() {
			return
		}
		ctx := context.Background()
		for sum, err := range store.List(ctx, agentsession.ListFilter{}) {
			if err != nil {
				t.Error(err)
				return
			}
			s, err := store.Read(ctx, sum.Header.ID)
			if err != nil {
				t.Error(err)
				return
			}
			// A fork is read through its origin, which a prefix of the
			// fork alone does not have.
			if s.Header().Base == "" {
				checkPrefixes(t, s)
			}
		}
	})
}

// readStore is a memory store whose records [ReadsAsResumed] reads.
func readStore(t *testing.T) *agentsession.MemoryStore {
	store := agentsession.NewMemoryStore()
	ReadsAsResumed(t, store)
	return store
}

// ids are what differs between two records of the same shape.
var ids = regexp.MustCompile(`\d{4}-\d\d-\d\dT[\d:.]+(Z|[+-]\d\d:\d\d)|[0-9a-fA-F]{8}[0-9a-fA-F-]*`)

func checkPrefixes(t *testing.T, s *agentsession.Session) {
	ctx := context.Background()
	var file bytes.Buffer
	if err := agentsession.Write(&file, s); err != nil {
		t.Error(err)
		return
	}
	lines := strings.SplitAfter(strings.TrimRight(file.String(), "\n")+"\n", "\n")
	named := map[string]string{}
	shape := ""
	for n := 1; n < len(lines); n++ {
		if lines[n] == "" {
			continue
		}
		if n > 1 {
			shape += ids.ReplaceAllStringFunc(lines[n-1], func(id string) string {
				if _, ok := named[id]; !ok {
					named[id] = fmt.Sprint("#", len(named))
				}
				return named[id]
			})
		}
		if n == 1 {
			continue
		}
		if _, seen := leftSeen.LoadOrStore(shape, true); seen {
			continue
		}
		prefix := strings.Join(lines[:n], "")
		store := agentsession.NewMemoryStore()
		cut, err := store.Import(ctx, strings.NewReader(prefix), true)
		if err != nil {
			t.Errorf("import the first %d entries: %v", n-1, err)
			return
		}
		before, err := ReadLeft(cut)
		if err != nil {
			t.Errorf("read the first %d entries: %v\n%s", n-1, err, prefix)
			return
		}
		_, resumed, err := Resume(ctx, store, cut.ID())
		if err != nil {
			t.Errorf("resume the first %d entries: %v\n%s", n-1, err, prefix)
			return
		}
		after, err := ReadLeft(resumed)
		if err != nil {
			t.Errorf("read the first %d entries resumed: %v\n%s", n-1, err, prefix)
			return
		}
		if why := disagree(before, after); why != "" {
			t.Errorf("the first %d entries: %s\n%s", n-1, why, prefix)
			return
		}
	}
}

// disagree says how after, what a resumed record reads as, is not what
// before, the record read before the resume, said it would be; "" when it
// is.
func disagree(before, after Left) string {
	switch {
	case (before.Run == nil) != (after.Run == nil):
		return fmt.Sprintf("run %v, resumed %v", before.Run, after.Run)
	case before.Run == nil:
	case before.Run.RunID() != after.Run.RunID() || after.Run.Open:
		return fmt.Sprintf("run %s, resumed %s open %t", before.Run.RunID(), after.Run.RunID(), after.Run.Open)
	case after.Run.Cut != (before.Run.Cut || before.Run.Open):
		return fmt.Sprintf("run open %t cut %t, resumed cut %t", before.Run.Open, before.Run.Cut, after.Run.Cut)
	case before.Run.Whole != after.Run.Whole:
		return fmt.Sprintf("run whole %t, resumed %t", before.Run.Whole, after.Run.Whole)
	}
	if !reflect.DeepEqual(before.Pending, after.Pending) {
		return fmt.Sprintf("pending %s\nresumed %s", asJSON(before.Pending), asJSON(after.Pending))
	}
	var open []LeftTask
	var ended []string
	for _, task := range before.Tasks {
		if task.Ended {
			ended = append(ended, task.CallID)
		} else {
			open = append(open, task)
		}
	}
	if !reflect.DeepEqual(open, after.Tasks) {
		return fmt.Sprintf("tasks %s\nresumed %s", asJSON(before.Tasks), asJSON(after.Tasks))
	}
	// Each input again, under its own entry or a copy naming it, then the
	// late output of each task that had ended.
	var want, got []string
	for _, q := range before.Queued {
		want = append(want, q.ID)
	}
	for _, q := range after.Queued {
		id := q.ID
		var of string
		if !slices.Contains(want, id) && json.Unmarshal(q.Unknown[requeuesMember], &of) == nil {
			id = of
		}
		if _, late := agentsession.LateOf(q.Item); late && !slices.Contains(want, id) {
			id = "late " + q.Item.(*openresponses.FunctionCallOutput).CallID
		}
		got = append(got, id)
	}
	for _, call := range ended {
		want = append(want, "late "+call)
	}
	if !slices.Equal(want, got) {
		return fmt.Sprintf("queued %v, resumed %v", want, got)
	}
	return ""
}

func asJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}
