package session

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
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

// killStores are the stores a test dies in, and whether each is built
// around a memory store of its own, which its literal then takes from one
// whose records are read.
var killStores = map[string]bool{
	"deadStore": true, "cutStore": true, "linkCutStore": true, "openCounter": true,
	"endStore": true, "dyingStore": true, "gateStore": true,
}

// otherStores are the test stores with an Append of their own that no test
// dies in: they fail one write, or hold it, and go on.
var otherStores = map[string]bool{
	"failingCustomStore": true, "failingStore": true, "queueFails": true,
	"slowStore": true, "reopenStore": true, "moveStore": true,
	"failingNotice": true, "ctxStore": true,
}

// Every kill test is held to the comparison without asking for it: the
// records of each store a test dies in are [ReadsAsResumed]'s. A new store
// with an Append of its own is named above, and a new kill store takes
// readStore's memory.
func TestEveryKillStoreIsReadAsResumed(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	set := token.NewFileSet()
	for _, name := range files {
		file, err := parser.ParseFile(set, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, isFunc := decl.(*ast.FuncDecl)
			if isFunc && fn.Recv != nil && fn.Name.Name == "Append" {
				store := strings.TrimPrefix(types.ExprString(fn.Recv.List[0].Type), "*")
				if !killStores[store] && !otherStores[store] {
					t.Errorf("%s: %s has an Append and is in neither killStores nor otherStores", set.Position(fn.Pos()), store)
				}
			}
			// The memory stores this declaration has read.
			read := map[string]bool{"readStore(t)": true, "r.next()": true}
			ast.Inspect(decl, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok && len(call.Args) == 2 && strings.HasSuffix(types.ExprString(call.Fun), "ReadsAsResumed") {
					read[types.ExprString(call.Args[1])] = true
				}
				return true
			})
			ast.Inspect(decl, func(n ast.Node) bool {
				lit, ok := n.(*ast.CompositeLit)
				if !ok || lit.Type == nil || !killStores[types.ExprString(lit.Type)] {
					return true
				}
				for _, elt := range lit.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key := types.ExprString(kv.Key)
					if killStores[key] {
						// Its store is the one it embeds, checked there.
						return true
					}
					if key != "Store" && key != "MemoryStore" {
						continue
					}
					if value := types.ExprString(kv.Value); !read[value] {
						t.Errorf("%s: a %s over %s, whose records are not read: take readStore(t)", set.Position(lit.Pos()), types.ExprString(lit.Type), value)
					}
					return true
				}
				t.Errorf("%s: a %s with no store named", set.Position(lit.Pos()), types.ExprString(lit.Type))
				return true
			})
		}
	}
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
		if why := asResumed(ctx, store, cut); why != "" {
			t.Errorf("the first %d entries: %s\n%s", n-1, why, prefix)
			return
		}
		// A fork whose prefix is these entries and ends inside a run is
		// the fork's to close.
		if open, err := cut.OpenRun(cut.Leaf()); err != nil || open == nil {
			continue
		}
		store = agentsession.NewMemoryStore()
		if cut, err = store.Import(ctx, strings.NewReader(prefix), true); err != nil {
			t.Errorf("import the first %d entries: %v", n-1, err)
			return
		}
		fork, err := store.Create(ctx, agentsession.Header{Base: cut.Leaf(), ParentSession: cut.ID()})
		if err != nil {
			t.Errorf("fork after the first %d entries: %v\n%s", n-1, err, prefix)
			return
		}
		if why := asResumed(ctx, store, fork); why != "" {
			t.Errorf("a fork after the first %d entries: %s\n%s", n-1, why, prefix)
			return
		}
	}
}

// asResumed says how s reads otherwise once [Resume] has resumed it from
// store than it did before; "" when it reads as it said it would.
func asResumed(ctx context.Context, store *agentsession.MemoryStore, s *agentsession.Session) string {
	before, err := ReadLeft(s)
	if err != nil {
		return "read: " + err.Error()
	}
	_, resumed, err := Resume(ctx, store, s.ID())
	if err != nil {
		return "resume: " + err.Error()
	}
	after, err := ReadLeft(resumed)
	if err != nil {
		return "read resumed: " + err.Error()
	}
	return disagree(before, after, startedTasks(resumed.Path(resumed.Leaf())))
}

// disagree says how after, what a resumed record reads as, is not what
// before, the record read before the resume, said it would be; "" when it
// is. started are the tasks the resumed record's path says were started, by
// call.
func disagree(before, after Left, started map[string]agenttool.Background) string {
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
		if !task.Ended {
			open = append(open, task)
			continue
		}
		ended = append(ended, task.CallID)
		// The late output queued in its place is the task's: the call's,
		// the task's ID, its tool.
		want := lateOf{task.CallID, task.Started.ID, task.Tool}
		if !slices.ContainsFunc(after.Queued, func(q *agentsession.QueuedEntry) bool { return queuedLate(q) == want }) {
			return fmt.Sprintf("ended task %s\nresumed %s", asJSON(task), asJSON(after.Queued))
		}
		// And Started is the record that started it, or one naming its ID
		// alone where the path holds none.
		record, ok := started[task.CallID]
		if !ok || record.ID != task.Started.ID {
			record = agenttool.Background{Kind: agenttool.BackgroundKindTask, ID: task.Started.ID}
		}
		if !reflect.DeepEqual(task.Started, record) {
			return fmt.Sprintf("ended task %s: started %s, the path's %s", task.CallID, asJSON(task.Started), asJSON(record))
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

// lateOf is what a queued late output says of the task it ends.
type lateOf struct{ call, task, tool string }

func queuedLate(q *agentsession.QueuedEntry) lateOf {
	out, ok := q.Item.(*openresponses.FunctionCallOutput)
	if !ok || q.Trigger == nil {
		return lateOf{}
	}
	var task string
	_ = json.Unmarshal(q.Trigger.Unknown["task"], &task)
	return lateOf{out.CallID, task, q.Trigger.Source}
}

func asJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}
