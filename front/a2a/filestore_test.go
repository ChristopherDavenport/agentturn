//go:build unix

package a2a

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// openStore opens the store in dir and closes it with the test.
func openStore(t *testing.T, dir string) *FileStore {
	t.Helper()
	s, err := OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// asKilled is a copy of s's directory as it is now, between two writes: what a
// program killed at this moment leaves.
func asKilled(t *testing.T, s *FileStore) string {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	left := filepath.Join(t.TempDir(), "left")
	if err := os.CopyFS(left, os.DirFS(s.dir)); err != nil {
		t.Fatal(err)
	}
	return left
}

// TestAFileStoreReadsBackWhatItKept pins that a store opened again over a
// directory has all that was kept there, one conversation's apart from
// another's, whatever its ID, and that each part is replaced alone.
func TestAFileStoreReadsBackWhatItKept(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	first := openStore(t, dir)
	said := agentturn.Transcript{openresponses.UserText("hello")}
	call := &openresponses.FunctionCall{CallID: "call-1", Name: "bash", Arguments: `{"command":"make"}`}
	asked := []Escalated{
		{Task: "t1", Call: call, Decision: &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "asks"}},
		{Task: "t1", Call: call, Decision: &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "rewrites", Args: json.RawMessage(`{"command":"x"}`)}},
	}
	const id = "../../c 1"
	for _, err := range []error{
		first.Save(ctx, id, said),
		first.SaveEscalated(ctx, id, asked),
		first.SaveWaiting(ctx, id, "t1"),
		first.SetSession(id, "s1"),
		first.SetSession("other", "s2"),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, claim := range []struct{ who, owner string }{{"alice", "alice"}, {"bob", "alice"}} {
		if owner, err := first.Claim(ctx, "task:t1", claim.who); err != nil || owner != claim.owner {
			t.Errorf("%s's claim = %q, %v, want %s's", claim.who, owner, err, claim.owner)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	again := openStore(t, dir)
	if got, err := again.Load(ctx, id); err != nil || len(got) != 1 || got[0].(*openresponses.Message).Text() != "hello" {
		t.Errorf("transcript = %+v, %v", got, err)
	}
	got, err := again.LoadEscalated(ctx, id)
	if err != nil || !reflect.DeepEqual(got, asked) {
		t.Errorf("escalated = %+v, %v, want %+v", got, err, asked)
	}
	if got, err := again.LoadWaiting(ctx, id); err != nil || got != "t1" {
		t.Errorf("waiting = %q, %v", got, err)
	}
	if got, err := again.Session(id); err != nil || got != "s1" {
		t.Errorf("session = %q, %v", got, err)
	}
	if owner, ok, err := again.Owner(ctx, "task:t1"); err != nil || !ok || owner != "alice" {
		t.Errorf("owner = %q %v, %v", owner, ok, err)
	}
	if owner, ok, err := again.Owner(ctx, "task:t2"); err != nil || ok || owner != "" {
		t.Errorf("a task nobody claimed: %q %v, %v", owner, ok, err)
	}
	if got, err := again.Load(ctx, "new"); err != nil || got != nil {
		t.Errorf("an unknown conversation = %+v, %v, want nil", got, err)
	}
}

// TestAFileStoreHoldsItsDirectory pins that one store at a time has a
// directory, that a store shut writes no more, and that the next sweeps what a
// write cut short left and keeps other accounts out.
func TestAFileStoreHoldsItsDirectory(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	first := openStore(t, dir)
	if fi, err := os.Stat(dir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("the directory's mode: %v, %v, want 0700", fi.Mode(), err)
	}
	if _, err := OpenFileStore(dir); !errors.Is(err, ErrStoreInUse) {
		t.Errorf("a second store: %v, want ErrStoreInUse", err)
	}
	half := filepath.Join(dir, conversationFiles, ".tmp-123")
	if err := os.WriteFile(half, []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	// As a process the program is starting has the lock's file, until it runs.
	child, err := syscall.Dup(int(first.lock.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(child)
	for range 2 {
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
	}
	openStore(t, dir)
	if _, err := os.Stat(half); err == nil {
		t.Error("a write cut short was left in place")
	}

	_, claimed := first.Claim(ctx, "task:t1", "alice")
	_, saved := first.Tasks().Save(ctx, &a2a.Task{ID: "t1"}, nil, nil, 0)
	for what, err := range map[string]error{"save": first.Save(ctx, "c", nil), "claim": claimed, "task": saved} {
		if !errors.Is(err, ErrStoreClosed) {
			t.Errorf("%s after Close: %v, want ErrStoreClosed", what, err)
		}
	}

	shut, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	shut.Close()
	if err := lockFile(shut); err == nil || errors.Is(err, ErrStoreInUse) {
		t.Errorf("a lock that fails for another reason: %v, want the system's error", err)
	}
}

// TestAFileStoreOpensOneMadeBefore pins the files' names and form: these are as
// dax v0.0.118 wrote them, whose store this was, and which has them on people's
// machines.
func TestAFileStoreOpensOneMadeBefore(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	for name, data := range map[string]string{
		"owners/9d9ca8997f19d50d8cfd8a3197368359fb88fe9712afaf45a56e385c0fecbbd8": "a2a",
		"conversations/d0f631ca1ddba8db3bcfcb9e057cdc98d0379f1bee00e75a545147a27dadd982.json": `{"context_id":"c1","session":"s1",` +
			`"transcript":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]},{"type":"function_call","call_id":"call-1","name":"bash","arguments":"{\"command\":\"make\"}"}],` +
			`"escalated":[{"task":"t1","call":{"type":"function_call","call_id":"call-1","name":"bash","arguments":"{\"command\":\"make\"}"},"decision":{"Action":2,"Reason":"asks","Terminate":false,"Args":null,"By":"","Note":"","Held":false,"Subject":"","DeclineText":""}}],"waiting":"t1"}`,
	} {
		file := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s := openStore(t, dir)
	if got, err := s.Load(ctx, "c1"); err != nil || len(got) != 2 || len(unanswered(got)) != 1 {
		t.Errorf("transcript = %+v, %v", got, err)
	}
	if got, err := s.LoadEscalated(ctx, "c1"); err != nil || len(got) != 1 || got[0].Decision.Reason != "asks" || got[0].Decision.Args != nil {
		t.Errorf("escalated = %+v, %v, want one call with no rewrite", got, err)
	}
	waiting, err := s.LoadWaiting(ctx, "c1")
	session, serr := s.Session("c1")
	owner, _, oerr := s.Owner(ctx, "context:c1")
	if err := errors.Join(err, serr, oerr); err != nil || waiting != "t1" || session != "s1" || owner != "a2a" {
		t.Errorf("waiting %q, session %q, owner %q, %v", waiting, session, owner, err)
	}
}

// TestAFileStoresTasksOutliveTheProgram pins what a caller finds after a
// restart, through the handler a program serves: the task it had, its own
// alone; a task that waited on it, which it can answer; and one that was under
// way, failed.
func TestAFileStoresTasksOutliveTheProgram(t *testing.T) {
	tokens := tokenAuth(map[string]string{"a-token": "alice", "b-token": "bob"})
	store := openStore(t, t.TempDir())
	exec := New(agentturn.Config{Model: callsThenDone{"remote"}}, WithAuthenticator(tokens),
		WithConversationStore(store), WithCallerTools(remoteTool))
	task := send(t, peer(t, exec, nil)("a-token"), userMessage("go"))
	ids := pendingIDs(t, task)

	exec = New(agentturn.Config{Model: callsThenDone{"remote"}}, WithAuthenticator(tokens),
		WithConversationStore(openStore(t, asKilled(t, store))), WithCallerTools(remoteTool))
	client := peer(t, exec, nil)
	alice, bob := client("a-token"), client("b-token")
	query := &a2a.TaskQueryParams{ID: task.ID}
	if _, err := bob.GetTask(t.Context(), query); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("bob's get: %v, want not found", err)
	}
	if got, err := alice.GetTask(t.Context(), query); err != nil || got.Status.State != a2a.TaskStateInputRequired || len(got.History) != len(task.History) {
		t.Fatalf("alice's get = %+v, %v, want the task as it was", got, err)
	}
	done := send(t, alice, a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.DataPart{Data: map[string]any{"type": "function_call_output", "call_id": ids[0], "output": "ran"}}))
	if done.ID != task.ID || done.Status.State != a2a.TaskStateCompleted {
		t.Errorf("after the answer: %s %s %q, want the task completed", done.ID, done.Status.State, taskText(done))
	}
}

// TestATaskUnderWayAtAKillHasFailed pins that a task nothing works on any more
// is not served as working for ever, and that its conversation goes on.
func TestATaskUnderWayAtAKillHasFailed(t *testing.T) {
	model := &blockingModel{Adapter: &echo.Adapter{}, entered: make(chan struct{}), release: make(chan struct{})}
	tokens, store := tokenAuth(map[string]string{"a-token": "alice"}), openStore(t, t.TempDir())
	alice := peer(t, New(agentturn.Config{Model: model}, WithAuthenticator(tokens), WithConversationStore(store)), nil)("a-token")
	blocking := false
	res, err := alice.SendMessage(t.Context(), &a2a.MessageSendParams{Message: userMessage("go"), Config: &a2a.MessageSendConfig{Blocking: &blocking}})
	if err != nil {
		t.Fatal(err)
	}
	task := res.(*a2a.Task)
	<-model.entered
	left := asKilled(t, store)
	close(model.release)

	alice = peer(t, New(agentturn.Config{Model: &echo.Adapter{}}, WithAuthenticator(tokens), WithConversationStore(openStore(t, left))), nil)("a-token")
	got, err := alice.GetTask(t.Context(), &a2a.TaskQueryParams{ID: task.ID})
	if err != nil || got.Status.State != a2a.TaskStateFailed || taskText(got) != ServerStoppedText {
		t.Errorf("the task after the kill = %+v, %v, want failed, saying the server stopped", got, err)
	}
	next := userMessage("still there?")
	next.ContextID = task.ContextID
	if got := send(t, alice, next); got.Status.State != a2a.TaskStateCompleted {
		t.Errorf("the next message = %s %q, want completed", got.Status.State, taskText(got))
	}
}

// save saves the task id of a conversation in each of states.
func save(t *testing.T, s *FileStore, id, context string, states ...a2a.TaskState) {
	t.Helper()
	version := a2a.TaskVersionMissing
	for _, state := range states {
		var err error
		if version, err = s.Tasks().Save(t.Context(), &a2a.Task{ID: a2a.TaskID(id), ContextID: context, Status: a2a.TaskStatus{State: state}}, nil, nil, version); err != nil {
			t.Fatal(err)
		}
	}
}

// TestAFileStoreSetsAsideAConversationFileCutShort pins that a conversation whose
// file a disk left empty or cut short begins anew, keeping what was left of it,
// and fails no message for ever.
func TestAFileStoreSetsAsideAConversationFileCutShort(t *testing.T) {
	ctx, s := t.Context(), openStore(t, t.TempDir())
	said := agentturn.Transcript{openresponses.UserText("hello")}
	for _, left := range []string{"", `{"context_id":"c","transcr`} {
		if err := os.WriteFile(s.path(conversationFiles, "c"), []byte(left), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Load(ctx, "c"); err != nil || got != nil {
			t.Errorf("%q: the conversation = %+v, %v, want a new one", left, got, err)
		}
		if err := s.Save(ctx, "c", said); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Load(ctx, "c"); err != nil || len(got) != 1 {
			t.Errorf("%q: after a save the conversation = %+v, %v", left, got, err)
		}
	}
	// What was set aside before is still there.
	for name, want := range map[string]string{".unreadable": "", ".unreadable-2": `{"context_id":"c","transcr`} {
		if kept, err := os.ReadFile(s.path(conversationFiles, "c") + name); err != nil || string(kept) != want {
			t.Errorf("%s holds %q, %v, want %q", name, kept, err, want)
		}
	}
}

// TestAFileStoreForgetsATaskThatEnded pins that a task that ended is kept in its
// file alone, and is not written again, by a holder of any version.
func TestAFileStoreForgetsATaskThatEnded(t *testing.T) {
	ctx, s := t.Context(), openStore(t, t.TempDir())
	tasks := s.Tasks()
	task := &a2a.Task{ID: "t1", ContextID: "c1", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}
	v1, err := tasks.Save(ctx, task, nil, nil, a2a.TaskVersionMissing)
	if err != nil {
		t.Fatal(err)
	}
	task.Status.State = a2a.TaskStateCompleted
	v2, err := tasks.Save(ctx, task, nil, nil, v1)
	if err != nil {
		t.Fatal(err)
	}
	if _, kept := s.savedTask("t1"); kept {
		t.Error("an ended task is still kept in memory")
	}
	_, v, err := tasks.Get(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	task.Status.State = a2a.TaskStateCanceled
	for _, prev := range []a2a.TaskVersion{v1, v2, v} {
		if _, err := tasks.Save(ctx, task, nil, nil, prev); !errors.Is(err, a2a.ErrConcurrentTaskModification) {
			t.Errorf("a save of an ended task at version %d: %v, want refused", prev, err)
		}
	}
	if got, _, err := tasks.Get(ctx, "t1"); err != nil || got.Status.State != a2a.TaskStateCompleted {
		t.Errorf("get = %+v, %v, want it completed", got, err)
	}
}

// TestAFileStoreNamesAFileItCannotRead pins that a file it cannot read back, and
// cannot take for a conversation cut short, fails its own conversation or task
// alone, says which file it is, and is not written over.
func TestAFileStoreNamesAFileItCannotRead(t *testing.T) {
	ctx, s := t.Context(), openStore(t, t.TempDir())
	for _, id := range []string{"cut", "whole"} {
		if err := s.SetSession(id, "s"); err != nil {
			t.Fatal(err)
		}
		save(t, s, id, id, a2a.TaskStateCompleted)
	}
	// A conversation's file is JSON this version cannot read; a task's is cut.
	if err := os.WriteFile(s.path(conversationFiles, "cut"), []byte(`{"context_id":"cut","transcript":7}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(s.path(taskFiles, "cut"), 0); err != nil {
		t.Fatal(err)
	}
	_, loaded := s.Load(ctx, "cut")
	_, _, got := s.Tasks().Get(ctx, "cut")
	for _, tt := range []struct {
		kind string
		err  error
	}{{conversationFiles, loaded}, {conversationFiles, s.Save(ctx, "cut", nil)}, {taskFiles, got}} {
		if tt.err == nil || !strings.Contains(tt.err.Error(), file(tt.kind, "cut")) || strings.Contains(tt.err.Error(), s.dir) {
			t.Errorf("%v, want the file named, in the store", tt.err)
		}
	}
	_, err := s.Load(ctx, "whole")
	_, _, terr := s.Tasks().Get(ctx, "whole")
	if err := errors.Join(err, terr); err != nil {
		t.Errorf("another conversation: %v", err)
	}
}

// TestAFileStoreIsUsedByManyAtOnce pins, under the race detector too, that no
// write of a conversation is lost to another's and that one caller's claim holds.
func TestAFileStoreIsUsedByManyAtOnce(t *testing.T) {
	ctx, s := t.Context(), openStore(t, t.TempDir())
	const each = 16
	var wg sync.WaitGroup
	var claimed atomic.Int32
	for i := range 4 * each {
		who, id := strconv.Itoa(i), strconv.Itoa(i%4)
		wg.Go(func() {
			save(t, s, who, id, a2a.TaskStateWorking, a2a.TaskStateCompleted)
			owner, err := s.Claim(ctx, id, who)
			if err := errors.Join(err, s.update(id, func(c *storedConversation) { c.Waiting += "x" })); err != nil {
				t.Error(err)
			}
			if owner == who {
				claimed.Add(1)
			}
		})
	}
	wg.Wait()
	for i := range 4 {
		if waiting, err := s.LoadWaiting(ctx, strconv.Itoa(i)); err != nil || len(waiting) != each {
			t.Errorf("conversation %d has %d of %d writes, %v", i, len(waiting), each, err)
		}
	}
	if n := claimed.Load(); n != 4 {
		t.Errorf("%d claims were granted, want one for each of 4 keys", n)
	}
}

// TestRecoverAsksOfWhatWasCut pins which conversations Recover asks about: one
// with a task under way at the kill, until its turn is known, and none that was
// at rest.
func TestRecoverAsksOfWhatWasCut(t *testing.T) {
	ctx, s := t.Context(), openStore(t, t.TempDir())
	for context, states := range map[string][]a2a.TaskState{
		"done":  {a2a.TaskStateWorking, a2a.TaskStateCompleted},
		"waits": {a2a.TaskStateWorking, a2a.TaskStateInputRequired},
		"cut":   {a2a.TaskStateWorking, a2a.TaskStateInputRequired, a2a.TaskStateWorking},
		"kept":  {a2a.TaskStateWorking},
	} {
		if err := errors.Join(s.SetSession(context, "s-"+context), s.Save(ctx, context, agentturn.Transcript{openresponses.UserText("first")})); err != nil {
			t.Fatal(err)
		}
		save(t, s, "t-"+context, context, states...)
	}
	// A second task of the conversation, refused while the first works, leaves
	// that one under way, and two cut at once are one conversation's.
	save(t, s, "refused", "cut", a2a.TaskStateWorking, a2a.TaskStateFailed)
	save(t, s, "second", "cut", a2a.TaskStateWorking)
	s = openStore(t, asKilled(t, s))
	held := errors.New("a person has the session open")
	for _, wants := range []map[string]error{{"cut": held, "kept": nil}, {"cut": nil}, {}} {
		asked := map[string]error{}
		err := s.Recover(func(context, session string) (agentturn.Transcript, error) {
			if _, again := asked[context]; again {
				t.Errorf("%s is asked about twice", context)
			}
			if session != "s-"+context {
				t.Errorf("%s is asked about with session %q", context, session)
			}
			asked[context] = wants[context]
			if context == "kept" || asked[context] != nil {
				return nil, asked[context]
			}
			return agentturn.Transcript{openresponses.UserText("first"), openresponses.UserText("second")}, nil
		})
		if !maps.Equal(asked, wants) || errors.Is(err, held) != (wants["cut"] != nil) {
			t.Errorf("asked about %v, %v, want %v", asked, err, wants)
		}
	}
	for context, want := range map[string]int{"done": 1, "waits": 1, "cut": 2, "kept": 1} {
		if got, err := s.Load(ctx, context); err != nil || len(got) != want {
			t.Errorf("%s has %d items, %v, want %d", context, len(got), err, want)
		}
	}
}

// TestAFileStoresTaskVersions pins the SDK's optimistic control, over a restart
// too, and that a task's file is written as its state changes and not for each
// event of a run.
func TestAFileStoresTaskVersions(t *testing.T) {
	ctx, s := t.Context(), openStore(t, t.TempDir())
	tasks := s.Tasks()
	task := &a2a.Task{ID: "t1", ContextID: "c1", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}
	save := func(tasks a2asrv.TaskStore, prev a2a.TaskVersion) a2a.TaskVersion {
		t.Helper()
		v, err := tasks.Save(ctx, task, nil, nil, prev)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	onDisk := func() int {
		t.Helper()
		data, err := os.ReadFile(s.path(taskFiles, "t1"))
		if err != nil {
			t.Fatal(err)
		}
		var kept a2a.Task
		if err := json.Unmarshal(data, &kept); err != nil {
			t.Fatal(err)
		}
		return len(kept.Artifacts)
	}
	v1 := save(tasks, a2a.TaskVersionMissing)
	task.Artifacts = []*a2a.Artifact{{ID: "a", Parts: a2a.ContentParts{a2a.TextPart{Text: "so"}}}}
	v2 := save(tasks, v1)
	if !v2.After(v1) {
		t.Errorf("versions %d then %d", v1, v2)
	}
	if got, v, err := tasks.Get(ctx, "t1"); err != nil || v != v2 || len(got.Artifacts) != 1 {
		t.Errorf("get = %+v version %d, %v, want the second save's", got, v, err)
	}
	if n := onDisk(); n != 0 {
		t.Errorf("a piece of an answer was written to the file: %d artifacts", n)
	}
	if _, err := tasks.Save(ctx, task, nil, nil, v1); !errors.Is(err, a2a.ErrConcurrentTaskModification) {
		t.Errorf("a save over an older version: %v, want refused", err)
	}
	task.Status.State = a2a.TaskStateInputRequired
	save(tasks, v2)
	if n := onDisk(); n != 1 {
		t.Errorf("the file has %d artifacts once the task waits, want 1", n)
	}

	again := openStore(t, asKilled(t, s)).Tasks()
	_, v, err := again.Get(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if later := save(again, v); !later.After(v) {
		t.Errorf("after a restart, versions %d then %d", v, later)
	}
	if _, err := again.Save(ctx, task, nil, nil, v); !errors.Is(err, a2a.ErrConcurrentTaskModification) {
		t.Errorf("after a restart, a save over an older version: %v, want refused", err)
	}
	for when, tasks := range map[string]a2asrv.TaskStore{"": tasks, "after a restart, ": openStore(t, asKilled(t, s)).Tasks()} {
		if _, err := tasks.Save(ctx, task, nil, nil, a2a.TaskVersionMissing); !errors.Is(err, a2a.ErrConcurrentTaskModification) {
			t.Errorf("%sa new task under the ID of one there is: %v, want refused", when, err)
		}
	}
	if _, _, err := again.Get(ctx, "t2"); !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("an unknown task: %v", err)
	}
}
