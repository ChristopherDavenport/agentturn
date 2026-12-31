package session_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/session"
	"github.com/ChristopherDavenport/openresponses"
)

// dyingStore is the first process's hold of the session. Armed, it counts the
// writes made to it, and the process dies at the one numbered at: the write is
// taken when keep is set and refused otherwise, and nothing is taken after.
type dyingStore struct {
	*agentsession.MemoryStore

	mu          sync.Mutex
	armed, dead bool
	at, n       int
	keep        bool
}

func (s *dyingStore) Append(ctx context.Context, id string, e agentsession.Entry) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	refused := errors.New("the process is dead")
	if s.dead {
		return "", refused
	}
	if s.armed {
		if s.n++; s.n == s.at {
			s.dead = true
			if !s.keep {
				return "", refused
			}
		}
	}
	return s.MemoryStore.Append(ctx, id, e)
}

func (s *dyingStore) arm() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed = true
}

func (s *dyingStore) died() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead
}

// endedRecords counts the ended records s holds of the task "task-1".
func endedRecords(s *agentsession.Session) (n int) {
	for _, e := range s.Entries() {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != agenttool.BackgroundNS {
			continue
		}
		var b agenttool.Background
		if json.Unmarshal(c.Data, &b) == nil && b.Phase == agenttool.BackgroundEnded && b.ID == "task-1" {
			n++
		}
	}
	return n
}

// endScene is one way a task's end reaches the record.
type endScene struct {
	name  string
	calls callsModel
	steps stepModel
	// run starts the session's agent, ends the task and returns once the
	// process has done what it will. arm is called just before the end.
	run func(r *lostRig, store *dyingStore, start func() *agentturn.Agent)
}

func endScenes() []endScene {
	completed := agenttool.TaskState{Status: agenttool.TaskCompleted,
		Result: &agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "the answer"}}}
	prompt := func(r *lostRig, a *agentturn.Agent) error {
		_, err := a.Prompt(r.ctx, openresponses.UserMessage(&openresponses.InputText{Text: "go"}))
		return err
	}
	// held starts an agent whose run stays in the call "hold" while during
	// runs.
	held := func(r *lostRig, start func() *agentturn.Agent, during func(*agentturn.Agent)) *agentturn.Agent {
		entered, let := make(chan struct{}), make(chan struct{})
		r.extra = []agenttool.Tool{agenttool.NewFunc("hold", "hold", json.RawMessage(`{"type":"object"}`),
			func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				close(entered)
				select {
				case <-let:
					return agenttool.Text("held"), nil
				case <-ctx.Done():
					return agenttool.Result{}, ctx.Err()
				}
			})}
		a := start()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = prompt(r, a)
		}()
		<-entered
		during(a)
		close(let)
		<-done
		return a
	}
	rest := func(r *lostRig, a *agentturn.Agent) {
		// The error of a report the dead store refused is the next run's.
		_ = a.WaitForTasks(r.ctx)
	}
	return []endScene{
		{name: "idle", calls: callsModel{"work"}, run: func(r *lostRig, store *dyingStore, start func() *agentturn.Agent) {
			a := start()
			r.must(prompt(r, a))
			store.arm()
			r.far.complete()
			rest(r, a)
		}},
		{name: "pending", calls: callsModel{"work", "gate"}, run: func(r *lostRig, store *dyingStore, start func() *agentturn.Agent) {
			a := start()
			r.must(prompt(r, a))
			store.arm()
			r.far.complete()
			rest(r, a)
		}},
		{name: "running", steps: stepModel{"work", "hold"}, run: func(r *lostRig, store *dyingStore, start func() *agentturn.Agent) {
			rest(r, held(r, start, func(a *agentturn.Agent) {
				store.arm()
				r.far.complete()
				for a.State().Steering == 0 && !store.died() && r.ctx.Err() == nil {
					time.Sleep(time.Millisecond)
				}
			}))
		}},
		{name: "quiet", steps: stepModel{"work", "hold"}, run: func(r *lostRig, store *dyingStore, start func() *agentturn.Agent) {
			// The abort cancels the task, which had completed all the same.
			r.far.onCancel = completed
			rest(r, held(r, start, func(a *agentturn.Agent) {
				store.arm()
				a.Abort()
			}))
		}},
		{name: "closed", calls: callsModel{"work"}, run: func(r *lostRig, store *dyingStore, start func() *agentturn.Agent) {
			r.far.onCancel = completed
			a := start()
			r.must(prompt(r, a))
			store.arm()
			_, err := a.CloseTasksFunc(r.ctx, func(agentturn.KeptTask) bool { return true })
			r.must(err)
		}},
	}
}

// TestATaskEndsOnTheRecordOnce stops the process at each write from a task's
// end on, the write taken or refused, and resumes: the result is delivered
// once, and the task has one ended record.
func TestATaskEndsOnTheRecordOnce(t *testing.T) {
	for _, sc := range endScenes() {
		t.Run(sc.name, func(t *testing.T) {
			for _, keep := range []bool{false, true} {
				for at := 1; ; at++ {
					died := false
					t.Run(fmt.Sprintf("write %d taken %v", at, keep), func(t *testing.T) {
						endsOnce(t, sc, at, keep, &died)
					})
					if !died {
						if at == 1 {
							t.Fatal("the end wrote nothing")
						}
						break
					}
				}
			}
		})
	}
}

// endsOnce runs sc with the process dying at the write at, and sets died when it
// got that far.
func endsOnce(t *testing.T, sc endScene, at int, keep bool, died *bool) {
	r := newLostRig(t, "far")
	r.calls, r.steps = sc.calls, sc.steps
	store := &dyingStore{MemoryStore: r.next(), at: at, keep: keep}
	var first *agentturn.Agent
	sc.run(r, store, func() *agentturn.Agent {
		rec, s, err := session.Start(r.ctx, store, agentsession.Header{})
		r.must(err)
		r.id = s.ID()
		first = r.agent(rec)
		return first
	})
	*died = store.died()
	// The process is gone: nothing of it writes from here.
	store.mu.Lock()
	store.dead = true
	store.mu.Unlock()
	_, _ = first.CloseTasks(r.ctx)
	// Its owner finishes, however far the process got.
	r.far.complete()

	appended, queued := lateEntries(r.read())
	held := len(appended)+len(queued) > 0
	if endedRecords(r.read()) > 0 && !held {
		t.Error("an ended record with no late result: it is lost")
	}
	n := r.resume()
	open, err := session.OpenTasks(n.s)
	r.must(err)
	if held && (len(open) != 0 || endedRecords(r.read()) != 1) {
		t.Errorf("late result held: OpenTasks = %v, %d ended records; want the task ended", open, endedRecords(r.read()))
	}
	for _, o := range open {
		r.must(n.a.ResumeTaskNamed(r.ctx, o.CallID, o.Tool, o.Started))
	}
	r.must(n.a.WaitForTasks(r.ctx))
	r.goOn(n)
	r.must(n.a.WaitForTasks(r.ctx))

	s := r.read()
	appended, _ = lateEntries(s)
	if len(appended) != 1 {
		t.Fatalf("%d late results appended, want 1; requeued %d, pending %v", len(appended), n.n, n.a.State().Pending)
	}
	out := appended[0].Item.(*openresponses.FunctionCallOutput)
	if late, _ := agentsession.LateOf(out); late.Status != openresponses.LateCompleted || out.Output.Text != "the answer" {
		t.Errorf("late result = %s %q, want the task's", late.Status, out.Output.Text)
	}
	if got := endedRecords(s); got != 1 {
		t.Errorf("%d ended records, want 1", got)
	}
	_, _ = n.a.CloseTasks(r.ctx)
	before := len(r.read().Entries())
	again := r.resume()
	if open, err := session.OpenTasks(again.s); err != nil || len(open) != 0 || again.n != 0 || len(again.s.Entries()) != before {
		t.Errorf("the next resume: open %v, %v, handed %d, wrote %d; want nothing", open, err, again.n, len(again.s.Entries())-before)
	}
}
