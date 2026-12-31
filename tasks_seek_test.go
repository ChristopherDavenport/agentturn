package agentturn

// A resumed task whose owner cannot be reached is looked for again. The
// tests run on testing/synctest's clock, so the waits are the real ones and
// none of them is slept.

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ChristopherDavenport/agenttool"
)

var errAway = errors.New("connection refused")

const (
	seekCancelRecord = "call ended task t cancelled: it was not found again, and the work may go on"
	seekCloseRecord  = "call ended task t cancelled: session closed: it was not found again, and the work may go on"
	seekStarted      = "call started task t"
)

// farTask is the handle an owner's tool gives of its task "t".
type farTask struct {
	done chan struct{}

	mu       sync.Mutex
	state    agenttool.TaskState
	cancels  int
	refuse   error
	answered []agenttool.Answer
}

func newFarTask() *farTask {
	return &farTask{done: make(chan struct{}), state: agenttool.TaskState{ID: "t", Status: agenttool.TaskWorking}}
}

func (f *farTask) ID() string            { return "t" }
func (f *farTask) Done() <-chan struct{} { return f.done }

func (f *farTask) State(context.Context) (agenttool.TaskState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, nil
}

func (f *farTask) end(status agenttool.TaskStatus, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.state.Status.Terminal() {
		return
	}
	r := taskText(text)
	f.state = agenttool.TaskState{ID: "t", Status: status}
	if status == agenttool.TaskCompleted {
		f.state.Result = &r
	}
	close(f.done)
}

func (f *farTask) Cancel(context.Context) error {
	f.mu.Lock()
	f.cancels++
	refuse := f.refuse
	f.mu.Unlock()
	if refuse != nil {
		return refuse
	}
	f.end(agenttool.TaskCancelled, "")
	return nil
}

func (f *farTask) cancelled() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancels
}

// askingTask is a farTask that waits on a question.
type askingTask struct{ *farTask }

func (a askingTask) Answer(_ context.Context, _ string, ans agenttool.Answer) error {
	a.mu.Lock()
	a.answered = append(a.answered, ans)
	a.state.Status, a.state.Questions = agenttool.TaskWorking, nil
	a.mu.Unlock()
	return nil
}

// awayOwner is a tool whose owner is asked for a task again: try is given the
// number of the try, from 1.
type awayOwner struct {
	try func(ctx context.Context, n int) (agenttool.Task, error)

	mu    sync.Mutex
	since time.Time
	at    []time.Duration
	ctxs  []context.Context
}

func (w *awayOwner) resume(ctx context.Context, _ agenttool.Background) (agenttool.Task, error) {
	w.mu.Lock()
	if w.at == nil {
		w.since = time.Now()
	}
	w.at = append(w.at, time.Since(w.since))
	w.ctxs = append(w.ctxs, ctx)
	n := len(w.at)
	w.mu.Unlock()
	return w.try(ctx, n)
}

func (w *awayOwner) tries() []time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.at)
}

func (w *awayOwner) ctx(n int) context.Context {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ctxs[n-1]
}

func (w *awayOwner) tool() agenttool.Tool {
	return agenttool.NewFunc("remote", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return taskText("unused"), nil
	}, agenttool.WithTaskResumer(w.resume))
}

type seekRig struct {
	a       *Agent
	owner   *awayOwner
	log     *backgroundLog
	model   *taskModel
	results <-chan late
}

// newSeekRig is an agent of a new process, its owner answering each try as
// try says, and far ended when the test is.
func newSeekRig(t *testing.T, far *farTask, try func(context.Context, int) (agenttool.Task, error), set ...func(*Config)) *seekRig {
	t.Helper()
	r := &seekRig{owner: &awayOwner{try: try}, log: &backgroundLog{}, model: &taskModel{}}
	cfg := Config{Model: r.model, Tools: []agenttool.Tool{r.owner.tool()}, Tasks: true, ToolRecorder: r.log.record}
	for _, f := range set {
		f(&cfg)
	}
	r.a = New(cfg)
	r.results = lateResults(r.a)
	t.Cleanup(func() {
		_, _ = r.a.CloseTasks(context.Background())
		if far != nil {
			far.end(agenttool.TaskCompleted, "over")
		}
		synctest.Wait()
	})
	return r
}

// resume resumes the call "call"'s task "t", and returns the handle listed.
func (r *seekRig) resume(t *testing.T, ctx context.Context) agenttool.Task {
	t.Helper()
	since := time.Now()
	if err := r.a.ResumeTaskNamed(ctx, "call", "remote", agenttool.Background{ID: "t"}); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(since); d != 0 {
		t.Errorf("ResumeTask waited %s", d)
	}
	return r.a.Tasks()["call"]
}

// noMore says no late result is delivered beyond those read.
func (r *seekRig) noMore(t *testing.T) {
	t.Helper()
	synctest.Wait()
	select {
	case l := <-r.results:
		t.Errorf("another late result: %+v", l.LateResult)
	default:
	}
}

func (r *seekRig) records(t *testing.T, want ...string) {
	t.Helper()
	if got := r.log.list(); !slices.Equal(got, want) {
		t.Errorf("records = %q, want %q", got, want)
	}
}

func pass(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

type seekHostKey struct{}

func TestResumeTaskLooksAgainForAnOwnerAway(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		far := newFarTask()
		r := newSeekRig(t, far, func(_ context.Context, n int) (agenttool.Task, error) {
			switch n {
			case 1:
				return nil, errAway
			case 2:
				return nil, fmt.Errorf("%w: closed", agenttool.ErrTaskDetached)
			}
			return far, nil
		}, func(c *Config) { c.Events = true })
		host, cancel := context.WithCancel(context.WithValue(context.Background(), seekHostKey{}, "kept"))
		held := r.resume(t, host)
		cancel()
		if held == nil {
			t.Fatalf("the task is not listed; records %q", r.log.list())
		}
		st, err := held.State(context.Background())
		if err != nil || st.ID != "t" || st.Status != agenttool.TaskWorking || st.Err != nil || st.Message != "it could not be found again, trying again: connection refused" {
			t.Fatalf("state = %+v, %v; want working, not found yet", st, err)
		}
		r.records(t)
		r.noMore(t)

		pass(time.Minute)
		if got, want := r.owner.tries(), []time.Duration{0, time.Second, 3 * time.Second}; !slices.Equal(got, want) {
			t.Errorf("tries at %v, want %v", got, want)
		}
		if got := r.a.Tasks()["call"]; got != agenttool.Task(far) {
			t.Errorf("listed %T, want the handle the tool gave", got)
		}
		for n := 2; n <= 3; n++ {
			if v := r.owner.ctx(n).Value(seekHostKey{}); v != "kept" {
				t.Errorf("try %d's context lost the host's value: %v", n, v)
			}
		}
		if err := r.owner.ctx(3).Err(); err != nil {
			t.Errorf("the context of the try that found the task: %v", err)
		}
		sink, ok := agenttool.EventsFrom(r.owner.ctx(3))
		if !ok {
			t.Fatal("the try had no inbox")
		}
		if err := sink.Emit(context.Background(), agenttool.EventOccurrence{ID: "e1", Name: "note"}); err != nil {
			t.Errorf("an event of the found task: %v", err)
		}

		far.end(agenttool.TaskCompleted, "far done")
		l := next(t, r.results, "the found task")
		if l.CallID != "call" || l.State.Status != agenttool.TaskCompleted || l.State.Result.Output.Text != "far done" {
			t.Errorf("late = %+v, want completed", l.LateResult)
		}
		if _, end, err := l.settled(t); err != nil || end == nil {
			t.Errorf("delivery end %v, err %v; want a run", end, err)
		}
		if st, _ := held.State(context.Background()); !isClosed(held.Done()) || st.Status != agenttool.TaskCompleted {
			t.Errorf("the handle held from before: done %v, state %+v", isClosed(held.Done()), st)
		}
		if err := sink.Emit(context.Background(), agenttool.EventOccurrence{ID: "e2", Name: "note"}); err == nil {
			t.Error("the inbox of an ended task took an event")
		}
		r.records(t, "call ended task t completed")
		pass(10 * time.Minute)
		if err := r.owner.ctx(3).Err(); err != nil {
			t.Errorf("the context of the try that found the task, later: %v", err)
		}
		r.noMore(t)
	})
}

func TestResumeTaskOwnerAwayTooLong(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		says string
	}{
		{"an error", errAway, "connection refused"},
		{"detached", fmt.Errorf("%w: closed", agenttool.ErrTaskDetached), "agenttool: the task's owner is no longer reachable: closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newSeekRig(t, nil, func(context.Context, int) (agenttool.Task, error) { return nil, tc.err })
				held := r.resume(t, context.Background())
				since := time.Now()
				if err := r.a.WaitForTasks(context.Background()); err != nil {
					t.Fatal(err)
				}
				if d := time.Since(since); d != 5*time.Minute {
					t.Errorf("WaitForTasks waited %s, want 5m", d)
				}
				var want []time.Duration
				for _, s := range []int{0, 1, 3, 7, 15, 31, 61, 91, 121, 151, 181, 211, 241, 271} {
					want = append(want, time.Duration(s)*time.Second)
				}
				if got := r.owner.tries(); !slices.Equal(got, want) {
					t.Errorf("tries at %v, want %v", got, want)
				}
				words := "agentturn: it could not be found again for 5m0s, and it may still be running at its owner: " + tc.says
				l := next(t, r.results, "the lost task")
				if l.State.Status != agenttool.TaskFailed || !errors.Is(l.State.Err, agenttool.ErrTaskLost) || errors.Is(l.State.Err, agenttool.ErrTaskDetached) || !strings.HasSuffix(l.State.Message, words) {
					t.Errorf("late = %+v, want lost saying %q", l.State, words)
				}
				if l.d != nil || l.err != nil || r.a.State().Running || r.a.State().Steering != 1 || len(r.model.requestsFull()) != 0 {
					t.Errorf("delivery %v, err %v, state %+v; want it queued and no run", l.d, l.err, r.a.State())
				}
				if len(r.a.Tasks()) != 0 || !isClosed(held.Done()) {
					t.Errorf("tasks %v, held done %v; want it over", r.a.Tasks(), isClosed(held.Done()))
				}
				r.records(t, "call ended task t lost: "+words)
				r.noMore(t)
			})
		})
	}
}

func TestResumeTaskLostByALaterTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSeekRig(t, nil, func(_ context.Context, n int) (agenttool.Task, error) {
			if n == 1 {
				return nil, errAway
			}
			return nil, fmt.Errorf("%w: gone", agenttool.ErrTaskLost)
		})
		r.resume(t, context.Background())
		since := time.Now()
		l := next(t, r.results, "the lost task")
		if d := time.Since(since); d != time.Second {
			t.Errorf("lost after %s, want 1s", d)
		}
		if l.d != nil || r.a.State().Running || !errors.Is(l.State.Err, agenttool.ErrTaskLost) {
			t.Errorf("late = %+v, delivery %v; want lost, queued", l.State, l.d)
		}
		pass(10 * time.Minute)
		if n := len(r.owner.tries()); n != 2 {
			t.Errorf("%d tries, want 2", n)
		}
		r.records(t, "call ended task t lost: gone")
		r.noMore(t)
	})
}

func TestResumeTaskGivesUpATryThatHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSeekRig(t, nil, func(ctx context.Context, n int) (agenttool.Task, error) {
			if n == 1 {
				return nil, errAway
			}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		r.resume(t, context.Background())
		since := time.Now()
		if err := r.a.WaitForTasks(context.Background()); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(since); d != 5*time.Minute {
			t.Errorf("lost after %s, want 5m", d)
		}
		l := next(t, r.results, "the lost task")
		synctest.Wait()
		if err := r.owner.ctx(2).Err(); err == nil {
			t.Error("the hung try's context was not cancelled")
		}
		if n := len(r.owner.tries()); n != 2 {
			t.Errorf("%d tries, want 2", n)
		}
		want := "the last try did not answer, the one before it: connection refused"
		if !strings.HasSuffix(l.State.Message, want) {
			t.Errorf("message = %q, want %q", l.State.Message, want)
		}
		r.noMore(t)
	})
}

// startedRecord is a tool writing its task's started record again, as resumed
// work does.
func startedRecord(ctx context.Context) {
	_ = agenttool.WriteRecord(ctx, agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask, ID: "t", At: time.Now()})
}

// A try that pays its context no heed and finds the task after the time is
// up: the task stays lost, and nothing says it started again.
func TestResumeTaskFoundTooLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		far := newFarTask()
		r := newSeekRig(t, far, func(ctx context.Context, n int) (agenttool.Task, error) {
			if n == 1 {
				return nil, errAway
			}
			time.Sleep(10 * time.Minute)
			startedRecord(ctx)
			return far, nil
		})
		r.resume(t, context.Background())
		pass(15 * time.Minute)
		next(t, r.results, "the lost task")
		if far.cancelled() != 0 || len(r.a.Tasks()) != 0 {
			t.Errorf("cancels %d, tasks %v; want it left as it is", far.cancelled(), r.a.Tasks())
		}
		if got := r.log.list(); len(got) != 1 || !strings.HasPrefix(got[0], "call ended task t lost: ") {
			t.Errorf("records = %q, want the ended one alone", got)
		}
		r.noMore(t)
	})
}

func TestResumeTaskCancelledBeforeFound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSeekRig(t, nil, func(context.Context, int) (agenttool.Task, error) { return nil, errAway })
		held := r.resume(t, context.Background())
		pass(2 * time.Second)
		if err := held.Cancel(context.Background()); err != nil {
			t.Fatal(err)
		}
		st, _ := held.State(context.Background())
		if !isClosed(held.Done()) || st.Status != agenttool.TaskCancelled || st.Message != "it was not found again, and the work may go on" {
			t.Errorf("done %v, state %+v; want cancelled at once", isClosed(held.Done()), st)
		}
		l := next(t, r.results, "the cancelled task")
		if l.State.Status != agenttool.TaskCancelled {
			t.Errorf("late = %+v", l.State)
		}
		// As any task cancelled while nothing runs, its end starts a run.
		if _, end, err := l.settled(t); err != nil || end == nil {
			t.Errorf("delivery end %v, err %v; want a run", end, err)
		}
		if err := held.Cancel(context.Background()); err != nil {
			t.Errorf("a second cancel: %v", err)
		}
		pass(10 * time.Minute)
		if n := len(r.owner.tries()); n != 2 {
			t.Errorf("%d tries, want 2", n)
		}
		r.records(t, seekCancelRecord)
		r.noMore(t)
	})
}

func TestResumeTaskFoundAfterTheCancel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse error
	}{{"cancelled", nil}, {"refused", errors.New("not taken")}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				far := newFarTask()
				far.refuse = tc.refuse
				var told []string
				r := newSeekRig(t, far, func(ctx context.Context, n int) (agenttool.Task, error) {
					if n == 1 {
						return nil, errAway
					}
					startedRecord(ctx)
					time.Sleep(10 * time.Second)
					startedRecord(ctx)
					return far, nil
				}, func(c *Config) {
					c.OnWatchError = func(id string, err error) { told = append(told, id+": "+err.Error()) }
				})
				held := r.resume(t, context.Background())
				pass(2 * time.Second)
				if err := held.Cancel(context.Background()); err != nil {
					t.Fatal(err)
				}
				if !isClosed(held.Done()) || far.cancelled() != 0 {
					t.Errorf("done %v, cancels %d; want cancelled at once", isClosed(held.Done()), far.cancelled())
				}
				l := next(t, r.results, "the cancelled task")
				_, _, _ = l.settled(t)
				pass(15 * time.Second)
				if far.cancelled() != 1 {
					t.Errorf("cancels = %d, want what was found cancelled", far.cancelled())
				}
				if err := r.owner.ctx(2).Err(); err != nil {
					t.Errorf("the context of the try that found the task: %v", err)
				}
				var want []string
				if tc.refuse != nil {
					want = []string{"t: agentturn: task t: cancelling it once found: not taken"}
				}
				if !slices.Equal(told, want) {
					t.Errorf("told %q, want %q", told, want)
				}
				pass(10 * time.Minute)
				if err := r.owner.ctx(2).Err(); err != nil {
					t.Errorf("the context of the try that found the task, later: %v", err)
				}
				// The record written before the cancel is kept, the one
				// after it dropped.
				r.records(t, seekStarted, seekCancelRecord)
				r.noMore(t)
			})
		})
	}
}

func TestResumeTaskClosedBeforeFound(t *testing.T) {
	for _, tc := range []struct {
		name string
		// ends is CloseTasksFunc's answer, and out says a try is out as the
		// tasks close, which finds the task after.
		ends, out bool
	}{
		{"left, between tries", false, false},
		{"left, a try out", false, true},
		{"ended, between tries", true, false},
		{"ended, a try out", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				far := newFarTask()
				r := newSeekRig(t, far, func(_ context.Context, n int) (agenttool.Task, error) {
					if n == 1 || !tc.out {
						return nil, errAway
					}
					time.Sleep(10 * time.Second)
					return far, nil
				})
				held := r.resume(t, context.Background())
				pass(2 * time.Second)
				since := time.Now()
				kept, err := r.a.CloseTasksFunc(context.Background(), func(KeptTask) bool { return tc.ends })
				if err != nil {
					t.Fatal(err)
				}
				if d := time.Since(since); d != 0 {
					t.Errorf("the close waited %s", d)
				}
				st, _ := held.State(context.Background())
				wantKept, records := []KeptTask{{CallID: "call", Tool: "remote", TaskID: "t"}}, []string(nil)
				if tc.ends {
					wantKept, records = nil, []string{seekCloseRecord}
					if st.Status != agenttool.TaskCancelled {
						t.Errorf("state = %+v, want cancelled", st)
					}
				} else if st.Status != agenttool.TaskWorking || !errors.Is(st.Err, agenttool.ErrTaskDetached) {
					t.Errorf("state = %+v, want a handle that stopped following", st)
				}
				if !isClosed(held.Done()) || !slices.Equal(kept, wantKept) {
					t.Errorf("done %v, kept %+v, want %+v", isClosed(held.Done()), kept, wantKept)
				}
				pass(10 * time.Minute)
				wantCancels := 0
				if tc.ends && tc.out {
					wantCancels = 1
				}
				if far.cancelled() != wantCancels {
					t.Errorf("cancels = %d, want %d", far.cancelled(), wantCancels)
				}
				if tc.out {
					// A try told to stop, when the task is left.
					if err := r.owner.ctx(2).Err(); (err != nil) == tc.ends {
						t.Errorf("the try's context: %v", err)
					}
				}
				if n := len(r.owner.tries()); n != 2 {
					t.Errorf("%d tries, want 2", n)
				}
				r.records(t, records...)
				r.noMore(t)
			})
		})
	}
}

// The tasks close while the first try is out.
func TestResumeTaskClosedDuringTheFirstTry(t *testing.T) {
	for _, ends := range []bool{false, true} {
		t.Run(fmt.Sprint("ends=", ends), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newSeekRig(t, nil, func(context.Context, int) (agenttool.Task, error) {
					time.Sleep(time.Second)
					return nil, errAway
				})
				done := make(chan error, 1)
				go func() {
					done <- r.a.ResumeTaskNamed(context.Background(), "call", "remote", agenttool.Background{ID: "t"})
				}()
				synctest.Wait()
				if _, err := r.a.CloseTasksFunc(context.Background(), func(KeptTask) bool { return ends }); err != nil {
					t.Fatal(err)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				pass(10 * time.Minute)
				if n := len(r.owner.tries()); n != 1 {
					t.Errorf("%d tries, want 1", n)
				}
				if ends {
					r.records(t, seekCloseRecord)
				} else {
					r.records(t)
				}
				r.noMore(t)
			})
		})
	}
}

// A task found again is that task: its questions are asked.
func TestResumeTaskFoundLaterAsks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		far := newFarTask()
		far.state.Status, far.state.Questions = agenttool.TaskInputRequired, map[string]agenttool.Elicitation{"q": {Message: "which?"}}
		var asked []string
		r := newSeekRig(t, far, func(_ context.Context, n int) (agenttool.Task, error) {
			if n == 1 {
				return nil, errAway
			}
			return askingTask{far}, nil
		}, func(c *Config) {
			c.AskTaskQuestions = true
			c.ToolElicitor = func(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
				asked = append(asked, q.Message)
				return agenttool.Answer{Action: agenttool.ActionAccept}, nil
			}
		})
		r.resume(t, context.Background())
		pass(5 * time.Second)
		if !slices.Equal(asked, []string{"which?"}) || len(far.answered) != 1 {
			t.Errorf("asked %q, answered %v", asked, far.answered)
		}
		far.end(agenttool.TaskCompleted, "far done")
		l := next(t, r.results, "the found task")
		_, _, _ = l.settled(t)
		r.records(t, "call ended task t completed")
	})
}

// printingTask is a farTask that keeps what its work prints and says what it
// is about.
type printingTask struct{ *farTask }

func (p printingTask) Output(_ context.Context, since int64) ([]byte, int64, error) {
	const all = "printed"
	return []byte(all[since:]), int64(len(all)), nil
}

func (p printingTask) About() string { return "a deploy" }

// The handle listed at the resume, which a host may still hold once the task
// is found, gives the found one's output and what it is about.
func TestResumeTaskHeldHandleGivesTheFoundOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		far := newFarTask()
		r := newSeekRig(t, far, func(_ context.Context, n int) (agenttool.Task, error) {
			if n == 1 {
				return nil, errAway
			}
			return printingTask{far}, nil
		})
		held := r.resume(t, context.Background())
		read := func() (string, int64, string) {
			text, next, err := held.(agenttool.TaskOutput).Output(context.Background(), 0)
			if err != nil {
				t.Fatal(err)
			}
			return string(text), next, agenttool.AboutOf(held)
		}
		if text, next, about := read(); text != "" || next != 0 || about != "" {
			t.Errorf("before it is found: output %q to %d, about %q", text, next, about)
		}
		pass(2 * time.Second)
		if text, next, about := read(); text != "printed" || next != 7 || about != "a deploy" {
			t.Errorf("found: output %q to %d, about %q", text, next, about)
		}
	})
}

// seekRunning says a goroutine is still looking for a task.
func seekRunning() bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), "(*soughtTask).seek(")
}

// A cancel or a close ends the looking at once, a try still out or not. The try
// left out by a cancel is given up when its time comes, as any.
func TestResumeTaskStopsLookingWithATryOut(t *testing.T) {
	for _, cancelled := range []bool{true, false} {
		t.Run(fmt.Sprint("cancelled=", cancelled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newSeekRig(t, nil, func(ctx context.Context, n int) (agenttool.Task, error) {
					if n == 1 {
						return nil, errAway
					}
					<-ctx.Done()
					return nil, ctx.Err()
				})
				held := r.resume(t, context.Background())
				pass(2 * time.Second)
				if !seekRunning() {
					t.Fatal("nothing is looking with the try out")
				}
				if cancelled {
					if err := held.Cancel(context.Background()); err != nil {
						t.Fatal(err)
					}
				} else if _, err := r.a.CloseTasks(context.Background()); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if seekRunning() {
					t.Error("still looking")
				}
				if !cancelled {
					if r.owner.ctx(2).Err() == nil {
						t.Error("the close did not give up the try")
					}
					return
				}
				// Five minutes from the first failure, at 0.
				pass(5*time.Minute - 3*time.Second)
				if err := r.owner.ctx(2).Err(); err != nil {
					t.Errorf("the try was given up early: %v", err)
				}
				pass(2 * time.Second)
				if r.owner.ctx(2).Err() == nil {
					t.Error("the hung try was never given up")
				}
			})
		})
	}
}

// A try that pays its context no heed, and writes its started record after the
// close returned: the host may no longer hold the session.
func TestResumeTaskRecordAfterTheClose(t *testing.T) {
	for _, ends := range []bool{false, true} {
		t.Run(fmt.Sprint("ends=", ends), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				far := newFarTask()
				r := newSeekRig(t, far, func(ctx context.Context, n int) (agenttool.Task, error) {
					if n == 1 {
						return nil, errAway
					}
					time.Sleep(9 * time.Second)
					startedRecord(ctx)
					return far, nil
				})
				r.resume(t, context.Background())
				pass(2 * time.Second)
				if _, err := r.a.CloseTasksFunc(context.Background(), func(KeptTask) bool { return ends }); err != nil {
					t.Fatal(err)
				}
				var want []string
				if ends {
					want = []string{seekCloseRecord}
				}
				r.records(t, want...)
				// The record and the return are 8s after the close.
				pass(time.Minute)
				r.records(t, want...)
				r.noMore(t)
			})
		})
	}
}

// A record a try is writing as the tasks close is waited for, and no other:
// one queued behind it is dropped. A close whose context ends meanwhile waits
// for it too.
func TestResumeTaskCloseWaitsForARecordBeingWritten(t *testing.T) {
	for _, ends := range []bool{false, true} {
		t.Run(fmt.Sprint("context ends=", ends), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				far := newFarTask()
				r := newSeekRig(t, far, func(ctx context.Context, n int) (agenttool.Task, error) {
					if n == 1 {
						return nil, errAway
					}
					go startedRecord(ctx)
					startedRecord(ctx)
					return far, nil
				}, func(c *Config) {
					write := c.ToolRecorder
					c.ToolRecorder = func(ctx context.Context, rec *agenttool.Record) error {
						time.Sleep(10 * time.Second)
						return write(ctx, rec)
					}
				})
				r.resume(t, context.Background())
				// One second into the write the try at 1s makes.
				pass(2 * time.Second)
				limit := time.Minute
				if ends {
					limit = time.Second
				}
				ctx, cancel := context.WithTimeout(context.Background(), limit)
				defer cancel()
				since := time.Now()
				_, err := r.a.CloseTasks(ctx)
				if ends != errors.Is(err, context.DeadlineExceeded) || !ends && err != nil {
					t.Errorf("close: %v", err)
				}
				if d := time.Since(since); d != 9*time.Second {
					t.Errorf("the close waited %s, want the 9s left of the write", d)
				}
				r.records(t, seekStarted)
				pass(time.Minute)
				r.records(t, seekStarted)
			})
		})
	}
}

// The state says what the latest try answered, one line and clipped, and so
// does the end.
func TestResumeTaskSaysTheLatestError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refused := errors.New("401\nunauthorized " + strings.Repeat("x", 400))
		r := newSeekRig(t, nil, func(_ context.Context, n int) (agenttool.Task, error) {
			if n == 1 {
				return nil, errAway
			}
			return nil, refused
		})
		held := r.resume(t, context.Background())
		first, _ := held.State(context.Background())
		if want := "it could not be found again, trying again: connection refused"; first.Message != want {
			t.Errorf("message = %q, want %q", first.Message, want)
		}
		pass(2 * time.Second)
		said := "401 unauthorized " + strings.Repeat("x", 283) + "…"
		st, _ := held.State(context.Background())
		if want := "it could not be found again, trying again: " + said; st.Message != want || !st.Updated.After(first.Updated) {
			t.Errorf("message = %q, updated %s after; want %q", st.Message, st.Updated.Sub(first.Updated), want)
		}
		if err := r.a.WaitForTasks(context.Background()); err != nil {
			t.Fatal(err)
		}
		words := "agentturn: it could not be found again for 5m0s, and it may still be running at its owner: " + said
		if l := next(t, r.results, "the lost task"); !strings.HasSuffix(l.State.Message, words) {
			t.Errorf("message = %q, want %q", l.State.Message, words)
		}
		r.records(t, "call ended task t lost: "+words)
	})
}

// seekCrossings is how many times each crossing is run.
const seekCrossings = 200

// The try that finds the task returns as the task is cancelled, through the
// handle listed before it or the one listed then.
func TestResumeTaskFoundAsCancelled(t *testing.T) {
	for i := range seekCrossings {
		synctest.Test(t, func(t *testing.T) {
			far := newFarTask()
			r := newSeekRig(t, far, func(_ context.Context, n int) (agenttool.Task, error) {
				if n == 1 {
					return nil, errAway
				}
				return far, nil
			})
			held := r.resume(t, context.Background())
			time.Sleep(time.Second)
			if now := r.a.Tasks()["call"]; now != nil && i%2 == 0 {
				held = now
			}
			if err := held.Cancel(context.Background()); err != nil {
				t.Fatal(err)
			}
			pass(10 * time.Minute)
			if want := len(r.owner.tries()) - 1; far.cancelled() != want {
				t.Errorf("cancels = %d, want %d", far.cancelled(), want)
			}
			l := next(t, r.results, "the cancelled task")
			_, _, _ = l.settled(t)
			if got := r.log.list(); len(got) != 1 || !strings.HasPrefix(got[0], "call ended task t cancelled") {
				t.Errorf("records = %q, want one end", got)
			}
			if l.State.Status != agenttool.TaskCancelled {
				t.Errorf("late = %+v", l.State)
			}
			r.noMore(t)
		})
	}
}

func TestResumeTaskFoundAsClosed(t *testing.T) {
	for i := range seekCrossings {
		ends := i%2 == 0
		synctest.Test(t, func(t *testing.T) {
			far := newFarTask()
			r := newSeekRig(t, far, func(ctx context.Context, n int) (agenttool.Task, error) {
				if n == 1 {
					return nil, errAway
				}
				startedRecord(ctx)
				return far, nil
			})
			r.resume(t, context.Background())
			time.Sleep(time.Second)
			kept, err := r.a.CloseTasksFunc(context.Background(), func(KeptTask) bool { return ends })
			if err != nil {
				t.Fatal(err)
			}
			pass(10 * time.Minute)
			got := r.log.list()
			ended := 0
			for _, rec := range got {
				if strings.Contains(rec, " ended ") {
					ended++
				}
			}
			tried := len(r.owner.tries()) - 1
			switch {
			case ends && (ended != 1 || len(kept) != 0 || far.cancelled() != tried || !strings.Contains(got[len(got)-1], " ended ")):
				t.Errorf("records %q, kept %v, cancels %d, tries %d; want one end, the last", got, kept, far.cancelled(), tried+1)
			case !ends && (ended != 0 || len(kept) != 1 || far.cancelled() != 0):
				t.Errorf("records %q, kept %v, cancels %d; want it left", got, kept, far.cancelled())
			}
			r.noMore(t)
		})
	}
}

// The try returns at the very end of the time there is.
func TestResumeTaskFoundAsTimedOut(t *testing.T) {
	found := 0
	for range seekCrossings {
		synctest.Test(t, func(t *testing.T) {
			far := newFarTask()
			r := newSeekRig(t, far, func(_ context.Context, n int) (agenttool.Task, error) {
				if n == 1 {
					return nil, errAway
				}
				time.Sleep(5*time.Minute - time.Second)
				return far, nil
			})
			r.resume(t, context.Background())
			pass(10 * time.Minute)
			now := r.a.Tasks()["call"]
			if far.cancelled() != 0 {
				t.Errorf("cancels = %d", far.cancelled())
			}
			if now != nil {
				found++
				if err := r.owner.ctx(2).Err(); now != agenttool.Task(far) || err != nil {
					t.Errorf("listed %T, its try's context %v", now, err)
				}
				r.records(t)
			} else {
				next(t, r.results, "the lost task")
				if got := r.log.list(); len(got) != 1 || !strings.HasPrefix(got[0], "call ended task t lost: ") {
					t.Errorf("records = %q, want one end", got)
				}
			}
			r.noMore(t)
		})
	}
	t.Logf("found %d of %d", found, seekCrossings)
}
