package agentturn

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// closingTask is a task of another owner in a state its test sets. watched, when
// set, is called each time its Done is asked for.
type closingTask struct {
	mu       sync.Mutex
	st       agenttool.TaskState
	done     chan struct{}
	watched  func()
	canceled func(*closingTask) error
}

func newClosingTask() *closingTask {
	return &closingTask{st: agenttool.TaskState{ID: "t1", Status: agenttool.TaskWorking}, done: make(chan struct{})}
}

func (t *closingTask) ID() string { return "t1" }
func (t *closingTask) Done() <-chan struct{} {
	if t.watched != nil {
		t.watched()
	}
	return t.done
}
func (t *closingTask) State(context.Context) (agenttool.TaskState, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.st, nil
}
func (t *closingTask) Cancel(context.Context) error {
	if t.canceled == nil {
		return nil
	}
	return t.canceled(t)
}
func (t *closingTask) end(status agenttool.TaskStatus) {
	t.mu.Lock()
	t.st.Status = status
	if status == agenttool.TaskCompleted {
		r := taskText("the answer is 42")
		t.st.Result = &r
	}
	t.mu.Unlock()
	close(t.done)
}

// closingAgent is an agent whose one call handed back task, with its records and the
// late results it queued without starting a run.
func closingAgent(t *testing.T, task agenttool.Task) (*Agent, *backgroundLog, func() []string) {
	t.Helper()
	remote := agenttool.NewFunc("remote", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		r := taskText("under way")
		r.Task = task
		return r, nil
	})
	var mu sync.Mutex
	var queued []string
	log := &backgroundLog{}
	a := New(Config{
		Model: &taskModel{calls: []string{"remote"}}, Tools: []agenttool.Tool{remote}, Tasks: true, ToolRecorder: log.record,
		RedeliverLate: func(ctx context.Context, a *Agent, items ...openresponses.Item) error {
			mu.Lock()
			defer mu.Unlock()
			for _, it := range items {
				base, _ := Unhide(it)
				l, _ := openresponses.ItemLate(base)
				queued = append(queued, string(l.Status)+" "+base.(*openresponses.FunctionCallOutput).Output.Text)
			}
			return a.Redeliver(ctx, items...)
		},
	})
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	return a, log, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(queued)
	}
}

func endedRecords(log *backgroundLog) (out []string) {
	for _, r := range log.list() {
		if _, reason, ok := strings.Cut(r, " ended task t1 "); ok {
			out = append(out, reason)
		}
	}
	return out
}

// TestATaskEndedAsTheSessionClosesIsRecordedAndQueued: a task of another owner that has
// ended when the close reaches it is not let go of as one still running: its end is
// on the record as it was, and its late result is queued for the resumed session.
func TestATaskEndedAsTheSessionClosesIsRecordedAndQueued(t *testing.T) {
	// The watcher finds the end and the close at once, and picks one: many
	// times, so that each is picked.
	for range 40 {
		task := newClosingTask()
		var a *Agent
		made := make(chan struct{})
		task.watched = func() {
			<-made
			<-a.taskState().closed.Done()
		}
		var log *backgroundLog
		var queued func() []string
		a, log, queued = closingAgent(t, task)
		close(made)
		task.end(agenttool.TaskCompleted)
		kept, err := a.CloseTasks(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(kept) != 0 {
			t.Fatalf("kept %+v, want none: the task had ended", kept)
		}
		if got := endedRecords(log); !slices.Equal(got, []string{"completed"}) {
			t.Fatalf("ended records = %q, want one, completed", got)
		}
		if got := queued(); !slices.Equal(got, []string{"completed the answer is 42"}) {
			t.Fatalf("queued = %q, want the task's result", got)
		}
	}
}

// TestALateResultHeldAtTheCloseIsQueued: a late result that waits for the agent to be
// released from WhileIdle is queued when the session closes first.
func TestALateResultHeldAtTheCloseIsQueued(t *testing.T) {
	task := newClosingTask()
	a, log, queued := closingAgent(t, task)
	err := a.WhileIdle(func() error {
		task.end(agenttool.TaskCompleted)
		for len(endedRecords(log)) == 0 {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(3 * heldRetry)
		_, err := a.CloseTasks(context.Background())
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := queued(); !slices.Equal(got, []string{"completed the answer is 42"}) {
		t.Errorf("queued = %q, want the task's result", got)
	}
}

// TestCloseTasksOfACancelledTask: what the close makes of a task of another owner that
// was to be cancelled, by the agent before the close or by the close itself.
func TestCloseTasksOfACancelledTask(t *testing.T) {
	refuse := errors.New("not taken")
	// 29 bytes and then two a rune: the cut at 300 falls inside one.
	bounded := "aborted: the deploy goes on   still:  " + strings.Repeat("é", 135) + "…"
	for _, tc := range []struct {
		name string
		// aborted cancels the task before the close, and ends has the close
		// cancel it.
		aborted, ends bool
		cancel        func(*closingTask) error
		reason        []string
		queued        []string
		kept          bool
		timesOut      bool
	}{
		{name: "aborted, ends a moment later", aborted: true, cancel: func(t *closingTask) error {
			time.AfterFunc(50*time.Millisecond, func() { t.end(agenttool.TaskCancelled) })
			return nil
		}, reason: []string{"cancelled: aborted"}, queued: []string{"cancelled aborted"}},
		{name: "aborted, and its owner says more", aborted: true, cancel: func(t *closingTask) error {
			t.st.Message = "the deploy it began goes on"
			t.end(agenttool.TaskCancelled)
			return nil
		}, reason: []string{"cancelled: aborted: the deploy it began goes on"}, queued: []string{"cancelled aborted: the deploy it began goes on"}},
		{name: "aborted, and its owner says much, over lines", aborted: true, cancel: func(t *closingTask) error {
			t.st.Message = "the deploy goes on\r\n\tstill:\u2028 " + strings.Repeat("é", 400)
			t.end(agenttool.TaskCancelled)
			return nil
		}, reason: []string{"cancelled: " + bounded}, queued: []string{"cancelled " + bounded}},
		{name: "aborted, and its owner gives the reason back", aborted: true, cancel: func(t *closingTask) error {
			t.st.Message = CancelReasonAborted
			t.end(agenttool.TaskCancelled)
			return nil
		}, reason: []string{"cancelled: aborted"}, queued: []string{"cancelled aborted"}},
		{name: "aborted, but completes", aborted: true, cancel: func(t *closingTask) error {
			time.AfterFunc(50*time.Millisecond, func() { t.end(agenttool.TaskCompleted) })
			return nil
		}, reason: []string{"completed"}, queued: []string{"completed the answer is 42"}},
		{name: "aborted, and never ends", aborted: true, cancel: func(*closingTask) error { return nil }, kept: true, timesOut: true},
		{name: "aborted, which is refused", aborted: true, cancel: func(*closingTask) error { return refuse }, kept: true},
		{name: "cancelled by the close", ends: true, cancel: func(t *closingTask) error {
			t.end(agenttool.TaskCancelled)
			return nil
		}, reason: []string{"cancelled: session closed"}},
		{name: "completes as the close cancels it", ends: true, cancel: func(t *closingTask) error {
			t.end(agenttool.TaskCompleted)
			return errors.New("it has ended")
		}, reason: []string{"completed"}, queued: []string{"completed the answer is 42"}},
		{name: "fails of the close's cancel", ends: true, cancel: func(t *closingTask) error {
			t.end(agenttool.TaskFailed)
			return nil
		}, reason: []string{"failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newClosingTask()
			var once sync.Once
			task.canceled = func(ct *closingTask) (err error) {
				once.Do(func() { err = tc.cancel(ct) })
				return err
			}
			a, log, queued := closingAgent(t, task)
			if tc.aborted {
				ts := a.taskState()
				ts.mu.Lock()
				run := ts.live["t1"].runID
				ts.mu.Unlock()
				ts.runEnded(run, true, false)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if tc.timesOut {
				ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
			}
			defer cancel()
			kept, err := a.CloseTasksFunc(ctx, func(KeptTask) bool { return tc.ends })
			if (err != nil) != tc.timesOut {
				t.Errorf("err = %v, want one: %v", err, tc.timesOut)
			}
			if tc.kept != (len(kept) == 1) {
				t.Errorf("kept %+v, want the task: %v", kept, tc.kept)
			}
			if got := endedRecords(log); !slices.Equal(got, tc.reason) {
				t.Errorf("ended records = %q, want %q", got, tc.reason)
			}
			if got := queued(); !slices.Equal(got, tc.queued) {
				t.Errorf("queued = %q, want %q", got, tc.queued)
			}
		})
	}
}

// TestATaskThatEndsAsTheCloseGivesUp: a cancelled task that ends in the moment the
// close's context does is either ended on the record or returned as left running,
// never both and never neither.
func TestATaskThatEndsAsTheCloseGivesUp(t *testing.T) {
	for i := range 300 {
		task := newClosingTask()
		a, log, _ := closingAgent(t, task)
		ts := a.taskState()
		ts.mu.Lock()
		run := ts.live["t1"].runID
		ts.mu.Unlock()
		ts.runEnded(run, true, false)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Duration(i%10) * 20 * time.Microsecond)
			go cancel()
			task.end(agenttool.TaskCancelled)
		}()
		kept, _ := a.CloseTasks(ctx)
		ts.watchers.Wait()
		if n := len(endedRecords(log)); n+len(kept) != 1 {
			t.Fatalf("run %d: %d ended records and %d kept, want one of the two", i, n, len(kept))
		}
	}
}

// TestATaskHandedBackEndedAfterTheClose: a call that returns after the close with a
// task that has already ended has its result queued, the agent's own task and
// another owner's.
func TestATaskHandedBackEndedAfterTheClose(t *testing.T) {
	for _, own := range []bool{true, false} {
		var a *Agent
		tool := agenttool.NewFunc("late", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
			ended := newClosingTask()
			ended.end(agenttool.TaskCompleted)
			r := taskText("under way")
			r.Task = ended
			if own {
				tasks, _ := agenttool.TasksFrom(ctx)
				tk, err := tasks.Start(ctx, func(context.Context) (agenttool.Result, error) { return taskText("the answer is 42"), nil })
				if err != nil {
					return agenttool.Result{}, err
				}
				<-tk.Done()
				r.Task = tk
			}
			_, err := a.CloseTasks(context.Background())
			return r, err
		})
		log := &backgroundLog{}
		a = New(Config{Model: &taskModel{calls: []string{"late"}}, Tools: []agenttool.Tool{tool}, Tasks: true, ToolRecorder: log.record})
		end, err := a.Prompt(context.Background(), openresponses.UserText("go"))
		if err != nil {
			t.Fatal(err)
		}
		var outputs []string
		for _, it := range end.Items {
			if out, ok := it.(*openresponses.FunctionCallOutput); ok {
				outputs = append(outputs, out.Output.Text)
			}
		}
		if !slices.Equal(outputs, []string{"under way", "the answer is 42"}) {
			t.Errorf("own %v: the call's outputs = %q, want the immediate one and then the result", own, outputs)
		}
		n := 0
		for _, r := range log.list() {
			if strings.HasSuffix(r, " completed") {
				n++
			}
		}
		if n != 1 {
			t.Errorf("own %v: records = %q, want one end, completed", own, log.list())
		}
	}
}
