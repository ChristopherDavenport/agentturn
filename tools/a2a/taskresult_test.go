package a2a

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/a2a"
)

type callerKey struct{}

// wording is a [WithTaskResult] function that counts its calls and returns,
// with no error, what it was given, worded.
type wording struct {
	t     *testing.T
	calls atomic.Int32
}

func (w *wording) word(ctx context.Context, id a2a.TaskID, res agenttool.Result, err error) (agenttool.Result, error) {
	w.calls.Add(1)
	if id == "" || ctx.Value(callerKey{}) != "me" || ctx.Err() != nil {
		w.t.Errorf("task %q, the caller's value %v, ctx %v", id, ctx.Value(callerKey{}), ctx.Err())
	}
	said := res.Output.Text
	if err != nil {
		said = err.Error()
	}
	return agenttool.Text("worded: " + said), nil
}

func TestWithTaskResultWordsHowATaskEnds(t *testing.T) {
	caller := context.WithValue(context.Background(), callerKey{}, "me")
	handedBack := func(f *following) agenttool.Task {
		ctx, cancel := context.WithCancel(caller)
		defer cancel() // the task outlives the call's context
		return f.takes(ctx).taken()
	}
	found := func(f *following) agenttool.Task {
		sent, err := f.tool.client.SendMessage(context.Background(), &a2a.MessageSendParams{
			Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"}),
			Config:  &a2a.MessageSendConfig{Blocking: new(bool)},
		})
		if err != nil {
			f.t.Fatal(err)
		}
		task, err := f.tool.ResumeTask(caller, agenttool.Background{ID: string(sent.TaskInfo().TaskID)})
		if err != nil {
			f.t.Fatal(err)
		}
		return task
	}
	answer := func(f *following) { f.art("m1", "done"); f.complete() }
	for _, tc := range []struct {
		name  string
		start func(*following) agenttool.Task
		end   func(*following)
		// want is the worded text's start, and has what it holds.
		want, has string
	}{
		{"an answer", handedBack, answer, "worded: done", ""},
		{"a failure", handedBack, func(f *following) { f.status(a2a.TaskStateFailed, "boom", false) }, "worded: the agent's task failed: boom", ""},
		{"a question", handedBack, func(f *following) { f.status(a2a.TaskStateInputRequired, "which?", false) }, "worded: [agent", "which?"},
		{"a task found again", found, answer, "worded: done", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &wording{t: t}
			f := newFollowing(t, WithHandBack(), WithTaskResult(w.word))
			task := tc.start(f)
			tc.end(f)
			st := ended(t, task)
			if st.Status != agenttool.TaskCompleted || st.Result == nil || !strings.HasPrefix(st.Result.Output.Text, tc.want) || !strings.Contains(st.Result.Output.Text, tc.has) {
				t.Errorf("task = %+v, result %+v, want %q", st, st.Result, tc.want)
			}
			if n := w.calls.Load(); n != 1 {
				t.Errorf("called %d times", n)
			}
		})
	}
	t.Run("a cancel", func(t *testing.T) {
		w := &wording{t: t}
		task := handedBack(newFollowing(t, WithHandBack(), WithTaskResult(w.word)))
		if err := task.Cancel(context.Background()); err != nil {
			t.Fatal(err)
		}
		if st := ended(t, task); st.Status != agenttool.TaskCancelled || w.calls.Load() != 0 {
			t.Errorf("task = %+v after %d calls", st, w.calls.Load())
		}
	})
	t.Run("a call answered at once", func(t *testing.T) {
		w := &wording{t: t}
		f := newFollowing(t, WithTaskResult(w.word)).takes(caller)
		answer(f)
		f.answer("done")
		if f.res.Task != nil || w.calls.Load() != 0 {
			t.Errorf("task %v, %d calls", f.res.Task, w.calls.Load())
		}
	})
}

// TestATaskIsNotDoneWhileItsResultIsWorded: the function runs before Done is
// closed and outside the task's lock, and a Cancel meanwhile does not stop it.
func TestATaskIsNotDoneWhileItsResultIsWorded(t *testing.T) {
	refused := errors.New("refused")
	for _, tc := range []struct {
		name   string
		cancel bool
		err    error
		want   agenttool.TaskStatus
	}{
		{"a result", false, nil, agenttool.TaskCompleted},
		{"an error", false, refused, agenttool.TaskFailed},
		{"a result, cancelled meanwhile", true, nil, agenttool.TaskCompleted},
		{"an error, cancelled meanwhile", true, refused, agenttool.TaskCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			f := newFollowing(t, WithHandBack(), WithTaskResult(func(ctx context.Context, _ a2a.TaskID, _ agenttool.Result, _ error) (agenttool.Result, error) {
				close(entered)
				<-release
				if ctx.Err() != nil {
					t.Errorf("ctx = %v", ctx.Err())
				}
				return agenttool.Text("worded"), tc.err
			}))
			task := f.takes(context.Background()).taken()
			f.complete()
			<-entered
			read := make(chan agenttool.TaskState, 1)
			go func() {
				st, _ := task.State(context.Background())
				read <- st
			}()
			select {
			case st := <-read:
				if st.Status != agenttool.TaskWorking {
					t.Errorf("while worded: %+v", st)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the task's state cannot be read while its result is worded")
			}
			select {
			case <-task.Done():
				t.Error("Done while the result is worded")
			default:
			}
			if tc.cancel {
				if err := task.Cancel(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			close(release)
			if st := ended(t, task); st.Status != tc.want {
				t.Errorf("task = %+v, want %s", st, tc.want)
			}
		})
	}
}
