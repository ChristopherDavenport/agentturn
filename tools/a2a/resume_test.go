package a2a

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
)

// TestResumeTaskLosesOnlyATaskTheAgentDoesNotHave: an agent that cannot be
// asked has not said its task is gone, so the harness may ask again.
func TestResumeTaskLosesOnlyATaskTheAgentDoesNotHave(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name  string
		setup func(*following)
		ctx   context.Context
		id    string
		lost  bool
		says  string
		is    error
	}{
		{name: "not reached", setup: func(f *following) { f.net.down.Store(true) }, id: "t", says: `task "t" could not be found again: agent "Remote" `},
		{name: "the context ended", ctx: ended, id: "t", says: `task "t" could not be found again: context canceled`, is: context.Canceled},
		{name: "unknown", id: "t", lost: true, says: `task "t" could not be found again: agent "Remote" refused the message: task not found`, is: a2a.ErrTaskNotFound},
		{name: "no task named", lost: true, says: "the record names no task"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFollowing(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			ctx := tc.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			task, err := f.tool.ResumeTask(ctx, agenttool.Background{ID: tc.id})
			if task != nil || err == nil {
				t.Fatalf("task %v, err %v; want an error", task, err)
			}
			if errors.Is(err, agenttool.ErrTaskLost) != tc.lost || errors.Is(err, agenttool.ErrTaskDetached) {
				t.Errorf("err = %v, lost %v, want %v", err, errors.Is(err, agenttool.ErrTaskLost), tc.lost)
			}
			if !strings.Contains(err.Error(), tc.says) || tc.is != nil && !errors.Is(err, tc.is) {
				t.Errorf("err = %q, want it saying %q and wrapping %v", err, tc.says, tc.is)
			}
		})
	}
}

// TestATaskOfAnAgentAwayAtResumeIsFound: the harness goes on asking, and the
// task ends as the one handed back would have.
func TestATaskOfAnAgentAwayAtResumeIsFound(t *testing.T) {
	f := newFollowing(t)
	sent, err := f.tool.client.SendMessage(context.Background(), &a2a.MessageSendParams{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"}),
		Config:  &a2a.MessageSendConfig{Blocking: new(bool)},
	})
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(agentturn.Config{Model: relays{tool: "remote"}, Tools: []agenttool.Tool{f.tool}, Tasks: true})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })

	f.net.down.Store(true)
	if err := a.ResumeTask(ctx, "c1", f.tool, agenttool.Background{ID: string(sent.TaskInfo().TaskID)}); err != nil {
		t.Fatal(err)
	}
	held := a.Tasks()["c1"]
	if held == nil {
		t.Fatal("the task of an agent away is not listed")
	}
	if st, _ := held.State(ctx); st.Status != agenttool.TaskWorking {
		t.Fatalf("state = %+v, want working", st)
	}
	f.net.down.Store(false)
	f.art("m1", "one")
	f.complete()
	select {
	case <-held.Done():
	case <-ctx.Done():
		t.Fatal("the task was never found again")
	}
	if st, _ := held.State(ctx); st.Status != agenttool.TaskCompleted || st.Result == nil || st.Result.Output.Text != "one" {
		t.Errorf("state = %+v, want completed with the agent's answer", st)
	}
	if err := a.WaitForTasks(ctx); err != nil {
		t.Fatal(err)
	}
}
