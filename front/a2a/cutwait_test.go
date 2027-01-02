package a2a

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
)

// A record that hangs on the run that answers a cut run's calls holds the
// conversation no longer than the bound: the task ends as the cut run did,
// the store gets the outputs, and the next message is served.
func TestCutCallsOverARecordThatHangs(t *testing.T) {
	rig := newCutRig(t, cutCases()[2])
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var mu sync.Mutex
	attached := 0
	exec, h := rig.serve(WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
		mu.Lock()
		attached++
		hangs := attached == 1
		mu.Unlock()
		// held is what a recorder holds across a write, and what its detach
		// waits for.
		var held sync.Mutex
		runs := 0
		off := a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
			held.Lock()
			defer held.Unlock()
			if _, ok := ev.(*agentturn.RunStart); ok {
				if runs++; hangs && runs == 2 {
					<-release
				}
			}
			return nil
		})
		return ctx, func() {
			off()
			held.Lock()
			defer held.Unlock()
		}, nil
	}))
	exec.answerWait = 50 * time.Millisecond
	done := make(chan []string, 1)
	var task *a2a.Task
	go func() {
		task = rig.cut(h)
		done <- rig.stored(task)
	}()
	select {
	case got := <-done:
		if !slices.Equal(got, rig.tc.want) {
			t.Errorf("the conversation is\n%q\nwant\n%q", got, rig.tc.want)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the hung record holds the task")
	}
	if !strings.Contains(taskText(task), "the stream broke") {
		t.Errorf("task = %s, want the stream's error", taskText(task))
	}
	want := append(slices.Clone(rig.tc.want), "user: again")
	if got := rig.next(h, task); !slices.Equal(got, want) {
		t.Errorf("the model reads\n%q\nwant\n%q", got, want)
	}
}
