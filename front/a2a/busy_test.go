package a2a

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses/echo"
	"github.com/a2aproject/a2a-go/a2a"
)

// TestABusyContextNamesItsOpenTask pins what a caller over the wire reads
// when its message to a context is refused for the task in flight there: the
// task's ID, in the words and under DetailBusyTask, with the advice the
// server can keep, and nothing of it for another principal.
func TestABusyContextNamesItsOpenTask(t *testing.T) {
	auth := WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice", "b-token": "bob"}))
	for _, tc := range []struct {
		name  string
		opts  []Option
		token string
		// want is the error's text with the open task's ID as TASK.
		want  string
		is    error
		named bool
	}{
		{"with no authentication", nil, "",
			`context "c1" has a task in flight, "TASK"; send again once it has ended`, a2a.ErrInvalidRequest, true},
		{"to its principal", []Option{auth}, "a-token",
			`context "c1" has a task in flight, "TASK"; send again once it has ended`, a2a.ErrInvalidRequest, true},
		{"where it takes messages", []Option{auth, WithDeliverWhileBusy()}, "a-token",
			`context "c1" has a task in flight, "TASK"; send to that task, with its ID as the message's task, or send again once it has ended`, a2a.ErrInvalidRequest, true},
		{"to another principal", []Option{auth, WithDeliverWhileBusy()}, "b-token",
			`task not found`, a2a.ErrTaskNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := &blockingModel{Adapter: &echo.Adapter{}, entered: make(chan struct{}), release: make(chan struct{})}
			exec := New(agentturn.Config{Model: model}, tc.opts...)
			dial := peer(t, exec, &taskStore{})
			alice := dial("a-token")
			first := userMessage("first")
			first.ContextID = "c1"
			res, err := alice.SendMessage(context.Background(), &a2a.MessageSendParams{Message: first, Config: nonBlocking})
			if err != nil {
				close(model.release)
				t.Fatal(err)
			}
			open := res.(*a2a.Task).ID
			<-model.entered
			second := userMessage("second")
			second.ContextID = "c1"
			_, err = dial(tc.token).SendMessage(context.Background(), &a2a.MessageSendParams{Message: second})
			close(model.release)
			var refused *a2a.Error
			if !errors.As(err, &refused) || !errors.Is(err, tc.is) {
				t.Fatalf("the second message = %v, want %v", err, tc.is)
			}
			if got := strings.ReplaceAll(err.Error(), string(open), "TASK"); got != tc.want {
				t.Errorf("text = %q, want %q", got, tc.want)
			}
			if got := refused.Details[DetailBusyTask]; tc.named && got != string(open) || !tc.named && len(refused.Details) != 0 {
				t.Errorf("details = %v, want the task %q named: %v", refused.Details, open, tc.named)
			}
		})
	}
}

// TestAContextACancelHoldsNamesNoTask pins that the task a cancel is ending is
// not offered to a caller as one to send to.
func TestAContextACancelHoldsNamesNoTask(t *testing.T) {
	exec := New(agentturn.Config{Model: &echo.Adapter{}}, WithDeliverWhileBusy())
	_, release, _, _ := exec.claimCancel("c1", "t1")
	defer release()
	_, _, err := exec.claim("c1", "t2", func() {})
	var refused *a2a.Error
	if !errors.As(err, &refused) || !errors.Is(err, ErrConversationBusy) || len(refused.Details) != 0 ||
		refused.Message != `context "c1" has a task in flight; send again once it has ended` {
		t.Errorf("claim = %+v, want refused as busy with no task named", err)
	}
}
