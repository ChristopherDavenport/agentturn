package a2a

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/a2a"
)

// TestWhatAModelReadsOfAFailure pins the words of each kind of failure,
// and that the cause is still found through them.
func TestWhatAModelReadsOfAFailure(t *testing.T) {
	cause := errors.New("dial tcp: connection refused")
	const secret = "https://agent.example/a2a?key=abc"
	unreached := &url.Error{Op: "Post", URL: secret, Err: cause}
	busy := a2a.NewError(a2a.ErrInvalidRequest, "send again once it has ended")
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want string
		is   error
	}{
		{"not reached", nil, cause, `agent "W" could not be reached: dial tcp: connection refused`, cause},
		{"its address is not told", nil, fmt.Errorf("%w (after the connection to it was lost: %w)", unreached, unreached), `agent "W" could not be reached: Post its address: dial tcp: connection refused (after the connection to it was lost: Post its address: dial tcp: connection refused)`, cause},
		{"refused", nil, busy, `agent "W" refused the message: send again once it has ended`, a2a.ErrInvalidRequest},
		{"an unknown task", nil, a2a.NewError(a2a.ErrTaskNotFound, "task not found"), `agent "W" refused the message: task not found`, a2a.ErrTaskNotFound},
		{"not signed in", nil, a2a.NewError(a2a.ErrUnauthenticated, "bad token abc"), `agent "W" refused the message: this program is not signed in to it`, a2a.ErrUnauthenticated},
		{"not allowed", nil, a2a.NewError(a2a.ErrUnauthorized, "scope x"), `agent "W" refused the message: this program is not allowed to do that`, a2a.ErrUnauthorized},
		{"not allowed, over HTTP", nil, fmt.Errorf("unexpected HTTP status: 403 Forbidden: %w", cause), `agent "W" refused the message: this program is not allowed to do that`, cause},
		{"not recorded", nil, fmt.Errorf("%w: %w", errUnrecorded, cause), `the task of agent "W" could not be recorded: dial tcp: connection refused`, cause},
		{"the call's context ended", ended, fmt.Errorf("failed to send: %w", context.Canceled), "context canceled", context.Canceled},
		{"a lost task", nil, fmt.Errorf("%w: its own words", agenttool.ErrTaskLost), "agenttool: the task was lost: its own words", agenttool.ErrTaskLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := tc.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			err := (&remote{agent: "W"}).plain(ctx, tc.err)
			if err.Error() != tc.want || !errors.Is(err, tc.is) {
				t.Errorf("error = %q, want %q wrapping %v", err, tc.want, tc.is)
			}
		})
	}
}

// TestLostContactDoesNotTellTheAddress pins it for a task in the background.
func TestLostContactDoesNotTellTheAddress(t *testing.T) {
	cause := &url.Error{Op: "Post", URL: "https://agent.example/a2a?key=abc", Err: errors.New("no route to host")}
	err := (&remote{agent: "W"}).lostSight("t", time.Unix(0, 0), cause)
	want := `agenttool: the task was lost: contact with agent "W" was lost at 1970-01-01T00:00:00Z; its task "t" may still be running there and was not cancelled: Post its address: no route to host`
	if err.Error() != want || !errors.Is(err, cause) {
		t.Errorf("error = %q, want %q", err, want)
	}
}

// TestACallsFailureIsInPlainWords pins the words where the calls return.
func TestACallsFailureIsInPlainWords(t *testing.T) {
	f := newFollowing(t)
	f.net.deaf.Store(true)
	_, err := f.start().end()
	if want := `agent "Remote" could not be reached: unexpected HTTP status: 503 Service Unavailable`; err == nil || err.Error() != want {
		t.Errorf("error = %v, want %q", err, want)
	}

	_, err = f.tool.ResumeTask(context.Background(), agenttool.Background{ID: "t"})
	if want := `agenttool: the task was lost: task "t" could not be found again: agent "Remote" refused the message: task not found`; err == nil || err.Error() != want || !errors.Is(err, a2a.ErrTaskNotFound) {
		t.Errorf("error = %v, want %q", err, want)
	}
}

// TestAStateThatIsNoAnswerIsSaidInWords pins that no protocol state is
// printed.
func TestAStateThatIsNoAnswerIsSaidInWords(t *testing.T) {
	for state, want := range map[a2a.TaskState]string{
		"":                        "the agent gave no answer",
		a2a.TaskStateSubmitted:    "the agent stopped before it finished its task",
		a2a.TaskStateWorking:      "the agent stopped before it finished its task",
		a2a.TaskStateUnknown:      "the agent stopped before it finished its task",
		a2a.TaskStateAuthRequired: "the agent needs credentials it was not given; that is for the person who set it up",
	} {
		o := &outcome{state: state, taskID: "t"}
		if _, err := o.result(); err == nil || err.Error() != want {
			t.Errorf("state %q: error = %v, want %q", state, err, want)
		}
	}
}
