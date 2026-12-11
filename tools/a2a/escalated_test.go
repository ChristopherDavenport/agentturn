package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
)

// TestAnEscalationNobodyAnswersNamesTheCallsAsked pins what a call
// returns when the remote agent's policy escalated calls to its caller
// and nobody on this side answers: an InputRequiredError that names the
// agent and each call it was asked about with its arguments, in
// tools/agent's words for a child's pending calls, and not a call the
// remote holds beside one. Nothing ran. Streaming and blocking read
// the same.
func TestAnEscalationNobodyAnswersNamesTheCallsAsked(t *testing.T) {
	for _, tc := range []struct {
		name  string
		calls []string
		asked []string
		want  string
	}{
		{"one call", []string{"issue_refund"}, []string{"issue_refund"},
			`agent "Refunds" needs input before it can finish: 1 pending tool call(s): issue_refund({"amount":5})`},
		{"two calls", []string{"issue_refund", "close_account"}, []string{"issue_refund", "close_account"},
			`agent "Refunds" needs input before it can finish: 2 pending tool call(s): issue_refund({"amount":5}) close_account({"amount":5})`},
		{"a call held beside the asked one is not named", []string{"issue_refund", "lookup"}, []string{"issue_refund"},
			`agent "Refunds" needs input before it can finish: 1 pending tool call(s): issue_refund({"amount":5})`},
	} {
		for _, mode := range []string{"streaming", "blocking"} {
			t.Run(tc.name+" "+mode, func(t *testing.T) {
				hook := func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
					if slices.Contains(tc.asked, info.Call.Name) {
						return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "a person approves this"}, nil
					}
					return nil, nil
				}
				e, client, card := serveEscalating(t, tc.calls, hook, false)
				var opts []Option
				if mode == "blocking" {
					opts = append(opts, WithBlocking())
				}
				_, err := New(client, card, opts...).Execute(context.Background(), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"refund me"}`)})
				var ire *InputRequiredError
				if !errors.As(err, &ire) || !errors.Is(err, agentturn.ErrInputRequired) {
					t.Fatalf("err = %v, want an InputRequiredError", err)
				}
				if err.Error() != tc.want || ire.Agent != "Refunds" {
					t.Errorf("err = %q naming %q, want %q", err, ire.Agent, tc.want)
				}
				e.mu.Lock()
				defer e.mu.Unlock()
				for name, n := range e.ran {
					if n != 0 {
						t.Errorf("%s ran %d times before anyone answered", name, n)
					}
				}
			})
		}
	}
}
