package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// releases answers for the calls end lists with text as the policy's
// refusal, or with the answers as given when text is empty.
func releases(text string, seen *[]RunEnd) func(context.Context, *RunEnd, []Answer) ([]Answer, func(*RunEnd), error) {
	return func(_ context.Context, end *RunEnd, answers []Answer) ([]Answer, func(*RunEnd), error) {
		*seen = append(*seen, *end)
		if text == "" {
			return answers, nil, nil
		}
		var out []Answer
		for _, p := range end.Pending {
			out = append(out, Output(openresponses.NewFunctionCallOutput(p.Call.CallID, text)).WithBy(agenttool.ByPolicy).WithReason("rule r"))
		}
		return out, nil, nil
	}
}

// TestAskReadsTheRulesAgain: a call accepted when asked, a nested one the
// loop asks about and one a hook asks about itself, is put to BeforeRelease
// after the answer, one hook at a time, and does not run when it says so.
func TestAskReadsTheRulesAgain(t *testing.T) {
	failing := func(context.Context, *RunEnd, []Answer) ([]Answer, func(*RunEnd), error) {
		return nil, nil, errors.New("no rules")
	}
	silent := func(context.Context, *RunEnd, []Answer) ([]Answer, func(*RunEnd), error) { return nil, nil, nil }
	for _, tc := range []struct {
		name   string
		inHook bool
		answer agenttool.Answer
		// text is what BeforeRelease refuses with; release stands for it.
		text    string
		release func(context.Context, *RunEnd, []Answer) ([]Answer, func(*RunEnd), error)
		ran     int
		by      string
		reason  string
	}{
		{name: "a nested call still allowed", answer: agenttool.Answer{Action: agenttool.ActionAccept}, ran: 1, by: "human", reason: "rule r"},
		{name: "a nested call denied since", answer: agenttool.Answer{Action: agenttool.ActionAccept, Note: "go on"}, text: "denied now", by: "policy", reason: "denied now; the user said: go on"},
		{name: "a nested call declined", answer: agenttool.Answer{Action: agenttool.ActionDecline}, text: "denied now", by: "human", reason: "declined when asked: rule r"},
		{name: "a hook's call still allowed", inHook: true, answer: agenttool.Answer{Action: agenttool.ActionAccept}, ran: 1, by: "human", reason: "rule r"},
		{name: "a hook's call denied since", inHook: true, answer: agenttool.Answer{Action: agenttool.ActionAccept}, text: "denied now", by: "policy", reason: "denied now"},
		{name: "an error", answer: agenttool.Answer{Action: agenttool.ActionAccept}, release: failing, by: "policy", reason: "the call did not run: whether it still may could not be decided"},
		{name: "no answer for it", answer: agenttool.Answer{Action: agenttool.ActionAccept}, release: silent, by: "policy", reason: "the call did not run: nothing says it still may"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ran := 0
			read := agenttool.New("read", "reads", func(context.Context, echoArgs) (string, error) { ran++; return "contents", nil })
			eval := agenttool.New("eval", "runs code", func(ctx context.Context, _ echoArgs) (string, error) {
				_, err := Invoke(ctx, "read", json.RawMessage(`{"text":"x"}`))
				return "ran", err
			})
			tools := []agenttool.Tool{eval, read}
			if tc.inHook {
				tools = []agenttool.Tool{read}
			}
			var seen []RunEnd
			release := tc.release
			if release == nil {
				release = releases(tc.text, &seen)
			}
			cfg := Config{Model: &echo.Adapter{}, Tools: tools, MaxTurns: 1, BeforeRelease: release,
				ToolElicitor: answers(tc.answer),
				BeforeToolCall: func(ctx context.Context, info ToolCallInfo) (*ToolDecision, error) {
					if info.Call.Name != "read" {
						return nil, nil
					}
					d := &ToolDecision{Action: Defer, Reason: "rule r", By: "policy"}
					if tc.inHook {
						d, _ = Ask(ctx, AskedCall{CallID: info.Call.CallID, Name: "read", Args: info.Args, Decision: d})
					}
					return d, nil
				}}
			events, end, err := collect(t, Run(context.Background(), nil, openresponses.Items{openresponses.UserText("x")}, cfg))
			if err != nil || end.Reason == ReasonError {
				t.Fatalf("err=%v end=%+v", err, end)
			}
			var got *ToolDecision
			for _, ev := range events {
				if e, ok := ev.(*ToolStart); ok && e.Name == "read" {
					got = e.Decision
				}
			}
			if ran != tc.ran || got == nil || got.By != tc.by || got.Reason != tc.reason {
				t.Errorf("ran %d, decision %+v; want %d, by %s, %q", ran, got, tc.ran, tc.by, tc.reason)
			}
			if tc.answer.Action == agenttool.ActionDecline && len(seen) != 0 {
				t.Errorf("a declined call was put to BeforeRelease: %+v", seen)
			}
			for _, e := range seen {
				if p := e.Pending; e.RunID != end.RunID || len(p) != 1 || p[0].Tool == nil || p[0].Decision.Reason != "rule r" || p[0].Reason != PendingDeferred {
					t.Errorf("BeforeRelease saw run %q (of %q), %+v", e.RunID, end.RunID, p)
				}
			}
		})
	}
}

// TestResumePutsItsAnswersToBeforeRelease: what it returns is what the agent
// goes on with; answers Resume refuses never reach it, and its error leaves
// the call pending.
func TestResumePutsItsAnswersToBeforeRelease(t *testing.T) {
	ran := 0
	var seen []RunEnd
	var settled []*RunEnd
	refuse := errors.New("no rules")
	cfg := Config{Model: &echo.Adapter{}, MaxTurns: 1,
		Tools: []agenttool.Tool{agenttool.New("read", "reads", func(context.Context, echoArgs) (string, error) { ran++; return "contents", nil })},
		BeforeToolCall: func(context.Context, ToolCallInfo) (*ToolDecision, error) {
			return &ToolDecision{Action: Defer, Reason: "rule r"}, nil
		},
		BeforeRelease: func(ctx context.Context, end *RunEnd, answers []Answer) ([]Answer, func(*RunEnd), error) {
			if refuse != nil {
				return nil, nil, refuse
			}
			out, _, err := releases("denied now", &seen)(ctx, end, answers)
			return out, func(next *RunEnd) { settled = append(settled, next) }, err
		}}
	a := New(cfg)
	end, err := a.Prompt(context.Background(), openresponses.UserText("x"))
	if err != nil || end.Reason != ReasonInputRequired {
		t.Fatalf("end = %+v, %v", end, err)
	}
	id := end.Pending[0].Call.CallID
	if _, err := a.Resume(context.Background(), Approve(id), Approve(id)); !errors.Is(err, ErrNotPending) {
		t.Errorf("two answers for one call: err = %v", err)
	}
	if _, err := a.Resume(context.Background(), Approve(id)); !errors.Is(err, refuse) || len(a.State().Pending) != 1 {
		t.Errorf("err = %v, %d pending; want the hook's error and the call pending", err, len(a.State().Pending))
	}
	refuse = nil
	next, err := a.Resume(context.Background(), Approve(id))
	if err != nil || ran != 0 {
		t.Fatalf("resumed: %v, ran %d times", err, ran)
	}
	if len(seen) != 1 || seen[0].RunID != end.RunID {
		t.Errorf("BeforeRelease saw %+v, want run %s once", seen, end.RunID)
	}
	if len(settled) != 1 || settled[0] != next {
		t.Errorf("settled with %+v, want the resumed run's end", settled)
	}
	said := ""
	for _, item := range next.Items {
		if out, ok := item.(*openresponses.FunctionCallOutput); ok {
			said = out.Output.Text
		}
	}
	if !strings.Contains(said, "denied now") {
		t.Errorf("the model read %q", said)
	}
}

// TestACallIsReleasedOnce: a Resume whose calls another Resume ran while its
// BeforeRelease was asked runs nothing, and says that they are not pending.
func TestACallIsReleasedOnce(t *testing.T) {
	var a *Agent
	var id string
	ran, asked, settled := 0, 0, []*RunEnd{}
	cfg := Config{Model: &echo.Adapter{}, MaxTurns: 1,
		Tools: []agenttool.Tool{agenttool.New("read", "reads", func(context.Context, echoArgs) (string, error) { ran++; return "contents", nil })},
		BeforeToolCall: func(context.Context, ToolCallInfo) (*ToolDecision, error) {
			return &ToolDecision{Action: Defer, Reason: "rule r"}, nil
		},
		BeforeRelease: func(ctx context.Context, _ *RunEnd, answers []Answer) ([]Answer, func(*RunEnd), error) {
			if asked++; asked == 1 {
				if _, err := a.Resume(ctx, Approve(id)); err != nil {
					t.Errorf("the other Resume: %v", err)
				}
			}
			return answers, func(next *RunEnd) { settled = append(settled, next) }, nil
		}}
	a = New(cfg)
	end, err := a.Prompt(context.Background(), openresponses.UserText("x"))
	if err != nil || end.Reason != ReasonInputRequired {
		t.Fatalf("end = %+v, %v", end, err)
	}
	id = end.Pending[0].Call.CallID
	next, err := a.Resume(context.Background(), Approve(id))
	if !errors.Is(err, ErrNotPending) || next != nil {
		t.Errorf("the overtaken Resume: %+v, %v; want ErrNotPending", next, err)
	}
	if ran != 1 {
		t.Errorf("the call ran %d times, want once", ran)
	}
	if len(settled) != 2 || settled[0] == nil || settled[1] != nil {
		t.Errorf("settled with %+v, want the run's end, then nil", settled)
	}
}

// TestAReleaseHookThatPanics: as with any hook the loop does not recover it.
// Out of Resume it unwinds to the host, nothing has run and the call waits for
// the same answer. In a run it unwinds the tool whose nested call was asked
// about, so that tool fails, the nested call does not run and the run goes on.
func TestAReleaseHookThatPanics(t *testing.T) {
	panics := true
	hook := func(_ context.Context, _ *RunEnd, answers []Answer) ([]Answer, func(*RunEnd), error) {
		if panics {
			panic("no rules")
		}
		return answers, nil, nil
	}
	ran := 0
	read := agenttool.New("read", "reads", func(context.Context, echoArgs) (string, error) { ran++; return "contents", nil })
	ask := func(_ context.Context, info ToolCallInfo) (*ToolDecision, error) {
		if info.Call.Name != "read" {
			return nil, nil
		}
		return &ToolDecision{Action: Defer, Reason: "rule r"}, nil
	}
	t.Run("Resume", func(t *testing.T) {
		a := New(Config{Model: &echo.Adapter{}, MaxTurns: 1, Tools: []agenttool.Tool{read}, BeforeToolCall: ask, BeforeRelease: hook})
		end, err := a.Prompt(context.Background(), openresponses.UserText("x"))
		if err != nil || end.Reason != ReasonInputRequired {
			t.Fatalf("end = %+v, %v", end, err)
		}
		id := end.Pending[0].Call.CallID
		func() {
			defer func() {
				if r := recover(); r != "no rules" {
					t.Errorf("recovered %v, want the hook's panic", r)
				}
			}()
			_, _ = a.Resume(context.Background(), Approve(id))
		}()
		if st := a.State(); ran != 0 || st.Running || len(st.Pending) != 1 {
			t.Fatalf("after the panic: ran %d, running %v, %d pending; want the call waiting", ran, st.Running, len(st.Pending))
		}
		panics = false
		if _, err := a.Resume(context.Background(), Approve(id)); err != nil || ran != 1 {
			t.Errorf("answered again: %v, ran %d times", err, ran)
		}
	})
	t.Run("Ask", func(t *testing.T) {
		ran, panics = 0, true
		var second error
		eval := agenttool.New("eval", "runs code", func(ctx context.Context, _ echoArgs) (string, error) {
			defer func() {
				// The hooks are free for the next call, and the panic goes on.
				panics = false
				_, second = Invoke(ctx, "read", json.RawMessage(`{"text":"x"}`))
			}()
			_, err := Invoke(ctx, "read", json.RawMessage(`{"text":"x"}`))
			return "ran", err
		})
		cfg := Config{Model: &echo.Adapter{}, MaxTurns: 1, Tools: []agenttool.Tool{eval, read},
			BeforeToolCall: ask, BeforeRelease: hook, ToolElicitor: answers(agenttool.Answer{Action: agenttool.ActionAccept})}
		events, end, err := collect(t, Run(context.Background(), nil, openresponses.Items{openresponses.UserText("x")}, cfg))
		if err != nil || end.Reason == ReasonError {
			t.Fatalf("err=%v end=%+v", err, end)
		}
		failed := false
		for _, ev := range events {
			if e, ok := ev.(*ToolEnd); ok && e.Name == "eval" {
				failed = e.Err != nil
			}
		}
		if !failed || second != nil || ran != 1 {
			t.Errorf("the tool failed = %v, then %v, ran %d; want it failed and the next call run", failed, second, ran)
		}
	})
}
