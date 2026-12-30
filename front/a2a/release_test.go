package a2a

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// changingRules is a policy by tool name whose rules a test changes while
// calls wait, and the BeforeRelease of a harness that reads them again.
type changingRules struct {
	mu      sync.Mutex
	actions map[string]agentturn.ToolAction
	settled []*agentturn.RunEnd
}

func (r *changingRules) set(actions map[string]agentturn.ToolAction) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.actions = maps.Clone(actions)
}

func (r *changingRules) of(name string) agentturn.ToolAction {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.actions[name]
}

func (r *changingRules) decide(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
	return &agentturn.ToolDecision{Action: r.of(info.Call.Name), Reason: "the rule of " + info.Call.Name}, nil
}

// release refuses an approved call the rules now block and a held one they
// no longer allow, and approves any other held one.
func (r *changingRules) release(_ context.Context, end *agentturn.RunEnd, answers []agentturn.Answer) ([]agentturn.Answer, func(*agentturn.RunEnd), error) {
	refused := func(id, text string) agentturn.Answer {
		return agentturn.Output(openresponses.NewFunctionCallOutput(id, text)).WithBy(agenttool.ByPolicy)
	}
	var out []agentturn.Answer
	for _, p := range end.Pending {
		id, now := p.Call.CallID, r.of(p.Call.Name)
		i := slices.IndexFunc(answers, func(a agentturn.Answer) bool { return a.CallID == id })
		switch {
		case p.Tool == nil:
			out = append(out, refused(id, "no tool"))
		case i >= 0 && (answers[i].Output != nil || now != agentturn.Block):
			out = append(out, answers[i])
		case now == agentturn.Block:
			out = append(out, refused(id, "the rules now block it"))
		case i < 0 && now == agentturn.Defer:
			out = append(out, refused(id, "call it again to be asked"))
		case i < 0:
			out = append(out, agentturn.Approve(id).WithBy(agenttool.ByPolicy).WithReason("released"))
		}
	}
	return out, func(next *agentturn.RunEnd) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.settled = append(r.settled, next)
	}, nil
}

// TestAnApprovalIsHeldToTheRulesOfNow: the caller approves a call the rules
// asked about, and they have changed since. With a BeforeRelease what they
// say now decides, for the approved call and for the one held beside it, and
// the model reads why one did not run.
func TestAnApprovalIsHeldToTheRulesOfNow(t *testing.T) {
	const allow, block, ask = agentturn.Allow, agentturn.Block, agentturn.Defer
	for _, tc := range []struct {
		name          string
		refund, audit agentturn.ToolAction
		reads         bool
		ran           []string
		outputs       []string
	}{
		{"no BeforeRelease", block, block, false, []string{"issue_refund", "audit"}, []string{"issue_refund ran", "audit ran"}},
		{"unchanged", ask, allow, true, []string{"issue_refund", "audit"}, []string{"issue_refund ran", "audit ran"}},
		{"both blocked", block, block, true, nil, []string{"the rules now block it", "the rules now block it"}},
		{"the approved one blocked", block, allow, true, []string{"audit"}, []string{"the rules now block it", "audit ran"}},
		{"the held one asked about", ask, ask, true, []string{"issue_refund"}, []string{"issue_refund ran", "call it again to be asked"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ran []string
			rules := &changingRules{}
			rules.set(map[string]agentturn.ToolAction{"issue_refund": ask})
			cfg := batch([]string{"issue_refund", "audit"}, &ran)
			cfg.BeforeToolCall = rules.decide
			if tc.reads {
				cfg.BeforeRelease = rules.release
			}
			store := &MemoryStore{}
			h := New(cfg, WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})), WithEscalation(), WithConversationStore(store)).RequestHandler()
			send := func(msg *a2a.Message) *a2a.Task {
				t.Helper()
				res, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: msg})
				if err != nil {
					t.Fatal(err)
				}
				return res.(*a2a.Task)
			}
			task := send(userMessage("refund me"))
			rules.set(map[string]agentturn.ToolAction{"issue_refund": tc.refund, "audit": tc.audit})
			done := send(approval(task, waitingOn(t, task), true))
			if done.Status.State != a2a.TaskStateCompleted {
				t.Fatalf("after the answer: task = %s %q", done.Status.State, taskText(done))
			}
			if !slices.Equal(ran, tc.ran) {
				t.Errorf("ran %v, want %v", ran, tc.ran)
			}
			stored, _ := store.Load(context.Background(), task.ContextID)
			outputs := map[string]string{}
			var ids []string
			for _, item := range stored {
				switch it := item.(type) {
				case *openresponses.FunctionCall:
					ids = append(ids, it.CallID)
				case *openresponses.FunctionCallOutput:
					outputs[it.CallID] = it.Output.Text
				}
			}
			for i, want := range tc.outputs {
				if got := outputs[ids[i]]; got != want {
					t.Errorf("the output of call %d = %q, want %q", i+1, got, want)
				}
			}
			if tc.reads && (len(rules.settled) != 1 || rules.settled[0] == nil || rules.settled[0].Reason != agentturn.ReasonDone) {
				t.Errorf("settled = %+v, want the resumed run's end once", rules.settled)
			}
		})
	}
}

// TestAParkedAgentsApprovalIsHeldToTheRulesOfNow: the same for an agent kept
// for its background work.
func TestAParkedAgentsApprovalIsHeldToTheRulesOfNow(t *testing.T) {
	rules := &changingRules{}
	rules.set(map[string]agentturn.ToolAction{"issue_refund": agentturn.Defer})
	rig := asksForARefund(t)
	rig.exec.cfg.BeforeToolCall, rig.exec.cfg.BeforeRelease = rules.decide, rules.release
	task, call := rig.ask(t, userMessage("refund me"))
	rules.set(map[string]agentturn.ToolAction{"issue_refund": agentturn.Block})
	rig.send(t, approval(task, call, true))
	rig.requests(t, 3)
	if n := rig.refunded(); n != 0 {
		t.Errorf("the refund ran %d times, want none", n)
	}
	close(rig.release)
	if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task ended %s %q", done.Status.State, taskText(done))
	}
}

// TestTwoApprovalsOfOneCall: a second approval that comes while the first is
// put to BeforeRelease is refused, and the call runs once. One that comes
// after the call ran answers nothing.
func TestTwoApprovalsOfOneCall(t *testing.T) {
	var ran []string
	var again func()
	cfg := batch([]string{"issue_refund"}, &ran)
	asked := 0
	cfg.BeforeRelease = func(_ context.Context, _ *agentturn.RunEnd, answers []agentturn.Answer) ([]agentturn.Answer, func(*agentturn.RunEnd), error) {
		if asked++; asked == 1 {
			again()
		}
		return answers, nil, nil
	}
	h := New(cfg, WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})), WithEscalation()).RequestHandler()
	send := func(msg *a2a.Message) (*a2a.Task, error) {
		res, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: msg})
		task, _ := res.(*a2a.Task)
		return task, err
	}
	task, err := send(userMessage("refund me"))
	if err != nil {
		t.Fatal(err)
	}
	call := waitingOn(t, task)
	again = func() {
		if got, err := send(approval(task, call, true)); err == nil {
			t.Errorf("a second approval at once was taken: %s", got.Status.State)
		}
	}
	done, err := send(approval(task, call, true))
	if err != nil || done.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("after the approval: %+v, %v", done, err)
	}
	if got, err := send(approval(task, call, true)); err == nil {
		t.Errorf("an approval of a call that ran was taken: %s", got.Status.State)
	}
	if !slices.Equal(ran, []string{"issue_refund"}) || asked != 1 {
		t.Errorf("ran %v, asked %d times; want the refund once", ran, asked)
	}
}

// TestAFailedReleaseLeavesTheTaskWaiting: when BeforeRelease fails on an
// approval, nothing runs, the caller reads a fixed sentence and never the
// hook's words, which are logged, and the same approval is taken once the hook
// answers again. It holds for the call held beside the asked one, and for a
// parked agent.
func TestAFailedReleaseLeavesTheTaskWaiting(t *testing.T) {
	const ask = agentturn.Defer
	secret := errors.New("rules file /etc/secret.json")
	failing := func(rules *changingRules, fail *atomic.Bool) func(context.Context, *agentturn.RunEnd, []agentturn.Answer) ([]agentturn.Answer, func(*agentturn.RunEnd), error) {
		return func(ctx context.Context, end *agentturn.RunEnd, answers []agentturn.Answer) ([]agentturn.Answer, func(*agentturn.RunEnd), error) {
			if fail.Load() {
				return nil, nil, secret
			}
			return rules.release(ctx, end, answers)
		}
	}
	waits := func(t *testing.T, task *a2a.Task, call string) {
		t.Helper()
		if task.Status.State != a2a.TaskStateInputRequired || waitingOn(t, task) != call {
			t.Fatalf("after the hook failed: task = %s %q; want it waiting on %s", task.Status.State, taskText(task), call)
		}
		if text := taskText(task); !strings.Contains(text, UndecidedText) || strings.Contains(text, "secret") {
			t.Errorf("the caller read %q", text)
		}
	}
	t.Run("a new agent", func(t *testing.T) {
		var ran []string
		var fail atomic.Bool
		var logged bytes.Buffer
		rules := &changingRules{}
		rules.set(map[string]agentturn.ToolAction{"issue_refund": ask, "audit": agentturn.Allow})
		cfg := batch([]string{"issue_refund", "audit"}, &ran)
		cfg.BeforeToolCall, cfg.BeforeRelease = rules.decide, failing(rules, &fail)
		h := New(cfg, WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})), WithEscalation()).RequestHandler(a2asrv.WithLogger(slog.New(slog.NewTextHandler(&logged, nil))))
		send := func(msg *a2a.Message) *a2a.Task {
			t.Helper()
			res, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: msg})
			if err != nil {
				t.Fatal(err)
			}
			return res.(*a2a.Task)
		}
		task := send(userMessage("refund me"))
		call := waitingOn(t, task)
		fail.Store(true)
		for range 2 {
			waits(t, send(approval(task, call, true)), call)
		}
		if len(ran) != 0 {
			t.Errorf("ran %v while the hook failed", ran)
		}
		if !strings.Contains(logged.String(), secret.Error()) {
			t.Errorf("the hook's error is not in the log: %q", logged.String())
		}
		fail.Store(false)
		if done := send(approval(task, call, true)); done.Status.State != a2a.TaskStateCompleted || !slices.Equal(ran, []string{"issue_refund", "audit"}) {
			t.Errorf("approved again: %s %q, ran %v", done.Status.State, taskText(done), ran)
		}
	})
	t.Run("a parked agent", func(t *testing.T) {
		var fail atomic.Bool
		rules := &changingRules{}
		rules.set(map[string]agentturn.ToolAction{"issue_refund": ask})
		rig := asksForARefund(t)
		rig.exec.cfg.BeforeToolCall, rig.exec.cfg.BeforeRelease = rules.decide, failing(rules, &fail)
		task, call := rig.ask(t, userMessage("refund me"))
		fail.Store(true)
		res, err := rig.h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: approval(task, call, true)})
		if err != nil {
			t.Fatal(err)
		}
		waits(t, res.(*a2a.Task), call)
		rig.stillRunning(t, "when the hook failed")
		if n := rig.refunded(); n != 0 {
			t.Errorf("the refund ran %d times while the hook failed", n)
		}
		fail.Store(false)
		rig.send(t, approval(task, call, true))
		rig.requests(t, 3)
		if n := rig.refunded(); n != 1 {
			t.Errorf("the refund ran %d times, want once", n)
		}
		close(rig.release)
		if done := rig.final(t, task.ID); done.Status.State != a2a.TaskStateCompleted {
			t.Errorf("task ended %s %q", done.Status.State, taskText(done))
		}
	})
}
