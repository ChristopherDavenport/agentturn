package a2a

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// callsAllThenDone calls every tool it names in one response and, once
// any call has its output, answers "done".
type callsAllThenDone []string

func (m callsAllThenDone) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	for _, item := range req.Input {
		if _, ok := item.(*openresponses.FunctionCallOutput); ok {
			if err := em.Item(&openresponses.Message{Role: openresponses.RoleAssistant, Content: openresponses.Contents{&openresponses.OutputText{Text: "done"}}}); err != nil {
				return err
			}
			return em.Complete()
		}
	}
	for _, name := range m {
		w, err := em.FunctionCall("", name)
		if err != nil {
			return err
		}
		if err := w.Arguments(`{}`); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
	}
	return em.Complete()
}

// batch is a configuration whose model calls names in one response,
// whose policy asks about issue_refund and lets every other call run,
// and whose tools run one at a time and say in ran that they did.
func batch(names []string, ran *[]string) agentturn.Config {
	var mu sync.Mutex
	var tools []agenttool.Tool
	for _, name := range names {
		tools = append(tools, agenttool.NewFunc(name, "", json.RawMessage(`{"type":"object"}`),
			func(context.Context, agenttool.Call) (agenttool.Result, error) {
				mu.Lock()
				*ran = append(*ran, name)
				mu.Unlock()
				return agenttool.Text(name + " ran"), nil
			}))
	}
	return agentturn.Config{Model: callsAllThenDone(names), Tools: tools, ToolExecution: agentturn.ExecSequential,
		BeforeToolCall: holds("issue_refund", "a person approves refunds")}
}

// TestACallAllowedAfterAnAskedOneWaitsForTheAnswer pins the batch rule
// of WithEscalation: a call the policy lets run, made after a call of
// the same response the caller is asked about, does not run ahead of
// it. It is held beside the asked call and not put to the caller; an
// approval runs both in the model's order, and a refusal refuses the
// asked call alone: the call held beside it runs, as the siblings of a
// call a person declines run in the primary's loop. A call allowed
// before the asked one runs at once.
func TestACallAllowedAfterAnAskedOneWaitsForTheAnswer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		calls   []string
		approve bool
		// before and after are the tools that have run when the caller
		// is asked and when it has answered.
		before, after []string
		outputs       map[string]string
	}{
		{name: "approved", calls: []string{"issue_refund", "lookup"}, approve: true,
			after:   []string{"issue_refund", "lookup"},
			outputs: map[string]string{"issue_refund": "issue_refund ran", "lookup": "lookup ran"}},
		{name: "refused", calls: []string{"issue_refund", "lookup"},
			after:   []string{"lookup"},
			outputs: map[string]string{"issue_refund": "the caller alice refused this call", "lookup": "lookup ran"}},
		{name: "a call before the asked one runs at once", calls: []string{"lookup", "issue_refund"}, approve: true,
			before: []string{"lookup"}, after: []string{"lookup", "issue_refund"},
			outputs: map[string]string{"lookup": "lookup ran", "issue_refund": "issue_refund ran"}},
		{name: "calls on both sides, approved", calls: []string{"lookup", "issue_refund", "audit"}, approve: true,
			before: []string{"lookup"}, after: []string{"lookup", "issue_refund", "audit"},
			outputs: map[string]string{"audit": "audit ran"}},
		{name: "calls on both sides, refused", calls: []string{"lookup", "issue_refund", "audit"},
			before: []string{"lookup"}, after: []string{"lookup", "audit"},
			outputs: map[string]string{"lookup": "lookup ran", "issue_refund": "the caller alice refused this call", "audit": "audit ran"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ran []string
			store := &MemoryStore{}
			h := New(batch(tc.calls, &ran), WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})), WithEscalation(), WithConversationStore(store)).RequestHandler()
			alice := as("a-token")
			res, err := h.OnSendMessage(alice, &a2a.MessageSendParams{Message: userMessage("refund me")})
			if err != nil {
				t.Fatal(err)
			}
			task := res.(*a2a.Task)
			if task.Status.State != a2a.TaskStateInputRequired {
				t.Fatalf("task = %s, want input-required", task.Status.State)
			}
			if !slices.Equal(ran, tc.before) {
				t.Errorf("before the caller answered %v ran, want %v", ran, tc.before)
			}
			esc, _ := task.Status.Message.Metadata[MetaEscalatedCalls].([]any)
			if len(esc) != 1 || esc[0].(map[string]any)["name"] != "issue_refund" {
				t.Fatalf("the caller is asked about %v, want issue_refund alone", task.Status.Message.Metadata[MetaEscalatedCalls])
			}
			approval := Approval{CallID: esc[0].(map[string]any)["call_id"].(string), Approve: tc.approve}
			res, err = h.OnSendMessage(alice, &a2a.MessageSendParams{Message: a2a.NewMessageForTask(a2a.MessageRoleUser, task, ApprovalPart(approval))})
			if err != nil {
				t.Fatal(err)
			}
			if done := res.(*a2a.Task); done.Status.State != a2a.TaskStateCompleted {
				t.Fatalf("after the answer: task = %s %q", done.Status.State, taskText(done))
			}
			if !slices.Equal(ran, tc.after) {
				t.Errorf("after the caller answered %v ran, want %v", ran, tc.after)
			}
			stored, _ := store.Load(context.Background(), task.ContextID)
			names, outputs := map[string]string{}, map[string]string{}
			for _, item := range stored {
				switch it := item.(type) {
				case *openresponses.FunctionCall:
					names[it.CallID] = it.Name
				case *openresponses.FunctionCallOutput:
					outputs[names[it.CallID]] = it.Output.Text
				}
			}
			for name, want := range tc.outputs {
				if outputs[name] != want {
					t.Errorf("the output of %s = %q, want %q", name, outputs[name], want)
				}
			}
		})
	}
}

// TestWithoutEscalationNoCallIsHeldBesideAnAskedOne pins that the batch
// rule is WithEscalation's alone: where the serving side's own elicitor
// answers the policy's question, inside the hook, the calls after the
// asked one are decided as the policy decided them and the task ends
// in one run.
func TestWithoutEscalationNoCallIsHeldBesideAnAskedOne(t *testing.T) {
	var ran []string
	var asked []agentturn.AskedCall
	var decisions []*agentturn.ToolDecision
	cfg := batch([]string{"issue_refund", "lookup"}, &ran)
	cfg.ToolElicitor = answering(agenttool.ActionAccept, &asked)
	task := sendTask(t, a2asrv.NewHandler(New(cfg, WithRecorderFor(decisionsOf(&decisions)))), userMessage("refund me"))
	if task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("task = %s %q, want completed", task.Status.State, taskText(task))
	}
	if !slices.Equal(ran, []string{"issue_refund", "lookup"}) {
		t.Errorf("ran %v, want both calls in the model's order", ran)
	}
	if len(asked) != 1 || asked[0].Name != "issue_refund" {
		t.Errorf("the elicitor was asked about %+v, want issue_refund alone", asked)
	}
	for _, d := range decisions {
		if d != nil && d.Held {
			t.Errorf("a call was held: %+v", d)
		}
	}
}
