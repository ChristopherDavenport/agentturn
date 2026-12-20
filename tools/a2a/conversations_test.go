package a2a

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// contextual answers every message with the context id it arrived on,
// "ctx=<id>", and keeps the ids the callers sent.
type contextual struct {
	mu   sync.Mutex
	sent []string
	gate chan struct{} // when set, the first message waits on it
	once sync.Once
}

func (c *contextual) Execute(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	c.mu.Lock()
	c.sent = append(c.sent, rc.Message.ContextID)
	c.mu.Unlock()
	if c.gate != nil {
		c.once.Do(func() { <-c.gate })
	}
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCompleted, a2a.NewMessageForTask(a2a.MessageRoleAgent, rc, a2a.TextPart{Text: "ctx=" + rc.ContextID}))
	ev.Final = true
	return q.Write(ctx, ev)
}

func (c *contextual) Cancel(ctx context.Context, rc *a2asrv.RequestContext, q eventqueue.Queue) error {
	ev := a2a.NewStatusUpdateEvent(rc, a2a.TaskStateCanceled, nil)
	ev.Final = true
	return q.Write(ctx, ev)
}

func say(t *testing.T, tool agenttool.Tool, conversation string) (string, error) {
	t.Helper()
	args := map[string]string{"input": "hi"}
	if conversation != "" {
		args["conversation"] = conversation
	}
	b, _ := json.Marshal(args)
	res, err := tool.Execute(context.Background(), agenttool.Call{ID: "c", Args: b})
	return strings.TrimPrefix(res.Output.Text, "ctx="), err
}

func TestConversationsKeepOneContextPerLabel(t *testing.T) {
	agent := &contextual{}
	client, card := serve(t, agent, nil)
	tool := New(client, card, WithConversations())
	if !strings.Contains(string(tool.Parameters()), `"conversation"`) {
		t.Fatalf("schema %s has no conversation", tool.Parameters())
	}
	a1, err := say(t, tool, "a")
	if err != nil || a1 == "" {
		t.Fatalf("first a = %q %v", a1, err)
	}
	b1, _ := say(t, tool, "b")
	a2, _ := say(t, tool, "a")
	b2, _ := say(t, tool, "b")
	d1, _ := say(t, tool, "")
	d2, _ := say(t, tool, "")
	if a1 == b1 || a1 != a2 || b1 != b2 {
		t.Errorf("contexts a %q %q, b %q %q: want one per label, each continued", a1, a2, b1, b2)
	}
	if d1 == a1 || d1 == b1 || d1 == d2 {
		t.Errorf("omitted label got %q %q, want a fresh context each call, as without the option", d1, d2)
	}
	agent.mu.Lock()
	defer agent.mu.Unlock()
	if want := []string{"", "", a1, b1, "", ""}; strings.Join(agent.sent, ",") != strings.Join(want, ",") {
		t.Errorf("the agent was sent context ids %q, want %q", agent.sent, want)
	}
}

func TestADefaultConversationKeepsWithContextID(t *testing.T) {
	agent := &contextual{}
	client, card := serve(t, agent, nil)
	tool := New(client, card, WithConversations(), WithContextID("fixed"))
	if _, err := say(t, tool, ""); err != nil {
		t.Fatal(err)
	}
	agent.mu.Lock()
	defer agent.mu.Unlock()
	if len(agent.sent) != 1 || agent.sent[0] != "fixed" {
		t.Errorf("sent %q, want the WithContextID's", agent.sent)
	}
}

func TestWithoutConversationsTheSchemaIsUnchanged(t *testing.T) {
	client, card := serve(t, &contextual{}, nil)
	if got := string(New(client, card).Parameters()); strings.Contains(got, "conversation") {
		t.Errorf("schema %s names a conversation without the option", got)
	}
}

func TestABadConversationLabelIsRefused(t *testing.T) {
	client, card := serve(t, &contextual{}, nil)
	tool := New(client, card, WithConversations())
	for _, label := range []string{"Upper", "has space", "under_score", strings.Repeat("a", 65)} {
		if _, err := say(t, tool, label); err == nil || !strings.Contains(err.Error(), "conversation") {
			t.Errorf("label %q: err = %v, want a refusal naming the conversation", label, err)
		}
	}
	if _, err := say(t, tool, strings.Repeat("a", 64)); err != nil {
		t.Errorf("a 64 byte label: %v", err)
	}
}

func TestTwoFirstCallsOfALabelShareItsContext(t *testing.T) {
	gate := make(chan struct{})
	agent := &contextual{gate: gate}
	client, card := serve(t, agent, nil)
	tool := New(client, card, WithConversations())
	got := make(chan string, 2)
	go func() { v, _ := say(t, tool, "x"); got <- v }()
	for { // the first call has reached the agent
		agent.mu.Lock()
		n := len(agent.sent)
		agent.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	go func() { v, _ := say(t, tool, "x"); got <- v }()
	time.Sleep(100 * time.Millisecond)
	agent.mu.Lock()
	if len(agent.sent) != 1 {
		t.Errorf("the second first call reached the agent before the first's context was known: %q", agent.sent)
	}
	agent.mu.Unlock()
	close(gate)
	a, b := <-got, <-got
	if a == "" || a != b {
		t.Errorf("contexts %q %q, want one shared", a, b)
	}
}

func sayIn(ctx context.Context, tool agenttool.Tool, conversation string) (string, error) {
	b, _ := json.Marshal(map[string]string{"input": "hi", "conversation": conversation})
	res, err := tool.Execute(ctx, agenttool.Call{ID: "c", Args: b})
	return strings.TrimPrefix(res.Output.Text, "ctx="), err
}

func TestConversationsBelongToTheirScope(t *testing.T) {
	client, card := serve(t, &contextual{}, nil)
	tool := New(client, card, WithConversations())
	one := ContextWithConversationScope(context.Background(), "one")
	two := ContextWithConversationScope(context.Background(), "two")
	a1, _ := sayIn(one, tool, "main")
	b1, _ := sayIn(two, tool, "main")
	a2, _ := sayIn(one, tool, "main")
	b2, _ := sayIn(two, tool, "main")
	if a1 == "" || a1 == b1 || a1 != a2 || b1 != b2 {
		t.Errorf("scope one %q %q, scope two %q %q: want each its own, each continued", a1, a2, b1, b2)
	}
}

// TestWaitersGoOnWhenTheFirstCallFails: several calls wait for a label's
// first call, which ends without a context id; they all end with one
// context, and none is left spinning on the dead label.
func TestWaitersGoOnWhenTheFirstCallFails(t *testing.T) {
	gate := make(chan struct{})
	agent := &contextual{gate: gate}
	client, card := serve(t, agent, nil)
	tool := New(client, card, WithConversations())
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() { _, err := sayIn(firstCtx, tool, "x"); firstErr <- err }()
	waitFor(t, "the first call to reach the agent", func() bool {
		agent.mu.Lock()
		defer agent.mu.Unlock()
		return len(agent.sent) == 1
	})
	got := make(chan string, 3)
	for range 3 {
		go func() { v, _ := sayIn(context.Background(), tool, "x"); got <- v }()
	}
	time.Sleep(100 * time.Millisecond) // the waiters are on the label before the first call ends
	cancelFirst()
	if err := <-firstErr; err == nil {
		t.Fatal("the first call did not fail")
	}
	close(gate)
	var ids []string
	for range 3 {
		select {
		case v := <-got:
			ids = append(ids, v)
		case <-time.After(10 * time.Second):
			t.Fatal("a waiter never ended")
		}
	}
	if ids[0] == "" || ids[0] != ids[1] || ids[1] != ids[2] {
		t.Errorf("contexts %q, want one shared", ids)
	}
	agent.mu.Lock()
	defer agent.mu.Unlock()
	if len(agent.sent) > 5 {
		t.Errorf("the agent saw %d messages, want the failed first, one new first and the waiters' (at most 5)", len(agent.sent))
	}
}

func TestLabelsOfAScopeAreCapped(t *testing.T) {
	old := maxLabels
	maxLabels = 3
	defer func() { maxLabels = old }()
	client, card := serve(t, &contextual{}, nil)
	tool := New(client, card, WithConversations())
	one := ContextWithConversationScope(context.Background(), "one")
	for _, l := range []string{"a", "b", "c"} {
		if _, err := sayIn(one, tool, l); err != nil {
			t.Fatalf("label %s: %v", l, err)
		}
	}
	if _, err := sayIn(one, tool, "d"); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Errorf("the fourth label: err = %v, want a refusal that says the labels are used up", err)
	}
	if _, err := sayIn(one, tool, "a"); err != nil {
		t.Errorf("a known label after the cap: %v", err)
	}
	if _, err := sayIn(ContextWithConversationScope(context.Background(), "two"), tool, "d"); err != nil {
		t.Errorf("another scope has its own cap: %v", err)
	}
}

func TestForgettingAScopeDropsItsLabelsAlone(t *testing.T) {
	client, card := serve(t, &contextual{}, nil)
	tool := New(client, card, WithConversations())
	one := ContextWithConversationScope(context.Background(), "one")
	two := ContextWithConversationScope(context.Background(), "two")
	a1, _ := sayIn(one, tool, "main")
	b1, _ := sayIn(two, tool, "main")
	ForgetConversationScope(tool, "one")
	r := tool.(*remote)
	if conversationLabels(r, "one") != 0 || conversationLabels(r, "two") != 1 {
		t.Errorf("labels left: one %d, two %d; want 0 and 1", conversationLabels(r, "one"), conversationLabels(r, "two"))
	}
	a2, _ := sayIn(one, tool, "main")
	b2, _ := sayIn(two, tool, "main")
	if a2 == a1 || b2 != b1 {
		t.Errorf("after forgetting scope one: one %q then %q, two %q then %q; want a new context for one and the old for two", a1, a2, b1, b2)
	}
	// A tool made without the option, and one that is not ours, are left alone.
	ForgetConversationScope(New(client, card), "one")
	ForgetConversationScope(agenttool.NewFunc("x", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) { return agenttool.Result{}, nil }), "one")
}
