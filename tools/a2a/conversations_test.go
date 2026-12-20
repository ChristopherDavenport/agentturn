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
