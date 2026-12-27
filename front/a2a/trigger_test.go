package a2a

import (
	"context"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
)

// TestACallersTriggerIsNeverTheMessages: a program that serves an agent in its
// own process and calls its handler directly calls it under a context that may
// say a person typed something. What the message holds is another agent's words
// all the same: the run it starts, the one its answer resumes and the steer it
// is are of kind a2a, with and without an authenticator.
func TestACallersTriggerIsNeverTheMessages(t *testing.T) {
	person := agentturn.Trigger{Kind: agentturn.TriggerHuman, Ref: "me", Source: "terminal", Extra: map[string]any{"at": "tty"}}
	for name, tc := range map[string]struct {
		opts []Option
		ref  string
	}{
		"no authenticator": {},
		"an authenticator": {opts: []Option{WithAuthenticator(tokenAuth(map[string]string{"a": "alice"}))}, ref: "alice"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := agentturn.ContextWithTrigger(as("a"), person)
			entered, release := make(chan struct{}), make(chan struct{})
			ran := make(chan agentturn.Trigger, 1)
			work := agenttool.New("work", "works until released", func(ctx context.Context, _ struct{}) (string, error) {
				ran <- agentturn.TriggerFromContext(ctx)
				close(entered)
				<-release
				return "worked", nil
			})
			via := &triggering{}
			opts := append([]Option{WithDeliverWhileBusy(), WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
				return ContextWithRedeliverer(ctx, via), nil, nil
			})}, tc.opts...)
			h := New(agentturn.Config{Model: &worksOnce{}, Tools: []agenttool.Tool{work}}, opts...).RequestHandler()
			res, err := h.OnSendMessage(ctx, &a2a.MessageSendParams{Message: userMessage("work"), Config: nonBlocking})
			if err != nil {
				t.Fatal(err)
			}
			task := res.(*a2a.Task)
			<-entered
			steer := a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.TextPart{Text: "again"})
			if _, err := h.OnSendMessage(ctx, &a2a.MessageSendParams{Message: steer, Config: nonBlocking}); err != nil {
				t.Fatal(err)
			}
			close(release)
			if got := <-ran; got.Kind != "a2a" || got.Ref != tc.ref || got.Source != "" || got.Extra != nil {
				t.Errorf("the run's trigger is %+v", got)
			}
			via.mu.Lock()
			defer via.mu.Unlock()
			if len(via.triggers) != 1 || via.triggers[0].Kind != "a2a" || via.triggers[0].Ref != tc.ref || via.triggers[0].Extra["at"] != nil {
				t.Errorf("the steer's triggers are %+v", via.triggers)
			}
		})
	}
}

// TestAHostSaysACallerIsThePersonsClient: a host that knows its one caller to
// be the person's own client says so of a run on the context its RecorderFor
// returns.
func TestAHostSaysACallerIsThePersonsClient(t *testing.T) {
	var got agentturn.Trigger
	work := agenttool.New("work", "", func(ctx context.Context, _ struct{}) (string, error) {
		got = agentturn.TriggerFromContext(ctx)
		return "worked", nil
	})
	h := New(agentturn.Config{Model: &worksOnce{}, Tools: []agenttool.Tool{work}},
		WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
			return agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: agentturn.TriggerHuman}), nil, nil
		})).RequestHandler()
	sendTask(t, h, userMessage("work"))
	if got.Kind != agentturn.TriggerHuman {
		t.Errorf("the run's trigger is %+v", got)
	}
}
