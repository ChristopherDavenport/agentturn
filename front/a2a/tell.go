package a2a

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// maxTold is how many messages [Tell] writes on one task.
const maxTold = 32

// ErrNoListener is what [Tell] returns when nobody would read the message.
var ErrNoListener = errors.New("a2a: nobody is listening: the task has ended or waits for its caller's reply")

type tellerKey struct{}

// teller is what [Tell] writes through: one for a task's agent, on its run's
// context, which a parked agent keeps.
type teller struct {
	run context.Context

	mu   sync.Mutex
	exec context.Context  // the execution that is running
	q    eventqueue.Queue // nil while nobody listens
	task a2a.TaskInfoProvider
	told int
	// calls are the origins of the agent's calls, by ID.
	calls map[string]map[string]any
}

// use points t at the execution that is running, its context and queue, or,
// with no queue, at none. It waits for a message being written. A nil t does
// nothing.
func (t *teller) use(exec context.Context, q eventqueue.Queue, task a2a.TaskInfoProvider) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.exec, t.q, t.task = exec, q, task
}

// Tell says text to the caller of the task an agent served by an [Executor]
// is working on, while it goes on working: a working status whose message is
// marked [MetaMessage]. ctx is the context of a tool call the agent runs; a
// child agent run inside a tool, on the call's context, speaks to the same
// caller under the same limit. It returns [ErrNoListener] once the task has
// ended or while it waits for its caller's reply, and an error for blank
// text and past 32 messages on one task.
func Tell(ctx context.Context, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("a2a: Tell: there is nothing to say")
	}
	t, ok := ctx.Value(tellerKey{}).(*teller)
	if !ok {
		return ErrNoListener
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.q == nil || t.run.Err() != nil:
		return ErrNoListener
	case t.told >= maxTold:
		return fmt.Errorf("a2a: Tell: the task has sent %d messages, the limit; put what is left in the final answer", maxTold)
	}
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, t.task, a2a.TextPart{Text: text})
	msg.SetMeta(MetaMessage, true)
	setOrigin(msg, t.calling(ctx))
	// Under the execution's context: a tool's may outlive whoever reads, and a blocked write would hold Execute at use.
	if err := t.q.Write(t.exec, a2a.NewStatusUpdateEvent(t.task, a2a.TaskStateWorking, msg)); err != nil {
		return fmt.Errorf("a2a: Tell: %w", err)
	}
	t.told++
	return nil
}
