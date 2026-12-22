package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sync"

	"github.com/ChristopherDavenport/agenttool"
)

// conversationArgs are the arguments of a tool made [WithConversations].
type conversationArgs struct {
	Input        string `json:"input" desc:"The request for the agent, in natural language"`
	Conversation string `json:"conversation,omitempty" desc:"A label for the conversation: the same label continues it, a new label starts another, omitted is the default conversation. Lowercase letters, digits and hyphens, at most 64 bytes"`
}

var conversationLabel = regexp.MustCompile(`^[a-z0-9-]{1,64}$`)

// WithConversations lets the caller name the conversation of each call:
// the tool's schema gains an optional string argument, conversation, and
// the A2A context id of a call is the one the agent answered the first
// call of that label with. A label is lowercase letters, digits and
// hyphens, at most 64 bytes; any other is an error result. A call without
// one is the default conversation, which is [WithContextID]'s, as without
// this option. Two concurrent first calls of a label: the second waits
// for the context id the first's agent answers with, and if that call
// ends without one, goes first itself. A label belongs to the scope of the
// call's context ([ContextWithConversationScope]), at most 256 to a
// scope. The labels live in the tool value
// and are not kept across a restart: a resumed task ([agenttool.TaskResumer])
// keeps the context id it has, and a label starts a new conversation.
// Off by default.
func WithConversations() Option { return func(r *remote) { r.conversations = true } }

// conversation is one label: its context id, once the agent has named
// one, and ready, closed then or when the call that was to learn it ended.
type conversation struct {
	mu    sync.Mutex
	id    string
	ready chan struct{}
	once  sync.Once
}

// learn records the context id the agent answered with.
func (v *conversation) learn(id string) {
	if v == nil || id == "" {
		return
	}
	v.mu.Lock()
	if v.id == "" {
		v.id = id
	}
	v.mu.Unlock()
	v.once.Do(func() { close(v.ready) })
}

// finish releases a call waiting on the label without an id.
func (v *conversation) finish() { v.once.Do(func() { close(v.ready) }) }

type scopeKey struct{}

// ContextWithConversationScope returns ctx carrying the scope the
// conversation labels of a call of a tool made [WithConversations] belong
// to. Whoever serves one tool value to several callers gives each its own
// scope, so one caller's labels never reach another's conversations; a
// label is a conversation of its scope alone. The empty scope is the one
// of a harness that is the only caller, and what a call without a scope
// has.
func ContextWithConversationScope(ctx context.Context, scope string) context.Context {
	return context.WithValue(ctx, scopeKey{}, scope)
}

func scopeOf(ctx context.Context) string {
	s, _ := ctx.Value(scopeKey{}).(string)
	return s
}

// maxLabels is how many labels one scope holds; a variable so a test can
// lower it.
var maxLabels = 256

// convKey is a label of a scope.
type convKey struct{ scope, label string }

func (v *conversation) get() string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.id
}

// enter returns the label's conversation, and whether the caller is its
// first, who must finish it, once its context id is known or the call
// ended.
func (r *remote) enter(key convKey) (*conversation, bool, error) {
	r.convMu.Lock()
	defer r.convMu.Unlock()
	if v, ok := r.convs[key]; ok {
		return v, false, nil
	}
	if r.convs == nil {
		r.convs = map[convKey]*conversation{}
	}
	n := 0
	for k := range r.convs {
		if k.scope == key.scope {
			n++
		}
	}
	if n >= maxLabels {
		return nil, false, fmt.Errorf("invalid arguments: conversation %q is a new label and %d are already in use; use one of them", key.label, maxLabels)
	}
	v := &conversation{ready: make(chan struct{})}
	r.convs[key] = v
	return v, true, nil
}

// contextFor decodes a call of a tool made [WithConversations]: the input,
// the context id its message is sent on, and the conversation to teach
// (nil for the default or a known one) with the function that ends the
// call's claim on it.
func (r *remote) contextFor(ctx context.Context, raw json.RawMessage) (input, contextID string, learn *conversation, done func(), err error) {
	done = func() {}
	args, err := agenttool.Decode[conversationArgs](raw)
	if err != nil {
		return "", "", nil, done, err
	}
	if args.Conversation == "" {
		return args.Input, r.contextID, nil, done, nil
	}
	if !conversationLabel.MatchString(args.Conversation) {
		return "", "", nil, done, fmt.Errorf("invalid arguments: conversation %q must be lowercase letters, digits and hyphens, at most 64 bytes", args.Conversation)
	}
	key := convKey{scopeOf(ctx), args.Conversation}
	for {
		v, first, err := r.enter(key)
		if err != nil {
			return "", "", nil, done, err
		}
		if first {
			return args.Input, "", v, func() {
				// Forgotten before the waiters are woken, so one that
				// finds no id goes first on a label that is not there
				// and does not spin on this one.
				if v.get() == "" {
					r.forget(key, v)
				}
				v.finish()
			}, nil
		}
		select {
		case <-v.ready:
		case <-ctx.Done():
			return "", "", nil, done, errors.New("a2a: " + context.Cause(ctx).Error())
		}
		if id := v.get(); id != "" {
			return args.Input, id, nil, done, nil
		}
		// The first call ended without a context id: go again, first.
	}
}

// forget drops v, which never learned an id, so the next call is first.
func (r *remote) forget(key convKey, v *conversation) {
	r.convMu.Lock()
	defer r.convMu.Unlock()
	if r.convs[key] == v {
		delete(r.convs, key)
	}
}

// ForgetConversationScope drops what a tool of this package holds for a
// scope: the labels of one made [WithConversations], and the tasks left
// waiting on a question, which it cancels; for any other tool it does
// nothing. A host that gave a caller a scope
// ([ContextWithConversationScope]) calls it when the caller is gone. The
// conversations at the agent are not ended by it: only the tool's memory
// of which label named which context is.
func ForgetConversationScope(tool agenttool.Tool, scope string) {
	r, ok := tool.(*remote)
	if !ok {
		return
	}
	r.forgetWaiting(func(k convKey) bool { return k.scope == scope })
	if !r.conversations {
		return
	}
	r.convMu.Lock()
	defer r.convMu.Unlock()
	for k := range r.convs {
		if k.scope == scope {
			delete(r.convs, k)
		}
	}
}

// conversationLabels reports how many labels the tool holds in scope; for
// a test.
func conversationLabels(r *remote, scope string) int {
	r.convMu.Lock()
	defer r.convMu.Unlock()
	n := 0
	for k := range r.convs {
		if k.scope == scope {
			n++
		}
	}
	return n
}
