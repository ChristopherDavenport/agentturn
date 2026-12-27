package a2a

import (
	"context"
	"maps"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
)

// MetaOrigin, on a message or an artifact, says where on its sender's
// record its words were written: a JSON object, an [Origin]. It crosses in
// both directions, and only over a connection [WithOrigins] says so of. It
// is for the records of both sides and never for a model.
const MetaOrigin = "agentturn.origin"

// Origin is the value of [MetaOrigin]: a session of the sender's, in the
// session format's terms, and in it the entry that holds the words, on what
// an agent says, or the function call that sent them, on what its caller
// does.
type Origin struct {
	Session string `json:"session"`
	Entry   string `json:"entry,omitempty"`
	Call    string `json:"call,omitempty"`
}

// maxOriginID is the most bytes a member of an [Origin] may have.
const maxOriginID = 256

// WithOrigins says of which principal's connections the two sides tell each
// other where their words were written ([MetaOrigin]): those the host made
// itself, whose far end keeps its record in the same store or is trusted to
// name this one's. exchanged is the host's check, called with the request's
// context and its principal, "" with no authentication. It says nothing else
// of the principal, such as who may decide an approval ([WithChosenBy]).
//
// On such a connection a caller's origin, its session and call, is kept on
// the trigger its message's run is started with or its steer is queued with,
// as the members "session" and "call", and beside them "task", the A2A task.
// What the agent says carries its own: each artifact, what [Tell] says, and
// the status a task works, asks or completes with, where the [Entries] on
// [RecorderFor]'s context hold the item the words are of.
// On any other connection, and without this option, a caller's origin is
// dropped and none is sent: a session's ID and an entry's are the host's own.
func WithOrigins(exchanged func(ctx context.Context, principal string) bool) Option {
	return func(e *Executor) { e.origins = exchanged }
}

// Entries finds where the record of a conversation holds an item:
// agentturn/session's Recorder is one. The agent asks it as each item ends,
// after what [RecorderFor] subscribed has seen it, with the values of the
// task's context and the ID of the item's run (agentturn.RunIDFromContext),
// by which the recorder knows a child's session.
type Entries interface {
	SessionOf(ctx context.Context) string
	EntryOf(ctx context.Context, item openresponses.Item) (string, bool)
}

type entriesKey struct{}

// ContextWithEntries returns ctx carrying r, for a [RecorderFor] to return
// under [WithOrigins].
func ContextWithEntries(ctx context.Context, r Entries) context.Context {
	return context.WithValue(ctx, entriesKey{}, r)
}

// exchanges reports whether origins cross the principal's connection.
func (e *Executor) exchanges(ctx context.Context, principal string) bool {
	return e.origins != nil && e.origins(ctx, principal)
}

// fromCaller is ctx with the origin of the caller's message, and its task, on
// its trigger, where origins cross the connection.
func (e *Executor) fromCaller(ctx context.Context, principal string, msg *a2a.Message, task a2a.TaskID) context.Context {
	if !e.exchanges(ctx, principal) {
		return ctx
	}
	t := agentturn.TriggerFromContext(ctx)
	if t.Kind == "" {
		t.Kind = "a2a"
	}
	extra := make(map[string]any, len(t.Extra)+3)
	maps.Copy(extra, t.Extra)
	extra["task"] = string(task)
	from, _ := msg.Metadata[MetaOrigin].(map[string]any)
	for _, name := range []string{"session", "call"} {
		if v, _ := from[name].(string); v != "" && len(v) <= maxOriginID {
			extra[name] = v
		}
	}
	t.Extra = extra
	return agentturn.ContextWithTrigger(ctx, t)
}

// origins finds the origins of what a task's agent says; nil finds none.
type origins struct{ entries Entries }

func (e *Executor) originsFor(ctx, runCtx context.Context, principal string) *origins {
	entries, ok := runCtx.Value(entriesKey{}).(Entries)
	if !ok || !e.exchanges(ctx, principal) {
		return nil
	}
	return &origins{entries: entries}
}

// of is the origin of item, as metadata holds it, nil when it is not known.
// ctx names the run that made it.
func (o *origins) of(ctx context.Context, item openresponses.Item) map[string]any {
	if o == nil {
		return nil
	}
	entry, ok := o.entries.EntryOf(ctx, item)
	if !ok {
		return nil
	}
	return map[string]any{"session": o.entries.SessionOf(ctx), "entry": entry}
}

// setOrigin marks what is said with its origin, when it is known.
func setOrigin(m interface{ SetMeta(string, any) }, origin map[string]any) {
	if origin != nil {
		m.SetMeta(MetaOrigin, origin)
	}
}

// wrote keeps the origin of the call an agent made, for what its tool tells.
func (t *teller) wrote(callID string, origin map[string]any) {
	if t == nil || origin == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.calls == nil {
		t.calls = map[string]map[string]any{}
	}
	t.calls[callID] = origin
}

// calling is the origin of the call ctx is of; t.mu is held.
func (t *teller) calling(ctx context.Context) map[string]any {
	call, _ := agenttool.CallFrom(ctx)
	return t.calls[call.ID]
}
