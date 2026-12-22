package a2a

// This file is the addressing of a remote task left waiting on a question:
// the question is the answer to the call that met it, and the caller's
// next call of the same conversation is sent on that task. No question is
// matched to an answer; a message goes where the conversation is.

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/a2aproject/a2a-go/a2a"
)

// DefaultWaitingExpiry is how long a task left waiting on a question is
// kept for the next call, unless [WithWaitingExpiry] says otherwise.
const DefaultWaitingExpiry = 30 * time.Minute

// WithWaitingExpiry says how long a remote task left waiting on a question
// is kept for the next call of its conversation; after it the task is
// cancelled (tasks/cancel). Zero or less is [DefaultWaitingExpiry].
func WithWaitingExpiry(d time.Duration) Option { return func(r *remote) { r.waitingExpiry = d } }

// WithQuestionsAsResults has a question the remote agent ends on be the
// call's successful result, inside the call and after a hand-off,
// whatever the callee's relation: the remote task is left waiting rather
// than cancelled, and the next call of the conversation is sent on it. It
// is for a caller that has no other way to ask, as front/a2amcp's client.
// A call that waits on calls escalated to the caller, or on outputs of the
// caller's tools, is not a question, and ends as without it. Off by
// default: inside the call such a task is an [InputRequiredError], and
// after a hand-off only a peer's ([WithoutCancelOnAbort]) is kept so.
func WithQuestionsAsResults() Option { return func(r *remote) { r.questionsAsResults = true } }

// waiting is a remote task left waiting on a question.
type waiting struct {
	id        a2a.TaskID
	contextID string
	// ctx carries the values of the call that left it, for the records.
	ctx   context.Context
	url   string
	timer *time.Timer
}

// asksQuestion reports whether out waits on a question of the remote
// agent's own: not on calls escalated to the caller, nor on outputs of the
// caller's tools.
func asksQuestion(out *outcome) bool {
	if out.state != a2a.TaskStateInputRequired || out.taskID == "" {
		return false
	}
	if out.status == nil {
		return true
	}
	pending, _ := out.status.Metadata[fronta2a.MetaPendingCalls].([]any)
	return len(pending) == 0 && escalatedIn(out.status) == 0
}

// keepWaiting takes the call's end on a question as its result, when the
// call keeps such a task: it remembers the task for the conversation's
// next call and returns the question after what the agent said so far.
func (r *remote) keepWaiting(ctx context.Context, out *outcome, c *callState) (agenttool.Result, bool) {
	if c.detached || !asksQuestion(out) || !r.questionsAsResults && (!c.handed || c.relation() != RelationPeer) {
		return agenttool.Result{}, false
	}
	// A conversation with no name is the one of WithContextID, or none: a
	// task of another context found on resume has no name left.
	if r.conversations && c.key.label == "" && r.contextID != "" && out.contextID != r.contextID {
		return agenttool.Result{}, false
	}
	said := out.artifactText()
	if out.partial {
		said = out.sinceReport()
	}
	question := ""
	if out.status != nil {
		question = partsText(out.status.Parts)
	}
	text := answerAfter(said, question)
	if text != "" {
		text += "\n\n"
	}
	where := ""
	if c.key.label != "" {
		where = fmt.Sprintf(" and conversation %q", c.key.label)
	}
	text += fmt.Sprintf("[agent %s ended its turn waiting for a reply. To reply, call %s again with your reply as the input%s.]", strconv.Quote(r.agentName()), r.name, where)
	r.remember(c.key, &waiting{id: out.taskID, contextID: out.contextID, ctx: context.WithoutCancel(ctx), url: c.url()})
	return agenttool.Result{Output: output(text, out.fileParts()), Details: out.info()}, true
}

// remember keeps w for key until it expires, cancelling a task it
// replaces.
func (r *remote) remember(key convKey, w *waiting) {
	after := r.waitingExpiry
	if after <= 0 {
		after = DefaultWaitingExpiry
	}
	r.waitMu.Lock()
	if r.closed {
		r.waitMu.Unlock()
		r.cancelWaiting(w)
		return
	}
	old := r.waits[key]
	if r.waits == nil {
		r.waits = map[convKey]*waiting{}
	}
	r.waits[key] = w
	w.timer = time.AfterFunc(after, func() {
		r.waitMu.Lock()
		mine := r.waits[key] == w
		if mine {
			delete(r.waits, key)
		}
		r.waitMu.Unlock()
		if mine {
			r.cancelWaiting(w)
		}
	})
	r.waitMu.Unlock()
	if old != nil {
		old.timer.Stop()
		if old.id != w.id {
			r.cancelWaiting(old)
		}
	}
}

// takeWaiting removes and returns the task waiting for key.
func (r *remote) takeWaiting(key convKey) *waiting {
	r.waitMu.Lock()
	defer r.waitMu.Unlock()
	w := r.waits[key]
	if w != nil {
		delete(r.waits, key)
		w.timer.Stop()
	}
	return w
}

// continueWaiting addresses msg to the task waiting for the call's
// conversation, if one still is.
func (r *remote) continueWaiting(ctx context.Context, msg *a2a.Message, c *callState) {
	w := r.takeWaiting(c.key)
	if w == nil {
		return
	}
	now, err := r.client.GetTask(ctx, &a2a.TaskQueryParams{ID: w.id})
	switch {
	case errors.Is(err, a2a.ErrTaskNotFound):
		return
	case err == nil && now.Status.State != a2a.TaskStateInputRequired:
		// It has ended, or moved on without this caller.
		return
	case err == nil:
		c.prior = now
	}
	c.newContext, c.continued = msg.ContextID, true
	msg.TaskID, msg.ContextID = w.id, w.contextID
}

// cancelWaiting sends tasks/cancel for a task nobody will reply to.
func (r *remote) cancelWaiting(w *waiting) {
	ctx, stop := context.WithTimeout(w.ctx, CancelTimeout)
	defer stop()
	_, _ = r.client.CancelTask(ctx, &a2a.TaskIDParams{ID: w.id})
	_ = agenttool.WriteRecord(w.ctx, CancelSent{URL: w.url, Task: string(w.id)})
}

// drop cancels the waiting tasks of the keys that match.
func (r *remote) drop(match func(convKey) bool) {
	r.waitMu.Lock()
	var gone []*waiting
	for k, w := range r.waits {
		if match(k) {
			delete(r.waits, k)
			w.timer.Stop()
			gone = append(gone, w)
		}
	}
	r.waitMu.Unlock()
	for _, w := range gone {
		r.cancelWaiting(w)
	}
}

// Close cancels every task left waiting on a question. A tool closed keeps
// none afterwards.
func (r *remote) Close() error {
	r.waitMu.Lock()
	r.closed = true
	r.waitMu.Unlock()
	r.drop(func(convKey) bool { return true })
	return nil
}
