package a2a

// This file is the addressing of a remote task left waiting on a question:
// the question is the answer to the call that met it, and the caller's
// next call of the same conversation is sent on that task. No question is
// matched to an answer; a message goes where the conversation is.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
)

// DefaultWaitingExpiry is how long a task left waiting on a question is
// kept for the next call, unless [WithWaitingExpiry] says otherwise.
const DefaultWaitingExpiry = 30 * time.Minute

// WithWaitingExpiry says how long a remote task left waiting on a question
// is kept for the next call of its conversation; after it the task is
// cancelled (tasks/cancel). Zero or less is [DefaultWaitingExpiry].
//
// A task that ends its turn on a question is left waiting, and the call's
// result is the question. While one waits in a conversation, the next call
// of that conversation by the caller it asked is the reply: the message is
// sent on that task. To start something new instead, name another
// conversation ([WithConversations]) or close the tool; a tool with no
// conversation labels has one conversation, so its caller cannot start
// anything new with it until the question is replied to or expires. The
// caller it asked is the one whose transcript holds the call that met the
// question; a call with no transcript on its context, a host's own, is
// taken as that caller. A [WithInputRequired] hook answers questions
// itself, and then none is left waiting.
//
// The waits are in memory: a restart forgets them and leaves the remote
// task waiting, uncancelled.
func WithWaitingExpiry(d time.Duration) Option { return func(r *remote) { r.waitingExpiry = d } }

// Why a task no longer waits.
const (
	goneExpired = "it expired"
	goneClosed  = "the tool was closed"
	goneThere   = "the agent no longer has it waiting"
)

// waiting is a remote task left waiting on a question, or, once gone is
// set, what is left to say of one that no longer waits.
type waiting struct {
	// owner is the call that left it.
	owner     string
	id        a2a.TaskID
	contextID string
	// ctx carries the values of the call that left it, for the records.
	ctx   context.Context
	url   string
	gone  string
	timer *time.Timer
}

// owns reports whether the call of ctx is of the caller that the call owner
// was of: its transcript holds owner. A context with no transcript, a
// host's own call, has no one to tell apart.
func owns(ctx context.Context, owner string) bool {
	t, ok := agentturn.TranscriptFromContext(ctx)
	if !ok {
		return true
	}
	return slices.ContainsFunc(t, func(it openresponses.Item) bool {
		call, ok := it.(*openresponses.FunctionCall)
		return ok && call.CallID == owner
	})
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

// lineBreaks are what a reader may take for the end of a line.
var lineBreaks = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\v", "\n", "\f", "\n", "\u0085", "\n", "\u2028", "\n", "\u2029", "\n")

// fenced is the remote agent's text, each line marked as its own so that
// none reads as the harness's.
func fenced(text string) string {
	return "  | " + strings.ReplaceAll(lineBreaks.Replace(text), "\n", "\n  | ")
}

// keepWaiting takes the call's end on a question as its result, unless a
// [WithInputRequired] hook answers this tool's questions: it keeps the task
// for the next call of the conversation and returns the question after
// what the agent said so far.
func (r *remote) keepWaiting(ctx context.Context, out *outcome, c *callState) (agenttool.Result, bool) {
	if c.detached || r.inputRequired != nil || !asksQuestion(out) {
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
	// The question is kept; any other task the call leaves is not.
	if t := c.seen(out); t != nil {
		t.cancelled = true
	}
	c.leave(ctx, out)
	kept := r.remember(ctx, c.key, &waiting{owner: c.callID, id: out.taskID, contextID: out.contextID, ctx: context.WithoutCancel(ctx), url: c.url()})
	name := strconv.Quote(r.agentName())
	var line string
	if kept {
		where := ""
		if c.key.label != "" {
			where = fmt.Sprintf(" and conversation %q", c.key.label)
		}
		line = fmt.Sprintf("[agent %s ended its turn waiting for a reply. To reply, call %s again with your reply as the input%s.", name, r.name, where)
	} else {
		line = fmt.Sprintf("[agent %s ended its turn on a question, which cannot be replied to: the tool is closed.", name)
	}
	text := answerAfter(said, question)
	if text != "" {
		line += " What it said follows, each line marked \"  | \".]\n" + fenced(text)
	} else {
		line += "]"
	}
	files := out.fileParts()
	for _, f := range files {
		// A text file is the agent's words too, and is fenced as they are.
		if t, ok := f.(*openresponses.InputText); ok {
			t.Text = fenced(t.Text)
		}
	}
	return agenttool.Result{Output: output(line, files), Details: out.info()}, true
}

// expiry is how long a wait, and then what is said of it, is kept.
func (r *remote) expiry() time.Duration {
	if r.waitingExpiry > 0 {
		return r.waitingExpiry
	}
	return DefaultWaitingExpiry
}

// remember keeps w for key until it expires, in place of what the same
// caller's earlier call left there, whose task it cancels. It reports
// false, having cancelled w, when the tool is closed.
func (r *remote) remember(ctx context.Context, key convKey, w *waiting) bool {
	r.waitMu.Lock()
	if r.closed {
		r.waitMu.Unlock()
		r.cancelWaiting(w)
		return false
	}
	var replaced []*waiting
	r.waits[key] = slices.DeleteFunc(r.waits[key], func(o *waiting) bool {
		if !owns(ctx, o.owner) {
			return false
		}
		o.timer.Stop()
		if o.gone == "" && o.id != w.id {
			replaced = append(replaced, o)
		}
		return true
	})
	r.waits[key] = append(r.waits[key], w)
	w.timer = time.AfterFunc(r.expiry(), func() { r.expire(key, w) })
	r.waitMu.Unlock()
	for _, o := range replaced {
		r.cancelWaiting(o)
	}
	return true
}

// expire ends the wait of w, keeping for as long again that it did.
func (r *remote) expire(key convKey, w *waiting) {
	r.waitMu.Lock()
	live := slices.Contains(r.waits[key], w) && w.gone == ""
	if live {
		r.entombLocked(key, w, goneExpired)
	}
	r.waitMu.Unlock()
	if live {
		r.cancelWaiting(w)
	}
}

// entombLocked leaves of w only why it no longer waits; r.waitMu is held.
func (r *remote) entombLocked(key convKey, w *waiting, why string) {
	w.timer.Stop()
	w.gone = why
	w.timer = time.AfterFunc(r.expiry(), func() {
		r.waitMu.Lock()
		defer r.waitMu.Unlock()
		r.waits[key] = slices.DeleteFunc(r.waits[key], func(o *waiting) bool { return o == w })
	})
}

// takeWaiting removes and returns what key holds for the caller of ctx: a
// task still waiting before one that is not.
func (r *remote) takeWaiting(ctx context.Context, key convKey) *waiting {
	r.waitMu.Lock()
	defer r.waitMu.Unlock()
	at := -1
	for i, w := range r.waits[key] {
		if owns(ctx, w.owner) && (at < 0 || w.gone == "" || r.waits[key][at].gone != "") {
			at = i
		}
	}
	if at < 0 {
		return nil
	}
	w := r.waits[key][at]
	w.timer.Stop()
	r.waits[key] = slices.Delete(r.waits[key], at, at+1)
	return w
}

// continueWaiting addresses msg to the task waiting for the call's
// conversation, if one still is, and notes why when one no longer does.
func (r *remote) continueWaiting(ctx context.Context, msg *a2a.Message, c *callState) {
	w := r.takeWaiting(ctx, c.key)
	switch {
	case w == nil:
		return
	case w.gone != "":
		c.lost = w.gone
		return
	}
	now, err := r.client.GetTask(ctx, taskQuery(w.id))
	switch {
	case errors.Is(err, a2a.ErrTaskNotFound), err == nil && now.Status.State != a2a.TaskStateInputRequired:
		// It has ended, or moved on without this caller.
		c.lost = goneThere
		return
	case err == nil:
		c.prior = now
	}
	c.newContext, c.continued = msg.ContextID, true
	msg.TaskID, msg.ContextID = w.id, w.contextID
}

// saidLost puts before a call's result that the question its conversation
// waited on is not what it replied to.
func (r *remote) saidLost(res agenttool.Result, err error, why string) (agenttool.Result, error) {
	line := fmt.Sprintf("[the question agent %s asked earlier is no longer waiting (%s): this message started a new exchange.]", strconv.Quote(r.agentName()), why)
	switch {
	case err != nil:
		return res, fmt.Errorf("%s\n%w", line, err)
	case res.Output.Parts != nil:
		res.Output.Parts = append(openresponses.Contents{&openresponses.Text{Text: line + "\n"}}, res.Output.Parts...)
	default:
		res.Output.Text = line + "\n" + res.Output.Text
	}
	return res, nil
}

// cancelWaiting sends tasks/cancel for a task nobody will reply to.
func (r *remote) cancelWaiting(w *waiting) {
	ctx, stop := context.WithTimeout(w.ctx, CancelTimeout)
	defer stop()
	_, _ = r.client.CancelTask(ctx, &a2a.TaskIDParams{ID: w.id})
	_ = agenttool.WriteRecord(w.ctx, CancelSent{URL: w.url, Task: string(w.id)})
}

// forgetWaiting drops what the keys that match hold, cancelling what waits.
func (r *remote) forgetWaiting(match func(convKey) bool) {
	r.waitMu.Lock()
	var gone []*waiting
	for k, ws := range r.waits {
		if !match(k) {
			continue
		}
		for _, w := range ws {
			w.timer.Stop()
			if w.gone == "" {
				gone = append(gone, w)
			}
		}
		delete(r.waits, k)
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
	var gone []*waiting
	for k, ws := range r.waits {
		for _, w := range ws {
			if w.gone == "" {
				r.entombLocked(k, w, goneClosed)
				gone = append(gone, w)
			}
		}
	}
	r.waitMu.Unlock()
	for _, w := range gone {
		r.cancelWaiting(w)
	}
	return nil
}
