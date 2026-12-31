package a2a

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
)

// This file is the call's side of a remote task that outlives its
// answer (agenttool RFC 0002): where the harness takes tasks, a call
// whose remote task says it is held open for work its agent left
// running (front/a2a's MetaHeld) returns with the agent's answer so far
// and hands the A2A task back as the call's task, so the two sides
// mirror each other: the remote task is working until that work has
// ended, and so is the call's.

// errTaskCancelled is the cause a handed-back task's following is cut
// with when the harness cancels it.
var errTaskCancelled = errors.New("the task was cancelled")

// remoteTask is an A2A task as the call's agenttool.Task: its ID is the
// A2A task's, which is how a resumed session asks for it again
// (remote.ResumeTask).
type remoteTask struct {
	id   string
	done chan struct{}
	// cut ends the following of the task, with the cause.
	cut context.CancelCauseFunc
	// taskResult is [WithTaskResult], and ctx the following's, whose values
	// it is called with.
	taskResult func(context.Context, a2a.TaskID, agenttool.Result, error) (agenttool.Result, error)
	ctx        context.Context

	mu        sync.Mutex
	state     agenttool.TaskState
	cancelled bool
	// asked numbers the questions, questions are those outstanding and
	// waiting takes each one's answer. changed is the channel Changed
	// handed out since the last change, nil when none was.
	asked     int
	questions map[string]agenttool.Elicitation
	waiting   map[string]chan agenttool.Answer
	changed   chan struct{}
	// permissions are the calls the outstanding questions ask to allow,
	// taken those of the round answered and not yet sent, and dropped the
	// answers that never were, until DroppedAnswers takes them.
	permissions map[string]agentturn.AskedCall
	taken       []string
	dropped     []error
}

// errQuestionGone is the error of an answer the remote task never got.
var errQuestionGone = errors.New("the task no longer waits on the question")

func newRemoteTask(id a2a.TaskID, cut context.CancelCauseFunc, message string) *remoteTask {
	now := time.Now()
	return &remoteTask{
		id: string(id), done: make(chan struct{}), cut: cut,
		state: agenttool.TaskState{ID: string(id), Status: agenttool.TaskWorking, Message: message, Created: now, Updated: now},
	}
}

func (t *remoteTask) ID() string            { return t.id }
func (t *remoteTask) Done() <-chan struct{} { return t.done }

func (t *remoteTask) State(context.Context) (agenttool.TaskState, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state
	if st.Status == agenttool.TaskWorking && len(t.questions) > 0 {
		st.Status, st.Questions = agenttool.TaskInputRequired, maps.Clone(t.questions)
	}
	return st, nil
}

// Changed implements agenttool.TaskNotifier.
func (t *remoteTask) Changed() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.done:
		return t.done
	default:
	}
	if t.changed == nil {
		t.changed = make(chan struct{})
	}
	return t.changed
}

// notifyLocked wakes the watchers; t.mu is held.
func (t *remoteTask) notifyLocked() {
	if t.changed != nil {
		close(t.changed)
		t.changed = nil
	}
}

// Answer implements agenttool.TaskAnswerer: an accept approves the
// escalated call the question asks about and a decline refuses it. The
// approvals of one round go to the remote agent together, once all are
// answered; one that then cannot be delivered is told by DroppedAnswers. A
// key not outstanding is an error.
func (t *remoteTask) Answer(_ context.Context, key string, a agenttool.Answer) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	ch, ok := t.waiting[key]
	if !ok {
		return errQuestionGone
	}
	if call, ok := t.permissions[key]; ok {
		t.taken = append(t.taken, call.CallID)
	}
	delete(t.waiting, key)
	delete(t.questions, key)
	delete(t.permissions, key)
	ch <- a
	t.notifyLocked()
	return nil
}

// DroppedAnswers implements agentturn.AnswerDropper: an error for each
// answer Answer took that the remote agent was never sent, each told once.
func (t *remoteTask) DroppedAnswers() []error {
	t.mu.Lock()
	defer t.mu.Unlock()
	d := t.dropped
	t.dropped = nil
	return d
}

// Permission implements agentturn.PermissionTask: the call the remote
// agent escalated that the question key asks to allow.
func (t *remoteTask) Permission(key string) (agentturn.AskedCall, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	call, ok := t.permissions[key]
	return call, ok
}

// settle ends a round of answers, sent or not.
func (t *remoteTask) settle(sent bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.settleLocked(sent)
}

func (t *remoteTask) settleLocked(sent bool) {
	if !sent && len(t.taken) > 0 {
		for _, id := range t.taken {
			t.dropped = append(t.dropped, fmt.Errorf("the answer to the permission of call %s did not reach the agent: %w", id, errQuestionGone))
		}
		t.notifyLocked()
	}
	t.taken = nil
}

// ask is the elicitor of the handed-back task: q shows in State until
// Answer answers it or ctx, the following's, is done.
func (t *remoteTask) ask(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
	ch := make(chan agenttool.Answer, 1)
	t.mu.Lock()
	t.asked++
	key := "q" + strconv.Itoa(t.asked)
	if t.questions == nil {
		t.questions, t.waiting = map[string]agenttool.Elicitation{}, map[string]chan agenttool.Answer{}
	}
	t.questions[key], t.waiting[key] = q, ch
	if call, ok := agentturn.AskedCallFrom(ctx); ok {
		if t.permissions == nil {
			t.permissions = map[string]agentturn.AskedCall{}
		}
		t.permissions[key] = call
	}
	t.state.Updated = time.Now()
	t.notifyLocked()
	t.mu.Unlock()
	select {
	case a := <-ch:
		return a, nil
	case <-ctx.Done():
		t.mu.Lock()
		select {
		case a := <-ch:
			// Answer took it as ctx ended, and said so.
			t.mu.Unlock()
			return a, nil
		default:
		}
		delete(t.questions, key)
		delete(t.waiting, key)
		delete(t.permissions, key)
		t.notifyLocked()
		t.mu.Unlock()
		return agenttool.Answer{}, ctx.Err()
	}
}

// escalatedIn is how many calls status says the remote agent escalated to
// its caller.
func escalatedIn(status *a2a.Message) int {
	if status == nil {
		return 0
	}
	calls, _ := status.Metadata[fronta2a.MetaEscalatedCalls].([]any)
	return len(calls)
}

// askOnTask asks the question out waits on of the handed-back task's
// answerer, and returns the parts to send. It reads the remote task every
// [WithPollInterval] while the question waits: one that ends or moves off
// the question has it withdrawn, out holding the task as read, and a
// further question it comes to is asked in its place. ok is false when
// there is nothing to send: the task has ended, the answer was none, or
// the task cannot carry the question. err is a failure to follow the task,
// ctx's end among them.
func (r *remote) askOnTask(ctx context.Context, out *outcome, c *callState) (parts []a2a.Part, ok bool, err error) {
	if c.task == nil {
		return nil, false, nil
	}
	for out.state == a2a.TaskStateInputRequired && escalatedIn(out.status) > 0 {
		parts, ok, moved, err := r.askWatching(ctx, out, c)
		if err != nil || !moved {
			return parts, ok, err
		}
		if !out.state.Terminal() && out.state != a2a.TaskStateInputRequired && out.state != a2a.TaskStateAuthRequired {
			// Answered elsewhere: follow it to where it stops next.
			if err := r.poll(ctx, out, c, false); err != nil {
				return nil, false, err
			}
		}
	}
	return nil, false, nil
}

// askWatching asks the one question out waits on, withdrawing it when the
// remote task is read to have left it, which moved reports.
func (r *remote) askWatching(ctx context.Context, out *outcome, c *callState) (parts []a2a.Part, ok, moved bool, err error) {
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answered struct {
		parts []a2a.Part
		ok    bool
	}
	status, id := out.status, out.taskID
	done := make(chan answered, 1)
	go func() {
		parts, ok := r.formAnswer(actx, status, c.task)
		done <- answered{parts, ok}
	}()
	// The round's answers are sent only where this returns them.
	sending := false
	defer func() { c.task.settle(sending) }()
	// withdraw ends the ask and waits for it to have let go.
	withdraw := func() {
		cancel()
		<-done
	}
	// read is the remote task, and whether it has left the question; a
	// read to try again has not.
	rs := reads{pause: r.pollInterval}
	read := func() (*a2a.Task, bool, error) {
		now, err := r.read(ctx, id, c, &rs)
		if now == nil {
			return nil, false, err
		}
		return now, now.Status.State != a2a.TaskStateInputRequired || !sameQuestion(status, now.Status.Message), nil
	}
	for {
		select {
		case a := <-done:
			if ctx.Err() != nil {
				return nil, false, false, ctx.Err()
			}
			if a.ok {
				// Read once more, so an answer is not sent to a task
				// that moved on since the last read.
				if now, left, err := read(); err == nil && left {
					c.absorb(ctx, out, now)
					return nil, false, true, nil
				}
			}
			sending = a.ok
			return a.parts, a.ok, false, nil
		case <-time.After(rs.pause):
		}
		now, left, err := read()
		switch {
		case err != nil:
			withdraw()
			return nil, false, false, err
		case !left:
			// The question stands until the task is read otherwise.
			continue
		}
		withdraw()
		c.absorb(ctx, out, now)
		return nil, false, true, nil
	}
}

// sameQuestion is whether two status messages ask the one question.
func sameQuestion(a, b *a2a.Message) bool {
	switch {
	case a == nil || b == nil:
		return a == b
	case a.ID != "" && b.ID != "":
		return a.ID == b.ID
	}
	return partsText(a.Parts) == partsText(b.Parts)
}

// formAnswer puts the permissions status asks for to the task and returns
// the parts their answers send, or false when the task cannot carry them or
// one went unanswered.
func (r *remote) formAnswer(ctx context.Context, status *a2a.Message, t *remoteTask) ([]a2a.Part, bool) {
	if !r.askCaller {
		return nil, false
	}
	return r.askEscalated(agenttool.ContextWithElicitor(ctx, t.ask), status)
}

// Cancel stops following the task and sends tasks/cancel for it,
// whatever the callee's relation: the harness asked for the work to
// stop. Done is closed once the following has ended.
func (t *remoteTask) Cancel(context.Context) error {
	t.mu.Lock()
	t.cancelled = true
	t.mu.Unlock()
	t.cut(errTaskCancelled)
	return nil
}

// lostSight is what a task followed in the background ends with when
// tasks/get can no longer read it, in words for a model: the agent does
// not know it, or reads have failed since since.
func (r *remote) lostSight(id a2a.TaskID, since time.Time, err error) error {
	if errors.Is(err, a2a.ErrTaskNotFound) {
		return fmt.Errorf("%w: agent %q no longer knows its task %q: %w", agenttool.ErrTaskLost, r.agentName(), id, err)
	}
	return fmt.Errorf("%w: contact with agent %q was lost at %s; its task %q may still be running there and was not cancelled: %w", agenttool.ErrTaskLost, r.agentName(), since.UTC().Format(time.RFC3339), id, worded{unaddressed(err), err})
}

// end settles the task with what following it returned, worded by
// [WithTaskResult] first, outside the lock and before Done is closed.
func (t *remoteTask) end(res agenttool.Result, err error) {
	t.mu.Lock()
	word := t.taskResult != nil && !(t.cancelled && err != nil)
	t.mu.Unlock()
	if word {
		res, err = t.taskResult(context.WithoutCancel(t.ctx), a2a.TaskID(t.id), res, err)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.Updated = time.Now()
	switch {
	case t.cancelled && err != nil:
		t.state.Status, t.state.Message = agenttool.TaskCancelled, ""
	case err != nil:
		t.state.Status, t.state.Err, t.state.Message = agenttool.TaskFailed, err, err.Error()
	default:
		t.state.Status, t.state.Result, t.state.Message = agenttool.TaskCompleted, &res, ""
	}
	t.settleLocked(false)
	t.notifyLocked()
	close(t.done)
}

// handOff hands the call's task back, once, when the remote agent says
// the task is held open, when the stream is lost, or under [WithHandBack]
// as soon as the task is named: the call returns, and the task is followed
// on.
func (c *callState) handOff(out *outcome) {
	if c.hand == nil || c.handed || out.taskID == "" {
		return
	}
	c.mu.Lock()
	if c.cut {
		// The call's context ended first: the follow is ending.
		c.mu.Unlock()
		return
	}
	c.returned = true
	c.mu.Unlock()
	c.handed = true
	// The answer so far goes with the call; the reports follow from here.
	// A reply's task holds what an earlier call gave with its question,
	// which a hand-back at once does not give again.
	said := out.artifactText()
	if c.remote.handsBack && out.partial {
		said = out.sinceReport()
	}
	out.markReported()
	c.hand(out, said)
}

// tasked is a call where the harness takes tasks. It follows the remote
// task as any call does, answering its questions, until the task is
// final, when it returns the task's result; or until the remote agent
// says the task is held open for work the agent left running, or the
// stream is lost while the task runs, when it returns the agent's answer
// so far and hands the task back
// (agenttool.Result.Task). Under [WithHandBack] it hands the task back as
// soon as the agent names one it has not settled. The task is then
// followed until it ends, whatever becomes of the call's context and the run: the harness owns
// waiting for it, delivers its end as the call's late result, and
// cancels it, which sends tasks/cancel. A question the task asks after
// that is nobody's to answer from here, and ends the call's task as
// failed, saying what it waits on, unless [WithTaskPermissions] has the
// task carry a permission it asks for.
func (r *remote) tasked(ctx context.Context, call agenttool.Call, msg *a2a.Message, c *callState) (agenttool.Result, error) {
	// Until the call returns on a held task it is the call's: its own
	// context ending ends it. After, only the task's cancel does.
	fctx, cut := context.WithCancelCause(context.WithValue(context.WithoutCancel(ctx), endpointKey{}, c.ep))
	stopCut := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.returned {
			c.cut = true
			cut(context.Cause(ctx))
		}
	})
	var t *remoteTask
	handed := make(chan agenttool.Result, 1)
	c.hand = func(out *outcome, text string) {
		status := "waiting on work the agent started in the background"
		does := "waits on work it started in the background. Its answer will follow as this call's late result"
		tasks, _ := out.heldOn["tasks"].(float64)
		if watches, _ := out.heldOn["watches"].(float64); watches > 0 {
			const events = "is watching for events; what it answers to one arrives as it comes"
			if tasks > 0 {
				status += " and watching for events"
				does = "waits on work it started in the background and " + events
			} else {
				status, does = "watching for events", events
			}
		}
		note := fmt.Sprintf("agent %s is still working: its task %q %s", strconv.Quote(r.agentName()), out.taskID, does)
		switch {
		case out.held:
		case r.handsBack:
			// Handed back as soon as it was named: nothing was lost.
			status = "followed in the background: the agent has the message and is working on it"
			note = fmt.Sprintf("agent %s has the message and is working on it: task %q. Its answer follows by itself as this call's late result", strconv.Quote(r.agentName()), out.taskID)
		default:
			// The stream was lost, and nobody said what the task waits on.
			status = "followed in the background: the connection to the agent was lost"
			note = fmt.Sprintf("the connection to agent %s was lost while it works on its task %q; it is followed in the background. Its answer will follow as this call's late result", strconv.Quote(r.agentName()), out.taskID)
		}
		t = newRemoteTask(out.taskID, cut, status)
		t.taskResult, t.ctx = r.taskResult, fctx
		c.task = t
		if text != "" {
			text += "\n\n"
		}
		text += "[" + note + "; cancelling this call's task stops it.]"
		handed <- agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: text}, Details: out.info(), Task: t}
	}
	type ended struct {
		res agenttool.Result
		err error
	}
	done := make(chan ended, 1)
	go func() {
		defer cut(nil)
		defer stopCut()
		var out outcome
		res, err := r.follow(fctx, call, msg, &out, c)
		if c.handed {
			t.end(res, err)
			return
		}
		done <- ended{res, err}
	}()
	select {
	case res := <-handed:
		return res, nil
	case e := <-done:
		return e.res, e.err
	}
}

// ResumeTask implements agenttool.TaskResumer: it finds again the A2A
// task a call handed back before the process ended, by its ID, and
// follows it with tasks/get every [WithPollInterval] until it is final.
// A question it waits on ends it as failed, saying what it waits on,
// unless it asks a permission the task carries ([WithTaskPermissions]).
// A task the remote agent answers it does not have is lost
// (agenttool.ErrTaskLost), as is one the record names no ID of. Any other
// error of the first tasks/get, an agent that cannot be reached among them,
// is returned without ErrTaskLost: the task may still run there, and the
// caller may try again, as agentturn's Agent.ResumeTask does. A task that
// was found and then cannot be read for an hour while it is followed is
// lost, and not cancelled.
func (r *remote) ResumeTask(ctx context.Context, started agenttool.Background) (agenttool.Task, error) {
	id := a2a.TaskID(started.ID)
	if id == "" {
		return nil, fmt.Errorf("%w: the record names no task", agenttool.ErrTaskLost)
	}
	first, err := r.client.GetTask(ctx, taskQuery(id))
	if err != nil {
		err = fmt.Errorf("task %q could not be found again: %w", id, r.plain(ctx, err))
		if errors.Is(err, a2a.ErrTaskNotFound) {
			err = fmt.Errorf("%w: %w", agenttool.ErrTaskLost, err)
		}
		return nil, err
	}
	pctx, cut := context.WithCancelCause(context.WithoutCancel(ctx))
	t := newRemoteTask(id, cut, "")
	t.taskResult, t.ctx = r.taskResult, pctx
	// The call's Callee record is on the session's record already.
	resumed, _ := agenttool.CallFrom(ctx)
	c := &callState{remote: r, ep: &endpoint{}, handed: true, task: t, callID: resumed.ID, key: convKey{scope: scopeOf(ctx)}, tasks: []*task{{id: id, contextID: first.ContextID, running: true, reported: true}}}
	go func() {
		defer cut(nil)
		var out outcome
		var err error
		final := c.absorb(pctx, &out, first)
		if !final {
			// What a task still under way held when it was found again is
			// not a report. What one that had ended held was never told
			// to this process, so its result is the whole of it.
			out.markReported()
			err = r.poll(pctx, &out, c, false)
		}
		if err == nil && out.state == a2a.TaskStateInputRequired && escalatedIn(out.status) > 0 && r.taskPermissions {
			answer, ok, aerr := r.askOnTask(pctx, &out, c)
			if ok {
				msg := a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: out.taskID, ContextID: out.contextID}, answer...)
				out.answered()
				// follow goes on as after a hand-off, later questions
				// and the task's cancel included.
				t.end(r.follow(pctx, agenttool.Call{}, msg, &out, c))
				return
			}
			if err = aerr; err == nil && !asksQuestion(&out) {
				// A permission that was not answered is given up.
				c.leave(pctx, &out)
			}
		}
		switch {
		case err != nil:
			if pctx.Err() != nil {
				// Cancelled: the work is stopped.
				c.stop(pctx, &out)
			}
			t.end(agenttool.Result{}, r.plain(pctx, err))
		default:
			if res, ok := r.keepWaiting(pctx, &out, c); ok {
				t.end(res, nil)
				return
			}
			t.end(r.result(&out))
		}
	}()
	return t, nil
}
