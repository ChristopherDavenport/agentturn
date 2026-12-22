package a2a

import (
	"context"
	"encoding/json"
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
var errTaskCancelled = errors.New("a2a: the task was cancelled")

// remoteTask is an A2A task as the call's agenttool.Task: its ID is the
// A2A task's, which is how a resumed session asks for it again
// (remote.ResumeTask).
type remoteTask struct {
	id string
	// contextID is the conversation the task is of, set before the task
	// is shared.
	contextID string
	// label is the conversation a later call names to reach the task, and
	// reachable whether one can.
	label     string
	reachable bool
	done      chan struct{}
	// cut ends the following of the task, with the cause.
	cut context.CancelCauseFunc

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
	// permissions are the outstanding questions that ask for a
	// permission, and sent is told what became of an answer to one that
	// does not.
	permissions map[string]agentturn.AskedCall
	sent        chan error
}

// errQuestionGone is the error of an answer the remote task never got.
var errQuestionGone = errors.New("a2a: the task no longer waits on the question")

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

// Answer implements agenttool.TaskAnswerer: an accept's "answer" is sent
// to the remote agent on the same task, and a decline or a cancel leaves
// the question unanswered, which ends the task as one nobody can answer
// does. A call the remote agent escalated ([WithAskCaller]) is approved by
// an accept and refused by a decline. For a question that is not one of
// those, Answer returns once the answer is about to be sent, or with an
// error when the remote task had left the question. A key not outstanding
// is an error.
func (t *remoteTask) Answer(ctx context.Context, key string, a agenttool.Answer) error {
	t.mu.Lock()
	ch, ok := t.waiting[key]
	if !ok {
		t.mu.Unlock()
		return errQuestionGone
	}
	// The permissions of one round are sent together, so none waits.
	var sent chan error
	if _, permission := t.permissions[key]; !permission {
		sent = make(chan error, 1)
		t.sent = sent
	}
	delete(t.waiting, key)
	delete(t.questions, key)
	delete(t.permissions, key)
	ch <- a
	t.notifyLocked()
	t.mu.Unlock()
	if sent == nil {
		return nil
	}
	select {
	case err := <-sent:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Permission implements agentturn.PermissionTask: the call the remote
// agent escalated that the question key asks to allow.
func (t *remoteTask) Permission(key string) (agentturn.AskedCall, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	call, ok := t.permissions[key]
	return call, ok
}

// settle tells a waiting Answer what became of its answer.
func (t *remoteTask) settle(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.settleLocked(err)
}

func (t *remoteTask) settleLocked(err error) {
	if t.sent != nil {
		t.sent <- err
		t.sent = nil
	}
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

// reachable is whether a later call of the tool can be of the
// conversation contextID: one that names label, or, naming none, is on
// [WithContextID]'s.
func (r *remote) reachable(contextID, label string) bool {
	return contextID != "" && (label != "" || contextID == r.contextID)
}

// ReplyTo implements agentturn.ReplyTask: a question of the remote
// agent's own is answered by a later call to the task's conversation,
// where one can reach it.
func (t *remoteTask) ReplyTo(key string) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	q, ok := t.questions[key]
	if !ok || !t.reachable || string(q.Schema) != answerSchema {
		return "", false
	}
	return t.label, true
}

// follows keeps t, until it ends, where a later call to its conversation
// finds it ([remote.answerWaiting]).
func (r *remote) follows(t *remoteTask) {
	if !r.carriesQuestions() {
		return
	}
	r.waitingTasks.Store(t, nil)
	go func() {
		<-t.done
		r.waitingTasks.Delete(t)
	}()
}

// answerWaiting gives input to a handed-back task of the conversation
// contextID that waits on a question of the remote agent's own, and
// returns the call's result, or false when none does, or the question had
// gone, and input is then a message like any other. An escalated call
// waits for a permission, which a message is not.
func (r *remote) answerWaiting(ctx context.Context, contextID, input string) (agenttool.Result, bool) {
	var res agenttool.Result
	found := false
	if contextID == "" {
		return res, false
	}
	content, err := json.Marshal(map[string]string{"answer": input})
	if err != nil {
		return res, false
	}
	r.waitingTasks.Range(func(k, _ any) bool {
		t := k.(*remoteTask)
		key, ok := t.freeQuestion()
		if t.contextID != contextID || !ok || t.Answer(ctx, key, agenttool.Answer{Action: agenttool.ActionAccept, Content: content, By: agenttool.ByAgent}) != nil {
			return true
		}
		found = true
		res.Output = openresponses.FunctionCallOutputData{Text: fmt.Sprintf("[Your message answered what agent %s was waiting on in its task %s. What it does next follows as the late result of the call that started that task.]", strconv.Quote(r.agentName()), t.id)}
		res.Details = TaskInfo{TaskID: a2a.TaskID(t.id), ContextID: t.contextID, State: a2a.TaskStateWorking, Handed: true}
		return false
	})
	return res, found
}

// freeQuestion is the key of the question of the remote agent's own t
// waits on, if it waits on one.
func (t *remoteTask) freeQuestion() (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for key, q := range t.questions {
		if string(q.Schema) == answerSchema {
			return key, true
		}
	}
	return "", false
}

// answerSchema is the form a remote agent's question is asked with: one
// free-text field.
const answerSchema = `{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}`

// carriesQuestions is whether a handed-back task carries the questions
// asked after the hand-off: under [WithTaskQuestions], where no
// [WithInputRequired] hook answers them.
func (r *remote) carriesQuestions() bool {
	return r.taskQuestions && !(r.askAfterHandOff && r.inputRequired != nil)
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
	for out.state == a2a.TaskStateInputRequired {
		parts, ok, moved, err := r.askWatching(ctx, out, c)
		if err != nil || !moved {
			return parts, ok, err
		}
		if !out.state.Terminal() && out.state != a2a.TaskStateInputRequired && out.state != a2a.TaskStateAuthRequired {
			// Answered elsewhere: follow it to where it stops next.
			if err := r.poll(ctx, out, c); err != nil {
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
		err   error
	}
	status, id := out.status, out.taskID
	done := make(chan answered, 1)
	go func() {
		parts, ok, err := r.formAnswer(actx, status, c.task)
		done <- answered{parts, ok, err}
	}()
	// withdraw ends the ask and waits for it to have let go.
	withdraw := func() {
		cancel()
		<-done
		c.task.settle(errQuestionGone)
	}
	// read is the remote task, and whether it has left the question.
	read := func() (*a2a.Task, bool, error) {
		now, err := r.client.GetTask(ctx, &a2a.TaskQueryParams{ID: id})
		if err != nil {
			return nil, false, err
		}
		return now, now.Status.State != a2a.TaskStateInputRequired || !sameQuestion(status, now.Status.Message), nil
	}
	tick := time.NewTicker(r.pollInterval)
	defer tick.Stop()
	for {
		select {
		case a := <-done:
			if ctx.Err() != nil {
				c.task.settle(errQuestionGone)
				return nil, false, false, fmt.Errorf("a2a: %w", ctx.Err())
			}
			if a.ok {
				// Read once more, so an answer is not sent to a task
				// that moved on since the last read.
				if now, left, err := read(); err == nil && left {
					c.task.settle(errQuestionGone)
					out.absorb(now)
					return nil, false, true, nil
				}
			}
			c.task.settle(a.err)
			return a.parts, a.ok, false, nil
		case <-tick.C:
		}
		now, left, err := read()
		switch {
		case errors.Is(err, a2a.ErrTaskNotFound):
			withdraw()
			return nil, false, false, fmt.Errorf("a2a: %w", err)
		case err != nil || !left:
			// The question stands until the task is read otherwise.
			continue
		}
		withdraw()
		out.absorb(now)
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

// formAnswer puts the question of status to the task and returns the parts
// its answer sends, or false when the task cannot carry it, or the answer
// was none, with an error when it could not be used.
func (r *remote) formAnswer(ctx context.Context, status *a2a.Message, t *remoteTask) ([]a2a.Part, bool, error) {
	var text string
	if s := status; s != nil {
		// Outputs of the caller's own tools are not a person's to type.
		if ids, _ := s.Metadata[fronta2a.MetaPendingCalls].([]any); len(ids) > 0 {
			return nil, false, nil
		}
		if calls, _ := s.Metadata[fronta2a.MetaEscalatedCalls].([]any); len(calls) > 0 {
			if !r.askCaller {
				return nil, false, nil
			}
			parts, ok := r.askEscalated(agenttool.ContextWithElicitor(ctx, t.ask), s)
			return parts, ok, nil
		}
		text = partsText(s.Parts)
	}
	a, err := t.ask(ctx, agenttool.Elicitation{Message: text, Schema: json.RawMessage(answerSchema)})
	if err != nil || a.Action != agenttool.ActionAccept {
		return nil, false, nil
	}
	var form struct {
		Answer *string `json:"answer"`
	}
	if json.Unmarshal(a.Content, &form) != nil || form.Answer == nil {
		return nil, false, errors.New(`a2a: the answer has no "answer" string`)
	}
	return []a2a.Part{a2a.TextPart{Text: *form.Answer}}, true, nil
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

// end settles the task with what following it returned.
func (t *remoteTask) end(res agenttool.Result, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state.Updated = time.Now()
	switch {
	case t.cancelled && err != nil:
		t.state.Status, t.state.Message = agenttool.TaskCancelled, ""
	case errors.Is(err, agenttool.ErrTaskDetached):
		// The status stays the last one seen: the task may go on at the
		// remote agent.
		t.state.Err, t.state.Message = err, err.Error()
	case err != nil:
		t.state.Status, t.state.Err, t.state.Message = agenttool.TaskFailed, err, err.Error()
	default:
		t.state.Status, t.state.Result, t.state.Message = agenttool.TaskCompleted, &res, ""
	}
	t.settleLocked(errQuestionGone)
	t.notifyLocked()
	close(t.done)
}

// handOff hands the call's task back, once, when the remote agent says
// the task is held open: the call returns, and the task is followed on.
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
	out.markReported()
	c.hand(out)
}

// tasked is a call where the harness takes tasks. It follows the remote
// task as any call does, answering its questions, until the task is
// final, when it returns the task's result; or until the remote agent
// says the task is held open for work the agent left running, when it
// returns the agent's answer so far and hands the task back
// (agenttool.Result.Task). The task is then followed until it ends,
// whatever becomes of the call's context and the run: the harness owns
// waiting for it, delivers its end as the call's late result, and
// cancels it, which sends tasks/cancel. A question the task asks after
// that is nobody's to answer from here, and ends the call's task as
// failed, saying what it waits on, unless [WithTaskQuestions] has the task
// carry it or [WithInputRequiredAfterHandOff] a hook answer it.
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
	c.hand = func(out *outcome) {
		t = newRemoteTask(out.taskID, cut, "waiting on work the agent started in the background")
		t.contextID = out.contextID
		t.label, t.reachable = c.label, r.reachable(t.contextID, c.label)
		r.follows(t)
		c.task = t
		text := out.artifactText()
		if text != "" {
			text += "\n\n"
		}
		text += fmt.Sprintf("[agent %s is still working: its task %s waits on work it started in the background. Its answer will follow as this call's late result; cancelling this call's task stops it.]", strconv.Quote(r.agentName()), out.taskID)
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
// unless the task carries it ([WithTaskQuestions]).
// A task the remote agent no longer has is lost. A request that fails
// while the task is followed detaches the handle
// (agenttool.ErrTaskDetached), so the next resume looks for the task
// again.
func (r *remote) ResumeTask(ctx context.Context, started agenttool.Background) (agenttool.Task, error) {
	id := a2a.TaskID(started.ID)
	if id == "" {
		return nil, fmt.Errorf("%w: the record names no task", agenttool.ErrTaskLost)
	}
	first, err := r.client.GetTask(ctx, &a2a.TaskQueryParams{ID: id})
	if err != nil {
		return nil, fmt.Errorf("%w: agent %s could not be asked for task %s: %w", agenttool.ErrTaskLost, strconv.Quote(r.agentName()), id, err)
	}
	pctx, cut := context.WithCancelCause(context.WithoutCancel(ctx))
	t := newRemoteTask(id, cut, "")
	t.contextID = first.ContextID
	// Labels are not kept across a restart.
	t.reachable = r.reachable(t.contextID, "")
	r.follows(t)
	// The call's Callee record is on the session's record already.
	c := &callState{remote: r, ep: &endpoint{}, handed: true, task: t, tasks: []*task{{id: id, contextID: first.ContextID, running: true, reported: true}}}
	go func() {
		defer cut(nil)
		var out outcome
		var err error
		final := out.absorb(first)
		if !final {
			// What a task still under way held when it was found again is
			// not a report. What one that had ended held was never told
			// to this process, so its result is the whole of it.
			out.markReported()
			err = r.poll(pctx, &out, c)
		}
		if err == nil && out.state == a2a.TaskStateInputRequired && r.carriesQuestions() {
			answer, ok, aerr := r.askOnTask(pctx, &out, c)
			if ok {
				msg := a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: out.taskID, ContextID: out.contextID}, answer...)
				out.answered()
				// follow goes on as after a hand-off, later questions
				// and the task's cancel included.
				t.end(r.follow(pctx, agenttool.Call{}, msg, &out, c))
				return
			}
			if err = aerr; err == nil {
				// A question that was not answered is given up.
				c.leave(pctx, &out)
			}
		}
		switch {
		case err != nil && pctx.Err() != nil:
			// Cancelled: the work is stopped.
			c.stop(pctx, &out)
			t.end(agenttool.Result{}, err)
		case err != nil:
			t.end(agenttool.Result{}, fmt.Errorf("%w: %w", agenttool.ErrTaskDetached, err))
		default:
			t.end(r.result(&out))
		}
	}()
	return t, nil
}
