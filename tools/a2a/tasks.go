package a2a

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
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
	id   string
	done chan struct{}
	// cut ends the following of the task, with the cause.
	cut context.CancelCauseFunc

	mu        sync.Mutex
	state     agenttool.TaskState
	cancelled bool
}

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
	return t.state, nil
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
// failed, saying what it waits on.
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
// follows it with tasks/get every [WithPollInterval] until it is final
// or waits on input, which ends it as failed, saying what it waits on.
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
	// The call's Callee record is on the session's record already.
	c := &callState{remote: r, ep: &endpoint{}, handed: true, tasks: []*task{{id: id, contextID: first.ContextID, running: true, reported: true}}}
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
