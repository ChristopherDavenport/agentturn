package a2a

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
)

// Cancel aborts the task's run, if one is active, and marks the task
// canceled at once. It then waits for the run to let go of the
// conversation: one that had just stopped for its caller's answer left a
// question the cancel came too late to stop, which is settled as below. One
// that has just answered completes its task: the cancel writes nothing, and the
// caller is told that the task could not be canceled.
//
// With no run active, a task its last run left input-required has its
// calls pending in the conversation, and a caller that gives the task up
// is not asking for them any more. The cancel settles them before it
// marks the task canceled: each call the task's status message listed
// is refused, on a run of the conversation's agent that what
// [WithRecorderFor] attached records, with an output saying the caller
// canceled the task, so the record holds why, the stored conversation
// holds no unanswered call, and the conversation's next message starts
// clean. See the package documentation's section on cancel.
//
// A task its last run left input-required with its agent's tasks still
// running has its agent parked (see [WithParkedFor]): the cancel ends the
// agent's tasks first, so nothing wakes it, then lets go of the record
// the agent holds, and only then settles the calls under a record of its
// own, so two are never attached to the session.
func (e *Executor) Cancel(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	ctx, principal, err := e.authenticated(ctx)
	if err != nil {
		return err
	}
	if err := e.owns(ctx, principal, reqCtx.TaskID); err != nil {
		return err
	}
	// A caller sends the cancel and need not wait for it: one that hangs
	// up still has the calls settled. The settlement calls no model, and
	// the context keeps the caller's trigger.
	ctx = context.WithoutCancel(ctx)
	said := false
	cancel, release, park, wait := e.claimCancel(reqCtx.ContextID, reqCtx.TaskID)
	for cancel != nil || wait != nil {
		if cancel != nil {
			cancel()
			if !said {
				if err := e.sayCanceled(ctx, reqCtx, q); err != nil {
					return err
				}
				said = true
			}
		}
		if wait == nil {
			break
		}
		if wait.answered {
			// Its answer is on the record and in the conversation, so the
			// task completes, and the A2A server tells the caller of the
			// cancel that it could not be canceled.
			return nil
		}
		// The task's run is ending, its park is still to be ended, or the
		// conversation's is ending: the cancel waits, and claims again. The
		// wait is not bound by the caller's context, since a cancel settles
		// even if the caller hangs up, so a host's detach that never returns
		// holds it, as it holds the run.
		select {
		case <-wait.free:
		case <-wait.ended:
		}
		cancel, release, park, wait = e.claimCancel(reqCtx.ContextID, reqCtx.TaskID)
	}
	if release != nil {
		defer release()
	}
	// The steers the task kept for its answers go with it.
	e.dropOwed(reqCtx.ContextID, reqCtx.TaskID)
	if park != nil {
		// Its tasks end first, so nothing wakes the agent, and then
		// its record lets go of the session, which the settlement below
		// attaches another to.
		park.unwatch()
		park.end()
	}
	if release != nil {
		if err := e.settle(ctx, reqCtx, principal); err != nil {
			return err
		}
		e.markCanceled(reqCtx.ContextID, reqCtx.TaskID, time.Now())
	}
	if said {
		return nil
	}
	return e.sayCanceled(ctx, reqCtx, q)
}

// sayCanceled writes that the task is canceled. A queue that is closed is that
// of a run the A2A server had not let go of, and has now: the server answers
// the cancel with the run's end, and [Executor.RequestHandler]'s handler asks
// it again.
func (e *Executor) sayCanceled(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	if err := e.finish(ctx, reqCtx, q, a2a.TaskStateCanceled, nil); !errors.Is(err, eventqueue.ErrQueueClosed) {
		return err
	}
	return nil
}

// canceledMarkAge is how long a cancel's mark outlives it: the mark is
// for a message the SDK let through before the cancel, and after the
// cancel the SDK refuses a message on the canceled task itself.
const canceledMarkAge = time.Minute

// canceledMark is the task a cancel ended, and when.
type canceledMark struct {
	task a2a.TaskID
	at   time.Time
}

// markCanceled marks task, canceled at now in its conversation, and
// drops the marks older than canceledMarkAge, so conversations that see
// no further message do not keep theirs.
func (e *Executor) markCanceled(contextID string, task a2a.TaskID, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for id, mark := range e.canceled {
		if now.Sub(mark.at) > canceledMarkAge {
			delete(e.canceled, id)
		}
	}
	if e.canceled == nil {
		e.canceled = map[string]canceledMark{}
	}
	e.canceled[contextID] = canceledMark{task: task, at: now}
}

// cancelWait is what a cancel waits on before it claims again: free is
// closed when the conversation is let go of, and ended, nil without a
// park of the task, when that park has ended.
//
// answered says instead that the task's run has ended with an answer: there
// is nothing to cancel or to wait for, and the run writes the task's end.
type cancelWait struct {
	free, ended <-chan struct{}
	answered    bool
}

// claimCancel returns the cancel of the task's run when one is active, with
// the wait for that run to let go of the conversation.
// Otherwise it claims the task's conversation, as a message's task
// does, and returns the function that frees it, and the task's park,
// which is then the cancel's to end.
//
// A conversation that is held is not claimed. With the task's agent
// parked on it, or while its holder is ending a park, the caller is told
// what to wait on, since a cancel ends its own task's park and ends it
// only with the conversation held. With neither, another task is in
// flight on the conversation, which by its end answers the calls this
// task left or lists them as its own, and nothing is returned. Looking
// for the run and claiming are one step, so no run starts between them.
func (e *Executor) claimCancel(contextID string, task a2a.TaskID) (context.CancelFunc, func(), *parked, *cancelWait) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.answered[task] {
		return nil, nil, nil, &cancelWait{answered: true}
	}
	if cancel := e.cancels[task]; cancel != nil {
		// The run's own claim, which it has for as long as its cancel is
		// registered: a cancel may name another context, or none.
		for _, held := range e.busy {
			if held.task == task {
				held.canceled = true
				return cancel, nil, nil, &cancelWait{free: held.done}
			}
		}
		// No claim to wait for: the run is stopped all the same.
		return cancel, nil, nil, nil
	}
	if contextID == "" {
		return nil, nil, nil, nil
	}
	if held := e.busy[contextID]; held != nil {
		if p := e.parks[task]; p != nil {
			return nil, nil, nil, &cancelWait{free: held.done, ended: p.ended}
		}
		if held.ending {
			return nil, nil, nil, &cancelWait{free: held.done}
		}
		return nil, nil, nil, nil
	}
	e.take(contextID).canceling = task
	// The agent the task left parked is the cancel's to end, whose tasks
	// no answer will wait for now.
	park := e.parks[task]
	delete(e.parks, task)
	return nil, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.letGo(contextID)
	}, park, nil
}

// settle refuses the calls an input-required task left pending in its
// conversation, as canceled by the caller, for a cancel that found no
// run active and holds the conversation.
//
// The calls are those the conversation holds unanswered while it waits
// on the task ([WaitingStore]), whether or not the task's input-required
// status has reached the SDK yet. A conversation another task has moved
// on in, answering the calls or listing them again as its own, holds
// none of this task's, and nothing is settled. With no task named, after
// a restart under a store that does not keep it, the calls the task's
// status message listed are settled when they are every call the
// conversation holds unanswered. Each is answered with
// agentturn.Refuse, which ends the run without calling the model,
// since nobody asks for the work: the output, which
// the model reads on the conversation's next run, says the caller
// canceled the task, and so does the answer's reason. The run is under
// the caller's trigger and names nobody as the decider (By ""), as an
// [Approval]'s refusal does, so a session recorder writes each as a
// refusal of the held call by the caller. The stored conversation gets
// the outputs, and the calls the task put to its caller under
// [WithEscalation] are forgotten.
func (e *Executor) settle(ctx context.Context, reqCtx *a2asrv.RequestContext, principal string) error {
	if e.auth != nil {
		if err := e.mayWrite(ctx, principal, reqCtx.ContextID); err != nil {
			return err
		}
	}
	waiting, err := e.waitingStore().LoadWaiting(ctx, reqCtx.ContextID)
	if err != nil {
		return fmt.Errorf("load the task %q waits on: %w", reqCtx.ContextID, err)
	}
	mine := waiting == string(reqCtx.TaskID)
	listed := listedCalls(reqCtx.StoredTask)
	if waiting != "" && !mine || waiting == "" && len(listed) == 0 {
		return nil
	}
	transcript, err := e.store.Load(ctx, reqCtx.ContextID)
	if err != nil {
		return fmt.Errorf("load conversation %q: %w", reqCtx.ContextID, err)
	}
	if mine {
		// The conversation waits on this task, so every call it holds
		// unanswered is the task's, listed or about to be: the run saved
		// the task as waited on before it let go of the conversation,
		// and a cancel may come before the status reaches the SDK.
		listed = map[string]bool{}
		for _, fc := range unanswered(transcript) {
			listed[fc.CallID] = true
		}
	}
	// A call of the agent's own that the task did not list is dropped,
	// as a message's task drops it; one it listed is the task's to
	// settle, whoever would have answered it.
	held := make(map[string]Escalated, len(listed))
	for id := range listed {
		held[id] = Escalated{}
	}
	transcript, _ = e.closeOwnPending(ctx, transcript, e.callerTools, held)
	pending := unanswered(transcript)
	if len(pending) == 0 {
		return nil
	}
	for _, fc := range pending {
		if !listed[fc.CallID] {
			return nil
		}
	}
	text := "the caller canceled the task, so this call was not run"
	if principal != "" {
		text = "the caller " + principal + " canceled the task, so this call was not run"
	}
	answers := make([]agentturn.Answer, 0, len(pending))
	refused := make(map[string]bool, len(pending))
	for _, fc := range pending {
		refused[fc.CallID] = true
		answers = append(answers, agentturn.Refuse(openresponses.MarkError(&openresponses.FunctionCallOutput{CallID: fc.CallID, Output: openresponses.FunctionCallOutputData{Text: text}})).WithReason(text))
	}
	// A message that was refused leaves another task's agent parked,
	// with its record on the session, and the calls it waits on are the
	// ones settled here: it ends first.
	for _, o := range e.takeOthers(reqCtx.ContextID, reqCtx.TaskID) {
		o.end()
	}
	// The tools a message declared are not offered: the run makes no
	// request, and an output answers a call whatever tool it named.
	// Every answer is a refusal, so no BeforeRelease is asked: a cancel
	// succeeds whatever the rules say.
	cfg := e.runConfig(e.startFor(ctx, transcript), newOfferedTools(e.callerTools))
	cfg.BeforeRelease = nil
	agent := agentturn.New(cfg, agentturn.WithTranscript(transcript), agentturn.WithHostFirstRun())
	runCtx := ctx
	if e.recorderFor != nil {
		rctx, detach, err := e.recorderFor(ctx, reqCtx.ContextID, agent)
		if detach != nil {
			defer detach()
		}
		if err == nil && rctx == nil {
			err = errors.New("RecorderFor returned a nil context")
		}
		if err != nil {
			return fmt.Errorf("record conversation %q: %w", reqCtx.ContextID, err)
		}
		runCtx = rctx
	}
	// The run only settles the calls: what RecorderFor had the agent
	// watch ends before it, so no event starts a run after it, on an
	// agent nobody keeps.
	cctx, stop := context.WithTimeout(context.WithoutCancel(runCtx), closeTasksWait)
	_ = agent.CloseEvents(cctx)
	stop()
	end, err := agent.Resume(runCtx, answers...)
	if end == nil {
		return fmt.Errorf("settle the calls of task %q: %w", reqCtx.TaskID, err)
	}
	if err := e.persist(ctx, reqCtx.ContextID, transcript, outcome{end: end, items: end.Items, cut: answers}); err != nil {
		return err
	}
	if end.Reason != agentturn.ReasonStopped {
		// A subscriber failed the run, and the store has each call with
		// its refusal all the same; the cancel fails, so the record's
		// failure is not taken for a settled task.
		cause := end.Err
		if cause == nil {
			cause = fmt.Errorf("run ended %s", end.Reason)
		}
		return fmt.Errorf("settle the calls of task %q: %w", reqCtx.TaskID, cause)
	}
	if e.escalate {
		all, err := e.escalationStore().LoadEscalated(ctx, reqCtx.ContextID)
		if err != nil {
			return fmt.Errorf("load escalated calls of %q: %w", reqCtx.ContextID, err)
		}
		// The calls just refused are nobody's to answer any more, those
		// another task put to its caller included.
		var rest []Escalated
		for _, c := range all {
			if c.Task != string(reqCtx.TaskID) && (c.Call == nil || !refused[c.Call.CallID]) {
				rest = append(rest, c)
			}
		}
		if len(rest) != len(all) {
			if err := e.escalationStore().SaveEscalated(ctx, reqCtx.ContextID, rest); err != nil {
				return fmt.Errorf("save escalated calls of %q: %w", reqCtx.ContextID, err)
			}
		}
	}
	if err := e.waitingStore().SaveWaiting(ctx, reqCtx.ContextID, ""); err != nil {
		return fmt.Errorf("save the task %q waits on: %w", reqCtx.ContextID, err)
	}
	return nil
}

// listedCalls returns the IDs of the calls an input-required task's
// status message lists as pending: its function_call data parts, the
// caller's calls and those put to the caller alike.
func listedCalls(task *a2a.Task) map[string]bool {
	if task == nil || task.Status.State != a2a.TaskStateInputRequired || task.Status.Message == nil {
		return nil
	}
	out := map[string]bool{}
	for _, part := range task.Status.Message.Parts {
		dp, ok := part.(a2a.DataPart)
		if !ok || dp.Data["type"] != "function_call" {
			continue
		}
		if id, ok := dp.Data["call_id"].(string); ok && id != "" {
			out[id] = true
		}
	}
	return out
}
