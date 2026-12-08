package agentturn

// PROTOTYPE (round 12): the harness's part of agenttool RFC 0002 for
// tasks. With Config.Tasks set, the agent puts an agenttool.Tasks on
// every call's context, so a tool that uses agenttool.RunAsTask answers
// at once; it writes the Background started record with the task's id
// beside the call, waits on the task's Done off the run, reads its end,
// writes the ended record, and delivers the late result as an input
// naming the call, the way Accept delivers ([InputDeliver]).

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// TriggerTask is the kind of the trigger a late result is delivered
// under. Ref is the call that started the task, Source the tool, and
// Extra holds "task" (the task's id) and "status".
const TriggerTask = "task"

// BackgroundKindTask is the Kind of the Background record the agent
// writes beside a call that returned a task.
const BackgroundKindTask = "task"

// ErrTasksClosed is a task started after [Agent.CloseTasks].
var ErrTasksClosed = errors.New("agentturn: the agent's tasks are closed")

// KeptTask is a task left running when the agent's tasks were closed,
// because its owner is not the agent's and may outlive the process.
type KeptTask struct {
	CallID, Tool, TaskID string
}

// LateResult is a task's end as the agent delivered it.
type LateResult struct {
	CallID, Tool string
	State        agenttool.TaskState
	Item         openresponses.Item
	Trigger      Trigger
}

type agentTasks struct {
	a      *Agent
	local  agenttool.LocalTasks
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool
	live   map[string]*liveTask
	wg     sync.WaitGroup
	// delivered, when set, is told of each late result once Accept has
	// taken it, or refused it; for tests and a host that shows them.
	delivered func(LateResult, *Delivery, error)
}

type liveTask struct {
	callID, tool string
	task         agenttool.Task
	resumable    bool
	// rec is the call's context for the records: the call and the
	// recorder, without the run's cancellation.
	rec context.Context
	// byAbort is set when the agent cancelled the task for an abort
	// (CancelTasksOnAbort): its end is queued for the next run, and
	// starts none, which would undo the abort.
	byAbort atomic.Bool
}

func (a *Agent) taskState() *agentTasks {
	a.tasksOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		a.tasks = &agentTasks{a: a, ctx: ctx, cancel: cancel, live: map[string]*liveTask{}}
	})
	return a.tasks
}

func (a *Agent) taskOwner() agenttool.Tasks { return a.taskState() }

// Start implements agenttool.Tasks. The work's context is not the
// call's: it is the run's context (RunContext), with the call and its
// elicitor put back, so the batch's transcript, invoker, steer signal
// and the mark that tells Deliver it is inside the run do not reach it.
// LocalTasks detaches it from every cancellation; the agent links the
// ones it wants (CancelTasksOnAbort, CloseTasks) when the call returns.
func (ts *agentTasks) Start(ctx context.Context, fn agenttool.TaskFunc) (agenttool.Task, error) {
	ts.mu.Lock()
	closed := ts.closed
	ts.mu.Unlock()
	if closed {
		return nil, ErrTasksClosed
	}
	base := ctx
	if rc, ok := RunContext(ctx); ok {
		base = rc
		if call, ok := agenttool.CallFrom(ctx); ok {
			base = agenttool.WithCall(base, call)
		}
		if el, ok := agenttool.ElicitorFrom(ctx); ok {
			base = agenttool.ContextWithElicitor(base, el)
		}
	}
	return ts.local.Start(base, fn)
}

// taskReturned is the runner's hook for a call whose result handed back
// a task.
func (a *Agent) taskReturned(cancelOnAbort bool) func(context.Context, *callState, agenttool.Task) {
	ts := a.taskState()
	return func(runCtx context.Context, p *callState, t agenttool.Task) {
		call := agenttool.Call{ID: p.call.CallID, Args: p.args, IdempotencyKey: p.key}
		rec := agenttool.WithCall(context.WithoutCancel(runCtx), call)
		// The started record carries the task's id beside the call: what
		// tells a resumed session "resume by id" from "ambiguous call".
		_ = agenttool.BackgroundStart(rec, BackgroundKindTask, t.ID())
		var abort context.Context
		if cancelOnAbort {
			abort = runCtx
		}
		ts.watch(rec, p.call.CallID, p.call.Name, p.tool, t, abort)
	}
}

func (ts *agentTasks) watch(rec context.Context, callID, name string, tool agenttool.Tool, t agenttool.Task, abort context.Context) {
	// Whether a task outlives this process is the task's owner's to
	// say, not the tool's: every agenttool.New tool implements
	// TaskResumer, set or not, so its presence says nothing. A task the
	// agent's own LocalTasks runs ends with the process for certain;
	// any other is kept at close, and a resume finds out.
	_, owned := ts.local.Get(t.ID())
	resumable := !owned
	lt := &liveTask{callID: callID, tool: name, task: t, resumable: resumable, rec: rec}
	ts.mu.Lock()
	if ts.closed {
		ts.mu.Unlock()
		_ = t.Cancel(context.Background())
		return
	}
	ts.live[t.ID()] = lt
	ts.wg.Add(1)
	ts.mu.Unlock()
	var stopAbort func() bool
	if abort != nil {
		stopAbort = context.AfterFunc(abort, func() {
			lt.byAbort.Store(true)
			_ = t.Cancel(context.Background())
		})
	}
	go func() {
		defer ts.wg.Done()
		if stopAbort != nil {
			defer stopAbort()
		}
		select {
		case <-t.Done():
		case <-ts.ctx.Done():
			if lt.resumable {
				// Kept: no ended record, so the started one with its id
				// is what a resumed session finds and resumes by.
				return
			}
			_ = t.Cancel(context.Background())
			<-t.Done()
		}
		ts.end(lt)
	}()
}

// end records and delivers the end of lt.
func (ts *agentTasks) end(lt *liveTask) {
	st, err := lt.task.State(context.Background())
	if err != nil {
		st = agenttool.TaskState{ID: lt.task.ID(), Status: agenttool.TaskFailed, Err: err}
	}
	ts.mu.Lock()
	delete(ts.live, lt.task.ID())
	closed := ts.closed
	ts.mu.Unlock()
	reason := string(st.Status)
	if closed {
		reason = "session closed"
	} else if st.Err != nil {
		reason = fmt.Sprintf("%s: %v", st.Status, st.Err)
	}
	_ = agenttool.BackgroundEnd(lt.rec, BackgroundKindTask, lt.task.ID(), reason)
	if closed {
		return
	}
	trig := Trigger{Kind: TriggerTask, Ref: lt.callID, Source: lt.tool, Extra: map[string]any{"task": lt.task.ID(), "status": string(st.Status)}}
	item := lateResultItem(lt.callID, lt.tool, st)
	ctx := ContextWithTrigger(ts.hostContext(), trig)
	if lt.byAbort.Load() {
		err := ts.a.Redeliver(ctx, item)
		if ts.delivered != nil {
			ts.delivered(LateResult{CallID: lt.callID, Tool: lt.tool, State: st, Item: item, Trigger: trig}, nil, err)
		}
		return
	}
	for {
		d, err := ts.a.Accept(ctx, item)
		if errors.Is(err, ErrHeld) {
			// WhileIdle holds the agent briefly.
			select {
			case <-time.After(10 * time.Millisecond):
				continue
			case <-ts.ctx.Done():
			}
		}
		if ts.delivered != nil {
			ts.delivered(LateResult{CallID: lt.callID, Tool: lt.tool, State: st, Item: item, Trigger: trig}, d, err)
		}
		return
	}
}

// hostContext is the values a run a late result starts runs on: those
// of the last run's context, which a host's recorder values ride on.
func (ts *agentTasks) hostContext() context.Context {
	ts.a.mu.Lock()
	defer ts.a.mu.Unlock()
	if ts.a.lastCtx != nil {
		return context.WithoutCancel(ts.a.lastCtx)
	}
	return context.Background()
}

// lateResultItem is a task's end as the model reads it: an input naming
// the call, since the call already has its output (the immediate one).
func lateResultItem(callID, tool string, st agenttool.TaskState) openresponses.Item {
	head := fmt.Sprintf("[The late result of your call %s (%s), task %s: %s.]", callID, tool, st.ID, st.Status)
	var body string
	switch st.Status {
	case agenttool.TaskCompleted:
		if st.Result != nil {
			body = st.Result.Output.Text
		}
	case agenttool.TaskFailed:
		if st.Err != nil {
			body = st.Err.Error()
		} else {
			body = st.Message
		}
	case agenttool.TaskCancelled:
		body = "The task was cancelled before it produced a result."
	}
	return openresponses.UserText(head + "\n" + body)
}

// Tasks returns the tasks of the agent's calls still running, by call.
func (a *Agent) Tasks() map[string]agenttool.Task {
	ts := a.taskState()
	ts.mu.Lock()
	defer ts.mu.Unlock()
	out := make(map[string]agenttool.Task, len(ts.live))
	for _, lt := range ts.live {
		out[lt.callID] = lt.task
	}
	return out
}

// CloseTasks ends the agent's tasks for a host closing its session. A
// task the agent's own LocalTasks does not run (its owner, a server,
// outlives the process) is left running and returned, with no ended record, so a resumed session finds it again
// by id ([Agent.ResumeTask]); every other is cancelled and its ended
// record written with the reason "session closed", and no late result
// is delivered. It waits for the watchers, or ctx.
func (a *Agent) CloseTasks(ctx context.Context) ([]KeptTask, error) {
	ts := a.taskState()
	ts.mu.Lock()
	ts.closed = true
	var kept []KeptTask
	for id, lt := range ts.live {
		if lt.resumable {
			kept = append(kept, KeptTask{CallID: lt.callID, Tool: lt.tool, TaskID: id})
		}
	}
	ts.mu.Unlock()
	ts.cancel()
	done := make(chan struct{})
	go func() { ts.wg.Wait(); close(done) }()
	select {
	case <-done:
		return kept, nil
	case <-ctx.Done():
		return kept, ctx.Err()
	}
}

// ResumeTask finds again, after a restart, the task a call returned
// before it: the call's Background started record of kind task, with no
// ended one, names the task's id. The call is never run again. When the
// tool cannot find it (it is no agenttool.TaskResumer, or answers
// agenttool.ErrTaskLost), the task's end is delivered as failed, lost.
func (a *Agent) ResumeTask(ctx context.Context, callID string, tool agenttool.Tool, taskID string) error {
	ts := a.taskState()
	rec := agenttool.WithCall(context.WithoutCancel(ctx), agenttool.Call{ID: callID})
	if a.cfg.ToolRecorder != nil {
		rec = agenttool.ContextWithRecorder(rec, a.cfg.ToolRecorder)
	}
	t, err := agenttool.ResumeTaskOf(ctx, tool, taskID)
	if err != nil {
		if !errors.Is(err, agenttool.ErrTaskLost) {
			err = fmt.Errorf("%w: %w", agenttool.ErrTaskLost, err)
		}
		t = lostTask{id: taskID, err: err}
	}
	ts.watch(rec, callID, tool.Name(), tool, t, nil)
	return nil
}

// lostTask is a task its owner no longer has: failed, lost, at once.
type lostTask struct {
	id  string
	err error
}

var closedDone = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func (l lostTask) ID() string { return l.id }
func (l lostTask) State(context.Context) (agenttool.TaskState, error) {
	return agenttool.TaskState{ID: l.id, Status: agenttool.TaskFailed, Err: l.err, Message: l.err.Error()}, nil
}
func (l lostTask) Done() <-chan struct{}        { return closedDone }
func (l lostTask) Cancel(context.Context) error { return nil }
