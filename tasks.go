package agentturn

// The harness's part of agenttool RFC 0002 for tasks, Part I and Part
// III, for an [Agent] whose [Config.Tasks] is set. Experimental: it
// follows the RFC's draft and changes with it.
//
// The agent puts an agenttool.Tasks on every call's context. A tool
// that uses agenttool.RunAsTask then answers at once and hands back its
// task in Result.Task. The run appends the immediate result as the
// call's output and hands the task here: the agent makes sure the
// started record is there, waits on the task's Done off the run, writes
// the ended record, and delivers the late result as an input naming the
// call, the way [Agent.Accept] delivers ([InputDeliver]).

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// The reasons the agent cancels a task with
// (agenttool.ContextWithCancelReason). agenttool's LocalTasks puts the
// reason in the cancelled state's message and in the ended record's
// reason, "cancelled: aborted" and "cancelled: session closed", and the
// agent writes the same for a task of another owner, with what that owner
// says of the end after it: "cancelled: aborted: the deploy goes on", its
// words made one line and cut at 300 bytes.
//
// Experimental: agenttool RFC 0002.
const (
	// CancelReasonAborted is the reason of a task cancelled because the
	// run that started it was aborted.
	CancelReasonAborted = "aborted"
	// CancelReasonSessionClosed is the reason of a task cancelled by
	// [Agent.CloseTasks].
	CancelReasonSessionClosed = "session closed"
)

// taskOutputKeep is how many bytes of what each task's work prints the
// agent keeps, for a host's tool that reads a task's output while it
// runs (agenttool RFC 0002, Output while it runs).
const taskOutputKeep = 64 << 10

// maxSaid is how many bytes are kept of what another owner says of the end of a
// task the agent cancelled, and of why one could not be found again.
const maxSaid = 300

// heldRetry is how long the agent waits before delivering a late result
// again when [Agent.WhileIdle] held the agent.
const heldRetry = 10 * time.Millisecond

// The tries to find again a task whose owner could not be reached as a
// session was resumed (resumeTask): the wait before the first, doubling to the
// most, and how long after the first failure the task is lost. Tests run them
// on testing/synctest's clock.
const (
	seekFirst = time.Second
	seekMost  = 30 * time.Second
	seekFor   = 5 * time.Minute
)

// unreachedMessage is what is said of a task cancelled before it was found
// again.
const unreachedMessage = "it was not found again, and the work may go on"

// errSaid is why a task could not be found again, in the tool's words or its
// owner's: one line, and no more than maxSaid.
func errSaid(err error) string { return clip(flat(err.Error()), maxSaid) }

// seekingSaid is what the state of a task looked for says, err being what the
// latest try answered.
func seekingSaid(err error) string {
	return "it could not be found again, trying again: " + errSaid(err)
}

// ErrTasksClosed is the error of a task started after
// [Agent.CloseTasks], and of an [Agent.ResumeTask] made after it.
//
// Experimental: agenttool RFC 0002.
var ErrTasksClosed = errors.New("agentturn: the agent's tasks are closed")

// KeptTask is a task [Agent.CloseTasks] left running: one of another
// owner, a remote server's, which may outlive the process. Its started
// record stays open, so a resumed session finds it again by TaskID
// ([Agent.ResumeTask]).
//
// Experimental: agenttool RFC 0002.
type KeptTask struct {
	CallID, Tool, TaskID string
}

// LateResult is a task's end: the end of the task the call CallID, of
// the tool Tool, handed back. The agent delivers it as the call's late
// output ([LateOutput]), a function_call_output with the task's result
// as it is, marked late. What the model is sent in that output's place
// when its provider takes no second output for a call is the frame, an
// offer on the request: a [Config.FrameLateResult] hook is given the
// LateResult, with Item nil, and returns the item to offer, and
// [LateResultItem] is the default.
//
// Every request is built from the transcript, so the LateResult the
// frame is given is built again from the late output the request holds,
// as it stands in the request: a placeholder or a clip a hook, a
// transform or the quarantine made of it is what the frame says. Its
// CallID, State.ID (the task), State.Status and State.Message or
// State.Result (the output) come from the item, its Tool from the
// function_call with that call id, and its Trigger from the call, the
// tool and the task. The status is one of completed, failed and
// cancelled, whatever the task's handle reported. What the item cannot
// hold, State.Err, State.Created, Updated, TTL and Questions, the rest
// of State.Result beside its output, and Trust, the agent keeps in
// memory while the process lives and leaves zero after a resume; Trust is
// then the flow of the tool the call named, when the agent has it. The
// default frame reads the item's text alone, so it is the same bytes
// before and after a resume.
//
// Experimental: agenttool RFC 0002.
type LateResult struct {
	CallID, Tool string
	// State is the task's terminal state: completed with its result,
	// failed with its error, or cancelled with its reason as Message.
	State agenttool.TaskState
	// Item is the late output delivered ([LateOutput] with the
	// provenance the agent gives it), set when the agent reports the
	// delivery. The frame is given it nil.
	Item openresponses.Item
	// Trigger is the call's callee trigger ([CalleeTrigger]) with the
	// tool as its source and the task's status as the Extra member
	// "status": the source the delivered item carries, which names the
	// call (agenttool RFC 0002, Part III, Provenance).
	Trigger Trigger
	// Trust is the trust the call's immediate output had, its tool's
	// flow ([ToolEnd.Trust]), nil when the tool states none. A late
	// result is never framed with less (Part III, Trust).
	Trust *Trust
}

// agentTasks is an agent's tasks: the agenttool.Tasks it puts on its
// calls' contexts, and the watchers of every task a call handed back.
type agentTasks struct {
	a *Agent
	// local runs the tasks the agent's own calls start, and writes
	// their records. Its tasks end with the process.
	local agenttool.LocalTasks
	// closed is done by CloseTasks, which stops every watcher.
	closed     context.Context
	closeTasks context.CancelFunc
	// waited is done when the close has waited as long as its context lets
	// it, which stops the watchers of the tasks another owner was asked to
	// cancel before the close.
	waited   context.Context
	stopWait context.CancelFunc
	mu       sync.Mutex
	live     map[string]*liveTask
	isClosed bool
	// ends is [Agent.CloseTasksFunc]'s, and left are the tasks the close left
	// running, for it to return: those of another owner, and those it had
	// cancelled whose owner did not take that.
	ends     func(KeptTask) bool
	left     []KeptTask
	watchers sync.WaitGroup
	// moving counts the tasks watched whose end the agent has not yet
	// done with: one still running, and one ended whose late result is
	// not yet settled. rest is open while it is not zero, and nil or
	// closed when it is ([Agent.WaitForTasks]).
	moving int
	rest   chan struct{}
	// delivered, when set, is told of each late result once the agent
	// delivered it, or failed to: the Delivery for one Accept took, nil
	// for one queued without starting a run. Tests read it.
	delivered func(LateResult, *Delivery, error)
	// kept is what a late output cannot say of its task, by call id, kept
	// while the process lives for the LateResult a frame is given
	// ([lateResultOf]). It never holds the output's content: what the
	// model is sent is built from the item as the request holds it.
	kept map[string]lateKept
	// retryFirst and retryMost bound the waits between tries of a task's
	// question, zero for the defaults. Tests set them.
	retryFirst, retryMost time.Duration
	// rearmAfter is how long a stopped asking waits to be tried again,
	// zero for the default. Tests set it.
	rearmAfter time.Duration
	// retries counts the calls of [Agent.RetryTaskQuestions], and retry
	// is closed at the next.
	retries int
	retry   chan struct{}
	// notes are what a late output still to be appended is followed by,
	// by call id.
	notes map[string]lateNotes
}

// lateKept is what the agent remembers of a task's end that the late
// output it delivered cannot hold: the error value, the times, the
// questions, what the result carried beside its output, and the trust.
// Never the output or the message, which are the item's: a request may
// hold the item changed, a placeholder or a clip, and what the model is
// sent is built from it as it stands.
type lateKept struct {
	id               string
	err              error
	created, updated time.Time
	ttl              time.Duration
	questions        map[string]agenttool.Elicitation
	// result is the task's result with its output taken out.
	result *agenttool.Result
	trust  *Trust
}

// liveTask is a task the agent waits on, for the call that handed it
// back.
type liveTask struct {
	callID, tool string
	trust        *Trust
	task         agenttool.Task
	// runID is the run whose call handed the task back, empty for a
	// task a resume found again.
	runID string
	// foreign is set for a task the agent's LocalTasks does not run: a
	// remote server's, or one a resume found. The agent writes its
	// records, and CloseTasks leaves it running, unless CloseTasksFunc says.
	foreign bool
	// resumes is set when the call's tool finds its tasks again: a resume
	// can ask after this one, so its ended record waits for its late result
	// to be on the record.
	resumes bool
	// rec is the call's context for the records: the call and the
	// recorder, without cancellation.
	rec context.Context
	// inbox is the event producer of a task of another owner: a resumed
	// task's, or the inbox of the call that handed the task back, which
	// goes on as the task's. It is ended with the task; nil for any
	// other (agenttool RFC 0002, Part II).
	inbox *producer
	// elicit and poll are set when the task's questions are to be
	// answered ([Config.AskTaskQuestions]), and stopAsking, set by watch,
	// ends the asking and withdraws an open question.
	elicit     agenttool.Elicitor
	poll       time.Duration
	stopAsking context.CancelFunc
	// asked is closed once the asking has returned, nil when none began.
	asked chan struct{}
	// mu guards why, quiet and notes, what the model is told with the
	// late result of the answers given.
	mu sync.Mutex
	// why is the reason the agent cancelled the task with, empty when it
	// did not. refused is closed when the task's owner did not take a cancel.
	why     string
	refused chan struct{}
	// left says that the close left the task running, and told its caller.
	left bool
	// decided is closed, by decide, once the watcher has told the close whether
	// it leaves the task running.
	decided chan struct{}
	once    sync.Once
	// quiet queues the late result for the next run and starts none: a
	// task an abort cancelled, whose end starting a run would undo the
	// abort, and a task a resume found lost.
	quiet bool
	notes []Note
}

// cancel cancels lt's task for why. An error is its owner's, who did not take
// the cancel.
func (lt *liveTask) cancel(why string, quiet bool) error {
	lt.mu.Lock()
	if lt.why == "" {
		lt.why = why
	}
	lt.quiet = lt.quiet || quiet
	lt.mu.Unlock()
	lt.endAsking()
	err := lt.task.Cancel(agenttool.ContextWithCancelReason(context.Background(), why))
	if err != nil {
		lt.mu.Lock()
		defer lt.mu.Unlock()
		if refused := lt.refusal(); !isClosed(refused) {
			close(refused)
		}
	}
	return err
}

// refusal is lt.refused, made on first use. The caller holds lt.mu.
func (lt *liveTask) refusal() chan struct{} {
	if lt.refused == nil {
		lt.refused = make(chan struct{})
	}
	return lt.refused
}

// cancelling reports whether the agent cancelled lt's task and its owner has not
// refused, so that its end is on its way, and returns what is closed when it does.
func (lt *liveTask) cancelling() (refused <-chan struct{}, ok bool) {
	lt.mu.Lock()
	defer lt.mu.Unlock()
	c := lt.refusal()
	return c, lt.why != "" && !isClosed(c)
}

func (lt *liveTask) decide() { lt.once.Do(func() { close(lt.decided) }) }

func (lt *liveTask) ended() bool { return isClosed(lt.task.Done()) }

func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (lt *liveTask) asKept() KeptTask {
	return KeptTask{CallID: lt.callID, Tool: lt.tool, TaskID: lt.task.ID()}
}

// leaves reports whether closing the tasks leaves lt running. It asks the host,
// so ts.mu is not held.
func (ts *agentTasks) leaves(lt *liveTask) bool {
	ts.mu.Lock()
	ends := ts.ends
	ts.mu.Unlock()
	return lt.foreign && (ends == nil || !ends(lt.asKept()))
}

func (lt *liveTask) endAsking() {
	if lt.stopAsking != nil {
		lt.stopAsking()
	}
}

// taskState returns the agent's tasks, made on first use.
func (a *Agent) taskState() *agentTasks {
	a.tasksOnce.Do(func() {
		closed, closeTasks := context.WithCancel(context.Background())
		waited, stopWait := context.WithCancel(context.Background())
		a.tasks = &agentTasks{a: a, closed: closed, closeTasks: closeTasks, waited: waited, stopWait: stopWait, live: map[string]*liveTask{}}
		a.tasks.local.KeepOutput = taskOutputKeep
	})
	return a.tasks
}

// Start implements agenttool.Tasks. The work keeps every value of the
// call's context, a tool's inbox and whatever else a tool or a wrapper
// put there (agenttool RFC 0002, Starting a task), but for the agent's
// own values scoped to the call's batch, which the work may not use once
// the batch is over: the transcript, the invoker, the steer signal, the
// note sink, and the mark that tells [Agent.Deliver] it is called from
// inside the run. LocalTasks detaches the work from the call's
// cancellation and writes the task's records.
func (ts *agentTasks) Start(ctx context.Context, fn agenttool.TaskFunc) (agenttool.Task, error) {
	ts.mu.Lock()
	closed := ts.isClosed
	ts.mu.Unlock()
	if closed {
		return nil, ErrTasksClosed
	}
	return ts.local.Start(withoutBatchValues(ctx, ts.a), fn)
}

// withoutBatchValues is ctx without the agent a's values scoped to a
// call's batch: the transcript, the invoker, the steer signal, the note
// sink, and the mark that tells [Agent.Deliver] it is called from inside
// the run.
func withoutBatchValues(ctx context.Context, a *Agent) context.Context {
	ctx = context.WithValue(ctx, transcriptKey{}, Transcript(nil))
	for _, k := range []any{invokerKey{}, steeredKey{}, noteSinkKey{}, inRunKey{a}} {
		ctx = context.WithValue(ctx, k, nil)
	}
	return ctx
}

// returned takes the task the call p of the run runID handed back.
// runCtx is the run's [RunContext], whose values the records are
// written with. cfg is the run's and ctx its context, whose elicitor
// answers the task's questions.
func (ts *agentTasks) returned(runCtx context.Context, runID string, p *callState, cfg Config, ctx context.Context) {
	call := agenttool.Call{ID: p.call.CallID, Args: p.args, IdempotencyKey: p.key}
	// The recorder on runCtx stamps the call's consent on the started
	// record, so a foreign task's carries it as a local one's does
	// (agenttool RFC 0002, The harness's part, step 2).
	rec := agenttool.WithCall(context.WithoutCancel(runCtx), call)
	_, owned := ts.local.Get(p.task.ID())
	if !owned {
		// LocalTasks wrote the started record of its own task before
		// the work ran; a task of another owner is recorded here, on
		// seeing its handle. Its id beside the call is what tells a
		// resumed session that the call's work began, and its ref what lets
		// the tool find that work, or end it, then.
		_ = agenttool.WriteRecord(rec, agenttool.Background{Phase: agenttool.BackgroundStarted, Kind: agenttool.BackgroundKindTask,
			ID: p.task.ID(), At: time.Now().UTC(), Ref: agenttool.TaskRefOf(p.task)})
	}
	lt := &liveTask{
		callID:  p.call.CallID,
		tool:    p.call.Name,
		trust:   flowTrust(p.tool),
		task:    p.task,
		runID:   runID,
		foreign: !owned,
		resumes: !owned && agenttool.IsTaskResumer(p.tool),
		rec:     rec,
	}
	if inbox := p.inbox; inbox != nil {
		p.inbox = nil
		if owned {
			// Not a task callTool kept the inbox for: the task has an
			// inbox of its own.
			ts.a.endProducer(inbox)
		} else {
			// The call's inbox goes on as the task's, with the call's
			// consent, and ends when the task is forgotten.
			ts.a.bindProducer(inbox, p.task.ID(), p.consent, p.inboxBase)
			lt.inbox = inbox
		}
	}
	questionsOf(lt, cfg, ctx)
	ts.watch(lt)
}

// runEnded is told the run runID ended, and whether it was aborted: a
// call to [Agent.Abort], or the run's context cancelled while it was
// still going. An abort cancels the tasks the run's calls handed back,
// unless keep says otherwise (agenttool RFC 0002, The harness's part,
// step 5). The run's context cancelled after it ended, a host tearing
// down, is no abort, and leaves them to [Agent.CloseTasks].
func (ts *agentTasks) runEnded(runID string, aborted, keep bool) {
	if !aborted || keep {
		return
	}
	ts.mu.Lock()
	var cut []*liveTask
	for _, lt := range ts.live {
		if lt.runID == runID {
			cut = append(cut, lt)
		}
	}
	ts.mu.Unlock()
	for _, lt := range cut {
		_ = lt.cancel(CancelReasonAborted, true)
	}
}

// watch waits on lt's task off the run and ends it.
func (ts *agentTasks) watch(lt *liveTask) {
	ts.mu.Lock()
	if ts.isClosed {
		ts.mu.Unlock()
		if lt.ended() {
			ts.end(lt)
			return
		}
		leave := ts.leaves(lt)
		// The inbox of a task nobody waits on takes no more events.
		ts.a.endProducer(lt.inbox)
		// A task of another owner stays running, its started record
		// open, as CloseTasks leaves one; the agent's own ends with it.
		if !leave {
			if err := lt.cancel(CancelReasonSessionClosed, true); err != nil && lt.foreign {
				ts.refuse(lt, err)
			} else if lt.foreign {
				reason := string(agenttool.TaskCancelled) + ": " + CancelReasonSessionClosed
				if _, ok := lt.task.(*soughtTask); ok {
					reason += ": " + unreachedMessage
				}
				_ = agenttool.BackgroundEnd(lt.rec, agenttool.BackgroundKindTask, lt.task.ID(), reason)
			}
		}
		return
	}
	lt.decided = make(chan struct{})
	ts.live[lt.task.ID()] = lt
	ts.watchers.Add(1)
	if ts.moving == 0 {
		ts.rest = make(chan struct{})
	}
	ts.moving++
	ts.startAsking(lt)
	sought, seeking := lt.task.(*soughtTask)
	ts.mu.Unlock()
	if seeking {
		go sought.seek()
	}
	go func() {
		defer ts.watchers.Done()
		defer ts.settled()
		defer lt.decide()
		if seeking {
			ts.await(lt, sought)
		}
		select {
		case <-lt.task.Done():
		case <-ts.closed.Done():
			if !ts.endsAtClose(lt) {
				lt.endAsking()
				// Its tries stop, when it is still not found, and a record
				// one is writing is waited for: the host may let go of the
				// session once the close returns. Before forget, so that a
				// close whose context is done waits for it too.
				if s, ok := lt.task.(*soughtTask); ok {
					s.leave()
					s.flush()
				}
				ts.forget(lt)
				return
			}
		}
		lt.decide()
		// Before the end is delivered, which may wait on a run.
		lt.endAsking()
		ts.end(lt)
	}()
}

// startAsking has lt's task's questions asked, for a task that takes answers
// when there is someone to ask ([Config.AskTaskQuestions]); ts.mu held.
func (ts *agentTasks) startAsking(lt *liveTask) {
	if _, ok := lt.task.(agenttool.TaskAnswerer); !ok || lt.elicit == nil {
		return
	}
	// The call has returned: the question is asked under its record
	// context, which nothing cancels but stopAsking.
	var askCtx context.Context
	askCtx, lt.stopAsking = context.WithCancel(withoutBatchValues(lt.rec, ts.a))
	lt.asked = make(chan struct{})
	ts.watchers.Add(1)
	go func() {
		defer ts.watchers.Done()
		defer close(lt.asked)
		ts.ask(askCtx, lt)
	}()
}

// await waits until the task lt is seeking is found, ends unfound, or the
// tasks close. One found is from then on the handle the tool gave, with all
// that handle can do; one lost has its late result queued, starting no run.
func (ts *agentTasks) await(lt *liveTask, s *soughtTask) {
	select {
	case <-s.over:
	case <-ts.closed.Done():
	}
	found, lost := s.outcome()
	if lost {
		lt.mu.Lock()
		lt.quiet = true
		lt.mu.Unlock()
	}
	if found == nil {
		return
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	delete(ts.live, lt.task.ID())
	lt.task = found
	ts.live[found.ID()] = lt
	if !ts.isClosed {
		ts.startAsking(lt)
	}
}

// endsAtClose waits for the end of lt's task as the tasks close, and reports false for
// one left running. A task that has ended, or that its owner was asked to cancel
// before the close, has an end to record: let go of, its started record would stay
// open, and a resumed session would look for work that is over.
func (ts *agentTasks) endsAtClose(lt *liveTask) bool {
	if lt.ended() {
		return true
	}
	if lt.foreign {
		if refused, ok := lt.cancelling(); ok {
			select {
			case <-lt.task.Done():
				return true
			case <-refused:
			case <-ts.waited.Done():
			}
			// It may have ended as the wait did.
			if lt.ended() {
				return true
			}
		}
	}
	if ts.leaves(lt) {
		ts.leave(lt)
		return false
	}
	// Its owner may take long to answer: the close waits for that no longer than
	// its context says.
	lt.decide()
	if err := lt.cancel(CancelReasonSessionClosed, true); err != nil && lt.foreign && !lt.ended() {
		ts.refuse(lt, err)
		return false
	}
	<-lt.task.Done()
	return true
}

// leave notes, once, that the close left lt's task running.
func (ts *agentTasks) leave(lt *liveTask) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !lt.left {
		lt.left = true
		ts.left = append(ts.left, lt.asKept())
	}
}

// BackgroundCancelRefused is the Phase of the [agenttool.Background] record
// that says a task's owner did not take the cancel of [Agent.CloseTasksFunc],
// with its words as the Reason. It ends nothing: the task may still run, and its
// started record stays open to whoever reads those that no ended one follows.
//
// Experimental: agenttool RFC 0002.
const BackgroundCancelRefused = "cancel refused"

// refuse notes that lt's owner did not take the cancel the close asked for. The
// task may never end, so it is waited for no longer.
func (ts *agentTasks) refuse(lt *liveTask, err error) {
	_ = agenttool.WriteRecord(lt.rec, agenttool.Background{Phase: BackgroundCancelRefused, Kind: agenttool.BackgroundKindTask, ID: lt.task.ID(), At: time.Now().UTC(), Reason: err.Error()})
	ts.leave(lt)
}

// settled is told the agent is done with one watched task: it ended and
// its late result is settled, or nothing is delivered for it.
func (ts *agentTasks) settled() {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.moving--; ts.moving == 0 {
		close(ts.rest)
	}
}

// forget drops lt from the live tasks, and its task from LocalTasks.
func (ts *agentTasks) forget(lt *liveTask) {
	if lt.inbox != nil {
		ts.a.endProducer(lt.inbox)
	}
	ts.mu.Lock()
	delete(ts.live, lt.task.ID())
	ts.mu.Unlock()
	ts.local.Forget(lt.task.ID())
}

// end records and delivers the end of lt's task.
func (ts *agentTasks) end(lt *liveTask) {
	ts.forget(lt)
	st, err := lt.task.State(context.Background())
	if err != nil {
		st = agenttool.TaskState{ID: lt.task.ID(), Status: agenttool.TaskFailed, Err: err, Message: err.Error()}
	}
	if errors.Is(st.Err, agenttool.ErrTaskDetached) {
		// The handle stopped following the task, which may still run
		// at its owner: no ended record and no late result, so a resumed
		// session looks for it again (RFC 0002, The handle).
		return
	}
	lt.mu.Lock()
	why, quiet := lt.why, lt.quiet
	lt.mu.Unlock()
	if why != "" && st.Status == agenttool.TaskCancelled {
		// What another owner says of the end, of work that goes on say, is kept.
		// Its words are its own, a remote agent's or a server's, and go to
		// the record and the model: one line, and no more than maxSaid.
		if said := st.Message; said == "" || said == why {
			st.Message = why
		} else {
			st.Message = why + ": " + clip(flat(said), maxSaid)
		}
	}
	if st.Result != nil {
		// What the task returned beside its output, which no late output
		// holds: recorded as an inline result's is, by the call it is of.
		if r, ok := st.Result.Details.(agenttool.Recordable); ok {
			_ = agenttool.WriteRecord(lt.rec, r)
		}
	}
	if s, ok := lt.task.(*soughtTask); ok {
		s.flush()
	}
	// ended, when set, writes the ended record once the late result is on
	// the record, so that a process that dies before then leaves the task
	// to be found again. It is nil when there is no record to write later:
	// LocalTasks writes that of its own tasks, and that of a task whose tool
	// does not resume tasks is written now, since a resume could only call it
	// lost, as is one of an agent nothing records the items of.
	var ended func()
	if lt.foreign {
		id, reason := lt.task.ID(), endReason(st)
		write := func() { _ = agenttool.BackgroundEnd(lt.rec, agenttool.BackgroundKindTask, id, reason) }
		if lt.resumes && ts.a.recordsItems() {
			ended = sync.OnceFunc(write)
		} else {
			write()
		}
	}
	ts.mu.Lock()
	closed := ts.isClosed
	ts.mu.Unlock()
	if closed && why == CancelReasonSessionClosed && st.Status != agenttool.TaskCompleted {
		// The close ended it, and tells nobody (step 6).
		if ended != nil {
			ended()
		}
		return
	}
	late := LateResult{CallID: lt.callID, Tool: lt.tool, State: st, Trigger: lateTrigger(lt.callID, lt.tool, st.ID, lateStatus(st)), Trust: lt.trust.clone()}
	ts.keep(late)
	trig := late.Trigger
	// The item delivered is the true result, marked late; the frame the
	// model reads is an offer made when a request carries it.
	late.Item = lateItem(late)
	ctx := ContextWithTrigger(ts.a.hostContext(), trig)
	if closed {
		// The close did not end it. Queued, it starts no run, and is on a
		// recording host's record for the resumed session.
		ts.report(late, nil, ts.queue(ctx, late, ended))
		return
	}
	ts.keepTaskNotes(lt)
	if quiet {
		// Queued for the next run, starting none.
		ts.report(late, nil, ts.queue(ctx, late, ended))
		return
	}
	if ended != nil {
		ts.a.whenReported(late.Item, ended)
	}
	for {
		d, err := ts.a.Accept(ctx, late.Item)
		if errors.Is(err, ErrHeld) {
			// WhileIdle holds the agent for a change of a few steps.
			select {
			case <-time.After(heldRetry):
				continue
			case <-ts.closed.Done():
				ts.report(late, nil, ts.queue(ctx, late, ended))
				return
			}
		}
		if d == nil {
			// Never delivered: its notes go with it.
			ts.takeNotes(late.CallID, late.State.ID)
		}
		ts.report(late, d, err)
		if d != nil {
			// The task is in motion until its late result is settled: a
			// model call has seen it, the run started for it has ended,
			// or it is left queued ([Agent.WaitForTasks]).
			select {
			case <-d.Done():
			case <-ts.closed.Done():
			}
		}
		return
	}
}

// queue queues late for the next run and starts none, by [Config.RedeliverLate]
// when it is set. ended, when not nil, is called once the result is on the
// record: when RedeliverLate has returned, which a host that records does
// after writing it, and otherwise when the item's queued report is taken.
func (ts *agentTasks) queue(ctx context.Context, late LateResult, ended func()) error {
	ts.a.mu.Lock()
	redeliver := ts.a.cfg.RedeliverLate
	ts.a.mu.Unlock()
	var err error
	if redeliver != nil {
		if err = redeliver(ctx, ts.a, late.Item); err == nil && ended != nil {
			ended()
		}
	} else {
		if ended != nil {
			ts.a.whenReported(late.Item, ended)
		}
		err = ts.a.Redeliver(ctx, late.Item)
	}
	if err != nil {
		ts.takeNotes(late.CallID, late.State.ID)
	}
	return err
}

func (ts *agentTasks) report(late LateResult, d *Delivery, err error) {
	if ts.delivered != nil {
		ts.delivered(late, d, err)
	}
}

// endReason is the reason of a task's ended record: its status, and
// after it what ended it (agenttool RFC 0002, The records).
func endReason(st agenttool.TaskState) string {
	switch {
	case errors.Is(st.Err, agenttool.ErrTaskLost):
		reason := "lost"
		what := strings.TrimPrefix(strings.TrimPrefix(st.Err.Error(), agenttool.ErrTaskLost.Error()), ": ")
		if what != "" {
			reason += ": " + what
		}
		return reason
	case st.Status == agenttool.TaskFailed && st.Err != nil:
		return fmt.Sprintf("%s: %v", st.Status, st.Err)
	case st.Status != agenttool.TaskCompleted && st.Message != "":
		return string(st.Status) + ": " + st.Message
	}
	return string(st.Status)
}

// hostContext is the context a late result is delivered under: the
// values of the last run's context, which a host's recorder values ride
// on, without its cancellation.
func (a *Agent) hostContext() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lastCtx != nil {
		return a.lastCtx
	}
	return context.Background()
}

// lateTrigger is the trigger a late result is delivered under: the
// call's callee trigger with the tool as its source and the task's
// status as the Extra member "status".
func lateTrigger(callID, tool, task, status string) Trigger {
	trig := CalleeTrigger(callID, task)
	trig.Source = tool
	if trig.Extra == nil {
		trig.Extra = map[string]any{}
	}
	trig.Extra["status"] = status
	return trig
}

// keep remembers what the late output does not say of late's task.
func (ts *agentTasks) keep(late LateResult) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.kept == nil {
		ts.kept = map[string]lateKept{}
	}
	st := late.State
	k := lateKept{id: st.ID, err: st.Err, created: st.Created, updated: st.Updated, ttl: st.TTL, questions: st.Questions, trust: late.Trust.clone()}
	if st.Result != nil {
		r := *st.Result
		r.Output, r.Task = openresponses.FunctionCallOutputData{}, nil
		k.result = &r
	}
	ts.kept[late.CallID] = k
}

// lateItem is the late output of late as the agent delivers it: the
// true item, [LateOutput], with the source the callee trigger and no
// more trust than the call's own output (agenttool RFC 0002, Part III):
// untrusted, with every label the call's output carried.
func lateItem(late LateResult) openresponses.Item {
	item, err := WithProvenance(LateOutput(late), Provenance{Source: late.Trigger, Trust: lateTrust(late.Trust)})
	if err != nil {
		// Only a source WithProvenance refuses; the item is still
		// marked untrusted.
		item, _ = WithProvenance(LateOutput(late), Provenance{Trust: lateTrust(late.Trust)})
	}
	return item
}

// lateStatus is the status a late output of a task in state st carries.
func lateStatus(st agenttool.TaskState) string {
	switch st.Status {
	case agenttool.TaskCompleted:
		return openresponses.LateCompleted
	case agenttool.TaskCancelled:
		return openresponses.LateCancelled
	}
	return openresponses.LateFailed
}

// LateOutput is the call's late output: a function_call_output naming
// late.CallID, whose output is what the task returned, as the task
// returned it, text or parts, with no frame, marked late with the status
// the task ended in and the task's id
// ([openresponses.MarkLate]). A failed task's output is its error, a
// cancelled task's the reason it was cancelled, and a completed task
// with no result has an empty one. The agent delivers it, with the
// callee trigger as its source, when a task ends, and it stays in the
// transcript as it is: what a model whose provider takes no second output
// for a call is sent in its place is the frame ([LateResultItem]), an
// offer on the request.
//
// Experimental: agenttool RFC 0002.
func LateOutput(late LateResult) *openresponses.FunctionCallOutput {
	st := late.State
	out := &openresponses.FunctionCallOutput{CallID: late.CallID}
	switch st.Status {
	case agenttool.TaskCompleted:
		if st.Result != nil {
			out.Output = st.Result.Output
		}
	case agenttool.TaskCancelled:
		out.Output = openresponses.FunctionCallOutputData{Text: st.Message}
	default:
		body := st.Message
		if st.Err != nil {
			body = st.Err.Error()
		}
		out.Output = openresponses.FunctionCallOutputData{Text: body}
	}
	marked := openresponses.MarkLate(out, lateStatus(st), st.ID)
	if st.Status == agenttool.TaskCompleted && st.Result != nil && st.Result.IsError {
		// The task ran and its result says it failed (MCP's isError): a
		// completed task, an error result. A failed or cancelled task is
		// not marked, its late status says it.
		marked = openresponses.MarkError(marked)
	}
	return marked
}

// lateResultOf is the LateResult of the late output out, which the
// request holds: its output, status and task come from the item as it
// stands, a placeholder or a clip a hook or the quarantine made of it
// included, the tool from the function_call that made the call, and
// what the item cannot say, the error value, the times, the questions,
// the rest of the result and the trust, from what the agent kept when the
// task ended while the process lives. The frame is built from the item
// alone, so it is the same bytes after a resume.
func (ts *agentTasks) lateResultOf(out *openresponses.FunctionCallOutput, l openresponses.Late, tool string, flow agenttool.Tool) LateResult {
	st := agenttool.TaskState{ID: l.Task}
	switch l.Status {
	case openresponses.LateCompleted:
		st.Status = agenttool.TaskCompleted
		if !emptyOutput(out.Output) || openresponses.ItemIsError(out) {
			st.Result = &agenttool.Result{Output: out.Output, IsError: openresponses.ItemIsError(out)}
		}
	case openresponses.LateCancelled:
		st.Status = agenttool.TaskCancelled
		st.Message = out.Output.Text
	default:
		st.Status = agenttool.TaskFailed
		st.Message = out.Output.Text
	}
	trust := flowTrust(flow)
	if ts != nil {
		ts.mu.Lock()
		k, ok := ts.kept[out.CallID]
		ts.mu.Unlock()
		if ok && k.id == l.Task {
			st.Err, st.Created, st.Updated, st.TTL, st.Questions = k.err, k.created, k.updated, k.ttl, k.questions
			if k.result != nil && st.Status == agenttool.TaskCompleted {
				r := *k.result
				r.Output, r.IsError = out.Output, openresponses.ItemIsError(out)
				st.Result = &r
			}
			trust = k.trust.clone()
		}
	}
	return LateResult{CallID: out.CallID, Tool: tool, State: st, Trigger: lateTrigger(out.CallID, tool, l.Task, string(st.Status)), Trust: trust}
}

// emptyOutput says an output holds nothing: no text and no parts.
func emptyOutput(o openresponses.FunctionCallOutputData) bool {
	return o.Text == "" && o.Parts == nil
}

// frameLate is the item offered in a late output's place: the host's
// [Config.FrameLateResult], or [LateResultItem], without the marks they
// carry, since an offer is a plain item. A hook that fails, or returns
// nil, gets the default, so a late result is never lost to it.
func frameLate(cfg Config, late LateResult) openresponses.Item {
	if hook := cfg.FrameLateResult; hook != nil {
		if item, err := hook(late); err == nil && item != nil {
			base, _, _ := marks(item)
			return base
		}
	}
	item, err := LateResultItem(late)
	if err != nil {
		item = lateResultMessage(late)
	}
	base, _, _ := marks(item)
	return base
}

// LateResultItem is the agent's default frame for a late result: a user
// message that names the call and the task and says how it ended, then
// the whole result, every part and not only its text, or the failure,
// or the cancellation. Its source is the callee trigger, and its trust
// is untrusted, with every label the call's own output carried: a late
// result is data the work produced, not the person's words, and no more
// trusted for arriving later (agenttool RFC 0002, Part III).
//
// It is what the model is sent in place of the late output ([LateOutput])
// when its provider takes no second output for a call: the agent offers
// it on each request that carries the late output, as the request's
// offer for that item ([openresponses.WithOffers]), and the adapter
// sends it. A [Config.FrameLateResult] hook may wrap it or replace it.
//
// Experimental: agenttool RFC 0002.
func LateResultItem(late LateResult) (openresponses.Item, error) {
	return WithProvenance(lateResultMessage(late), Provenance{Source: late.Trigger, Trust: lateTrust(late.Trust)})
}

// lateTrust is untrusted, with the labels the call's output had.
func lateTrust(call *Trust) *Trust {
	var reads []agenttool.Label
	if call != nil {
		reads = call.Reads
	}
	return &Trust{Reads: mergeLabels([]agenttool.Label{agenttool.LabelUntrusted}, reads)}
}

// mergeLabels is a followed by the labels of b it lacks.
func mergeLabels(a, b []agenttool.Label) []agenttool.Label {
	out := append([]agenttool.Label(nil), a...)
	for _, l := range b {
		if !slices.Contains(out, l) {
			out = append(out, l)
		}
	}
	return out
}

// lateResultMessage is a task's end as the model reads it. The call
// already has its output, the immediate one, so the message names the
// call, then gives the result's parts as they are, or its text. The
// header quotes the call, the tool and the task, whose strings are a
// provider's, a tool's or a remote's to choose.
func lateResultMessage(late LateResult) *openresponses.Message {
	st := late.State
	status := string(st.Status)
	if st.Status == agenttool.TaskCompleted && st.Result != nil && st.Result.IsError {
		status += ", with an error"
	}
	head := fmt.Sprintf("[The late result of your call %q (%q), task %q: %s.]", oneLine(late.CallID), oneLine(late.Tool), oneLine(st.ID), status)
	if late.Tool == "" {
		head = fmt.Sprintf("[The late result of your call %q, task %q: %s.]", oneLine(late.CallID), oneLine(st.ID), status)
	}
	switch st.Status {
	case agenttool.TaskCompleted:
		if st.Result == nil || emptyOutput(st.Result.Output) {
			return openresponses.UserText(head)
		}
		out := st.Result.Output
		if out.Parts != nil {
			parts := openresponses.Contents{&openresponses.InputText{Text: head}}
			return openresponses.UserMessage(append(parts, out.Parts...)...)
		}
		return openresponses.UserText(head + "\n" + out.Text)
	case agenttool.TaskFailed:
		// The message is the output's text, as the item holds it: the
		// error value is the host's to read, and may say what the
		// request no longer does.
		return openresponses.UserText(head + "\n" + st.Message)
	case agenttool.TaskCancelled:
		if st.Message != "" {
			return openresponses.UserText(head + "\n" + fmt.Sprintf("The task was cancelled (%s) before it produced a result.", st.Message))
		}
		return openresponses.UserText(head + "\nThe task was cancelled before it produced a result.")
	}
	return openresponses.UserText(head)
}

// Tasks returns the tasks of the agent's calls that are still running,
// keyed by the ID of the call that handed each back: what a host offers
// the model to wait on, read or cancel (agenttool RFC 0002, The
// harness's part, step 4). A task the agent's own calls started is
// agenttool's LocalTasks', and implements agenttool.TaskOutput, keeping
// the last 64 KiB its work printed.
//
// Experimental: agenttool RFC 0002.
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

// WaitForTasks blocks until the agent's tasks are at rest, or ctx is
// done: for a host that answers one request with what the agent did and
// keeps the request open while the work its calls handed back is in
// motion (agenttool RFC 0002, The harness's part, step 7). The tasks
// are at rest when none of the agent's calls' tasks is running, the
// late result of each that ended is settled as [Agent.Accept] settles a
// delivery (a model call has seen it, the run started for it has ended,
// or it is left queued, as it is for a task an abort cancelled and
// while calls are pending), and no run is in flight. While calls are
// pending, what the agent has queued has also been reported as [Queued],
// so that a host that exits then has on record what a recorder writes
// from the report, and the wait may be on a subscriber still hearing an
// event. A report that failed is returned, and stays for the next run to
// end on. A subscriber calls this only with the context it was handed,
// which does not wait for the reports its own delivery holds up: with a
// context of its own it waits on itself. A late result
// starts a run of its own, whose calls may hand back more tasks, so
// the wait covers those too; a host follows the runs by their run_end
// events ([Agent.Subscribe]). [Agent.Tasks] alone does not say this: a
// task leaves it before its late result starts a run.
//
// An agent with no tasks is at rest once it is idle, and so is one
// whose tasks [Agent.CloseTasks] ended.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) WaitForTasks(ctx context.Context) error {
	ts := a.taskState()
	for {
		ts.mu.Lock()
		rest := ts.rest
		ts.mu.Unlock()
		if rest != nil {
			select {
			case <-rest:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// A late result that joined a run in flight is settled before
		// that run ends, and the run may yet hand back a task.
		if err := a.WaitForIdle(ctx); err != nil {
			return err
		}
		ts.mu.Lock()
		moving := ts.moving
		ts.mu.Unlock()
		a.mu.Lock()
		running := a.running
		a.mu.Unlock()
		if moving == 0 && !running {
			return a.awaitReports(ctx)
		}
	}
}

// awaitReports passes the delivery barrier once while calls are pending,
// past the delivery under way and the reports owed, and returns the error
// one failed with, which stays for the next run. A subscriber's own
// context, whose delivery holds them up, waits for nothing.
func (a *Agent) awaitReports(ctx context.Context) error {
	a.mu.Lock()
	waiting := len(a.pending) > 0
	a.mu.Unlock()
	if !waiting {
		return nil
	}
	if a.outside(ctx) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			a.emitMu.Lock()
			a.flushQueued()
			_ = a.unlockEmit()
		}()
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.queuedErr.err
}

// WaitForWatches blocks until the agent is at rest and nothing it
// watches can wake it, or ctx is done: for a host that keeps a request
// open while the agent watches. It returns when the tasks are at rest as
// [Agent.WaitForTasks] says, no run is in flight, no watch is open whose
// events may start a run ([WatchedSource.Consent]), and no queued event
// is about to start one. A watch without consent does not count, its
// events waiting for a run something else starts, and neither does an
// event the agent starts no run for by itself: while a call is pending,
// after a terminating result, once a run it started was aborted, or
// before the host's first run ([WithHostFirstRun]). A
// watch with consent counts for as long as it is open, then too. A host
// ends the watches with [Agent.EndWatches].
//
// Experimental: agenttool RFC 0002.
func (a *Agent) WaitForWatches(ctx context.Context) error {
	ts := a.taskState()
	for {
		if err := a.WaitForTasks(ctx); err != nil {
			return err
		}
		// The tasks and the agent have a lock each, so the tasks are read
		// between two looks at the agent: idle at both with no run begun
		// between them, no call has handed back a task meanwhile.
		a.mu.Lock()
		run, running := a.runID, a.running
		a.mu.Unlock()
		ts.mu.Lock()
		moving := ts.moving
		ts.mu.Unlock()
		a.mu.Lock()
		still := !running && !a.running && a.runID == run && moving == 0
		var open <-chan struct{}
		kicking := false
		if h := a.inbox; h != nil {
			for _, w := range h.watches {
				if w.consent != "" {
					open = w.done
					break
				}
			}
			// A kick in flight with an event to start a run for: it starts
			// the run, or finds it may not, and clears the flag either way.
			// Before the host's first run it may not.
			kicking = !a.hostFirst && h.kicking.Load() && h.kickable(a)
		}
		a.mu.Unlock()
		var retry <-chan time.Time
		switch {
		case !still:
			continue
		case open != nil:
		case kicking:
			retry = time.After(heldRetry)
		default:
			return nil
		}
		select {
		case <-open:
		case <-retry:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// CloseTasks ends the agent's tasks, for a host closing its session
// (agenttool RFC 0002, The harness's part, step 6). A task the agent
// started itself ends with the process, so it is cancelled with the
// reason [CancelReasonSessionClosed], which its ended record says. A
// task of another owner, a server's, may outlive the process: it is left
// running with its started record open, so a resumed session finds it
// again by id ([Agent.ResumeTask]), and returned. No late result is
// delivered for either, since no run will take it. CloseTasks waits for
// the agent to have let go of every task, or for ctx; a task started or
// resumed after it is refused with [ErrTasksClosed].
//
// A task that ended by itself as the session closed, or that the agent had
// cancelled before, an abort's, is neither: its end is recorded as it was, and
// its late result is queued without starting a run ([Config.RedeliverLate]), so
// a host that records has it for the resumed session. CloseTasks waits for the
// end of one already cancelled, of another owner too, unless the owner refused
// the cancel; one that has not ended when ctx is done is left running and
// returned. An owner may take a cancel and never end the task, so ctx should
// have a deadline.
//
// Closing the session closes its events too: CloseTasks first does what
// [Agent.CloseEvents] does, so every watched source ends with the
// reason "session closed" and no inbox takes another event.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) CloseTasks(ctx context.Context) ([]KeptTask, error) {
	return a.CloseTasksFunc(ctx, nil)
}

// CloseTasksFunc is [Agent.CloseTasks], but a task of another owner that
// ends reports true for is cancelled as the agent's own are and not left
// running, one handed back after the close too: for a host whose agent goes
// with the work it was made for, such as work that agent gave one of its own,
// whose answer nobody will read. It is waited for as they are, unless its owner
// refuses the cancel: it may then still run, is returned with those left
// running, and has a record that says so ([BackgroundCancelRefused]). One whose
// owner has not answered when ctx is done is not returned. ends is called
// from more than one goroutine; nil ends none. The first close decides: after
// a CloseTasks the agent has let go of the tasks it left running, and no later
// CloseTasksFunc cancels them.
//
// A task not found again since a resume ([Agent.ResumeTask]) that ends reports
// true for is recorded as cancelled all the same, in words that say it was not
// found: its owner has not been told, and only a try still out that finds it
// cancels it.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) CloseTasksFunc(ctx context.Context, ends func(KeptTask) bool) ([]KeptTask, error) {
	eerr := a.CloseEvents(ctx)
	ts := a.taskState()
	ts.mu.Lock()
	if ends != nil {
		ts.ends = ends
	}
	ts.isClosed = true
	// No late output will be appended for a note still held.
	ts.notes = nil
	ts.mu.Unlock()
	ts.closeTasks()
	done := make(chan struct{})
	go func() { ts.watchers.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		eerr = ctx.Err()
		ts.stopWait()
		ts.mu.Lock()
		live := slices.Collect(maps.Values(ts.live))
		ts.mu.Unlock()
		for _, lt := range live {
			<-lt.decided
		}
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	kept := ts.left
	ts.left = nil
	return kept, eerr
}

// ResumeTask finds again, on resuming a session, the task the call
// callID handed back before the process ended (agenttool RFC 0002,
// Replay and resume). started is the call's latest started record of
// kind task with no ended record after it; tool is the call's tool,
// which agenttool.ResumeTaskOf asks for the task. The call is never run
// again.
//
// A task the tool finds is waited on as any other, and its end is
// delivered as the call's late result, starting a run when the agent is
// idle. A task it cannot find, because it does not resume tasks or
// answers agenttool.ErrTaskLost, is lost: its ended record says "lost"
// and what the tool did, and its late result, failed, is queued for the
// next run without starting one ([Config.RedeliverLate]), so no call
// waits forever and the person's next prompt takes it. A nil tool, one
// the agent no longer has, loses the task too.
//
// Any other error of the tool, agenttool.ErrTaskDetached too, says that
// the task could not be looked for, not that it is gone. ResumeTask then
// returns as for a task found, and the task is listed as working
// ([Agent.Tasks]) while the agent asks the tool for it again: after a
// second, then twice as long each time, at most 30 seconds apart, under
// contexts that have ctx's values and not its end. Found, it is that
// task: [Agent.Tasks] then gives the tool's own handle. An answer of
// agenttool.ErrTaskLost loses it, and so do five minutes from the first
// failure: its ended record and late result then say that it could not be
// found again and may still be running at its owner. Until then its state's
// message, and at the end those two, carry what the latest try answered, one
// line and cut at 300 bytes. A try still out at that time has its context
// cancelled; the context of a try that found the task never is. Cancelled
// while not found, it ends as cancelled at once, and a try that finds it all
// the same cancels what it found, telling [Config.OnWatchError] if that is
// refused. [Agent.CloseTasks] leaves it as it leaves a task of another owner,
// to be looked for at the next resume; [Agent.CloseTasksFunc] records one that
// ends reports true for as cancelled, though its owner was not told.
// [Agent.WaitForTasks] waits for it as for any task, so as long as the five
// minutes while it is not found.
//
// A tool may therefore be asked for one task more than once. It should write
// its started record only once it has the task, and return an error wrapping
// agenttool.ErrTaskLost only when the task is gone. A record a try writes after
// the task ended unfound, or was left by the close, is dropped.
//
// The records are written with ctx's values, and [Config.ToolRecorder]
// when it is set. ResumeTask returns [ErrTasksClosed] after
// [Agent.CloseTasks].
//
// Experimental: agenttool RFC 0002.
func (a *Agent) ResumeTask(ctx context.Context, callID string, tool agenttool.Tool, started agenttool.Background) error {
	name := ""
	if tool != nil {
		name = tool.Name()
	}
	return a.resumeTask(ctx, callID, name, tool, started)
}

// ResumeTaskNamed is [Agent.ResumeTask] for a host that has the call's
// tool by name, as a session's record names it: the agent finds the
// tool among its own ([Config.ResolveTools]). A tool it no longer has
// leaves the task lost.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) ResumeTaskNamed(ctx context.Context, callID, toolName string, started agenttool.Background) error {
	a.mu.Lock()
	cfg := a.cfg
	a.mu.Unlock()
	var tool agenttool.Tool
	for _, t := range cfg.ResolveTools(ctx) {
		if t.Name() == toolName {
			tool = t
			break
		}
	}
	return a.resumeTask(ctx, callID, toolName, tool, started)
}

func (a *Agent) resumeTask(ctx context.Context, callID, name string, tool agenttool.Tool, started agenttool.Background) error {
	ts := a.taskState()
	ts.mu.Lock()
	closed := ts.isClosed
	ts.mu.Unlock()
	if closed {
		return ErrTasksClosed
	}
	a.mu.Lock()
	cfg := a.cfg
	a.mu.Unlock()
	recorder, events := cfg.ToolRecorder, cfg.Events
	// The record's consent, and none it does not carry, nor any with no
	// recorder to write it again: the resumed task's events start runs
	// as they did before, and its started record, written again, keeps
	// it, stamped by the harness as the call's was (agenttool RFC 0002,
	// Replay and resume).
	consent := started.Consent
	if recorder == nil || !agenttool.ValidConsent(consent) {
		consent = ""
	}
	ctx = agenttool.WithCall(ctx, agenttool.Call{ID: callID})
	if recorder != nil {
		// The resumed work writes its started record again, with a new
		// Ref, beside the call, as the work did before the restart.
		ctx = agenttool.ContextWithRecorder(ctx, stampConsentFor(recorder, callID, consent))
	} else if fn, ok := agenttool.RecorderFrom(ctx); ok {
		ctx = agenttool.ContextWithRecorder(ctx, stampConsentFor(fn, "", ""))
	}
	rec := context.WithoutCancel(ctx)
	lt := &liveTask{callID: callID, tool: name, trust: flowTrust(tool), foreign: true, rec: rec,
		resumes: tool != nil && agenttool.IsTaskResumer(tool)}
	questionsOf(lt, cfg, ctx)
	if events {
		// The resumed work emits into an inbox bound to the call and
		// the task, as the work did before the restart.
		lt.inbox = a.openProducer(toolOrigin(name, callID, started.ID), consent, nil, ctx)
		ctx = agenttool.ContextWithEvents(ctx, lt.inbox.sink())
	}
	var err error
	if tool == nil {
		err = fmt.Errorf("%w: agentturn: the agent has no tool %q", agenttool.ErrTaskLost, name)
	} else {
		lt.task, err = agenttool.ResumeTaskOf(ctx, tool, started)
	}
	switch {
	case errors.Is(err, agenttool.ErrTaskLost):
		lt.task, lt.quiet = lostTask{id: started.ID, err: err}, true
	case err != nil:
		// Looked for again, under the same values: the call, the recorder,
		// the inbox.
		lt.task = a.seekTask(ctx, tool, started, err)
	}
	ts.watch(lt)
	return nil
}

// lostTask is a task its owner no longer has: failed with an error
// wrapping agenttool.ErrTaskLost, ended from the start.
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

// seekPhase is where the looking for a task not found at first has come to.
type seekPhase int

const (
	seekSeeking seekPhase = iota
	// seekFound: found is the tool's handle.
	seekFound
	// seekCancelled and seekLost: the task ended without being found.
	seekCancelled
	seekLost
	// seekLeft: the tasks closed, and it is left to the next resume.
	seekLeft
)

// soughtTask is a task a resume could not look for, working as far as anybody
// knows, while the tool is asked for it again. Once found the agent's tasks
// hold the tool's handle, and this one forwards to it for whoever still holds
// this one: its state, its end, a cancel, what it prints and what it is about.
type soughtTask struct {
	id string
	// ctx is what each try is made under, without cancellation, and try asks
	// the tool once.
	ctx context.Context
	try func(context.Context) (agenttool.Task, error)
	// refused is told of a found task that did not take the cancel made
	// before it was found.
	refused func(error)
	// over is closed once the looking is, and done once the task has ended
	// or this handle stopped following it.
	over, done chan struct{}
	// records is full while a try writes a background record, so that none
	// follows the ended record or the close's return. A channel and not a
	// mutex, so that waiting for it is a wait testing/synctest sees.
	records chan struct{}

	mu    sync.Mutex
	phase seekPhase
	found agenttool.Task
	// state is what State says of a task not found.
	state agenttool.TaskState
	// stop cancels the context of the try that is out, nil with none.
	stop context.CancelFunc
	// expiry gives up a try still out after a cancel, when its time comes.
	expiry *time.Timer
	// last is the error of the latest try that answered.
	last error
	// cancelled is the context of the Cancel made while seeking.
	cancelled context.Context
}

// seekTask is the task started names, which tool could not look for, with
// first its error. ctx is what the first try was made under.
func (a *Agent) seekTask(ctx context.Context, tool agenttool.Tool, started agenttool.Background, first error) *soughtTask {
	now := time.Now()
	s := &soughtTask{
		id: started.ID, over: make(chan struct{}), done: make(chan struct{}), last: first,
		records: make(chan struct{}, 1),
		state:   agenttool.TaskState{ID: started.ID, Status: agenttool.TaskWorking, Message: seekingSaid(first), Created: now, Updated: now},
	}
	s.ctx = context.WithoutCancel(ctx)
	if fn, ok := agenttool.RecorderFrom(s.ctx); ok {
		s.ctx = agenttool.ContextWithRecorder(s.ctx, s.gate(fn))
	}
	s.try = func(ctx context.Context) (agenttool.Task, error) {
		return agenttool.ResumeTaskOf(ctx, tool, started)
	}
	s.refused = func(err error) {
		a.mu.Lock()
		report := a.cfg.OnWatchError
		a.mu.Unlock()
		if report != nil {
			report(started.ID, fmt.Errorf("agentturn: task %s: cancelling it once found: %w", started.ID, err))
		}
	}
	return s
}

// gate is fn, dropping the background records written once the task ended
// without being found or was left by the close: a started record after its
// ended one would have the next resume look for it again, and after the close
// the host may no longer hold the session.
func (s *soughtTask) gate(fn agenttool.RecordFunc) agenttool.RecordFunc {
	return func(ctx context.Context, rec *agenttool.Record) error {
		if rec == nil || rec.NS != agenttool.BackgroundNS {
			return fn(ctx, rec)
		}
		s.records <- struct{}{}
		defer func() { <-s.records }()
		s.mu.Lock()
		over := s.phase == seekCancelled || s.phase == seekLost || s.phase == seekLeft
		s.mu.Unlock()
		if over {
			return nil
		}
		return fn(ctx, rec)
	}
}

// flush waits for a record a try is writing.
func (s *soughtTask) flush() {
	s.records <- struct{}{}
	<-s.records
}

// seek tries until the task is found, lost, cancelled or left.
func (s *soughtTask) seek() {
	until := time.Now().Add(seekFor)
	deadline := time.NewTimer(seekFor)
	defer deadline.Stop()
	for wait := seekFirst; ; wait = min(2*wait, seekMost) {
		select {
		case <-time.After(wait):
		case <-deadline.C:
			s.giveUp()
			return
		case <-s.over:
			return
		}
		ctx, stop := context.WithCancel(s.ctx)
		s.mu.Lock()
		if s.phase != seekSeeking {
			s.mu.Unlock()
			stop()
			return
		}
		s.stop = stop
		s.mu.Unlock()
		back := make(chan struct{})
		go func() {
			defer close(back)
			s.took(s.try(ctx))
		}()
		select {
		case <-back:
		case <-deadline.C:
			s.giveUp()
			return
		case <-s.over:
			// Cancelled or left, or the try ended the looking itself:
			// nothing more to wait for here. The try tells took when
			// it is back.
			s.bound(until)
			return
		}
	}
}

// bound has a try still out after a cancel given up at until all the same.
// One left by the close has had its context cancelled.
func (s *soughtTask) bound(until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop != nil {
		s.expiry = time.AfterFunc(time.Until(until), s.stop)
	}
}

// took is told what a try returned.
func (s *soughtTask) took(task agenttool.Task, err error) {
	s.mu.Lock()
	if s.expiry != nil {
		s.expiry.Stop()
		s.expiry = nil
	}
	// The try is back. The context of one that found the task is never
	// cancelled: the task may live on it.
	if s.stop != nil && err != nil {
		s.stop()
	}
	s.stop = nil
	switch {
	case s.phase == seekCancelled && err == nil:
		ctx := s.cancelled
		s.mu.Unlock()
		if err := task.Cancel(ctx); err != nil {
			s.refused(err)
		}
		return
	case s.phase != seekSeeking:
		// Lost or left: what was found is left running.
	case err == nil:
		s.phase, s.found = seekFound, task
		close(s.over)
		go func() {
			<-task.Done()
			close(s.done)
		}()
	case errors.Is(err, agenttool.ErrTaskLost):
		s.lose(err)
	default:
		s.last = err
		s.state.Message, s.state.Updated = seekingSaid(err), time.Now()
	}
	s.mu.Unlock()
}

// giveUp is the end of the time there is: it gives up the try that is out, and
// loses a task still not found.
func (s *soughtTask) giveUp() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase == seekSeeking {
		last := errSaid(s.last)
		if s.stop != nil {
			last = "the last try did not answer, the one before it: " + last
		}
		// The last error is words alone: an ErrTaskDetached in it must not
		// make this a handle that stopped following.
		s.lose(fmt.Errorf("%w: agentturn: it could not be found again for %s, and it may still be running at its owner: %s", agenttool.ErrTaskLost, seekFor, last))
	}
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
}

// lose ends a task still sought as lost with err; s.mu held.
func (s *soughtTask) lose(err error) {
	s.phase = seekLost
	s.state.Status, s.state.Err, s.state.Message, s.state.Updated = agenttool.TaskFailed, err, err.Error(), time.Now()
	close(s.over)
	close(s.done)
}

// leave stops the looking for a task still sought: the handle stopped, not
// the task.
func (s *soughtTask) leave() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != seekSeeking {
		return
	}
	s.phase = seekLeft
	s.state.Err = agenttool.ErrTaskDetached
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
	close(s.over)
	close(s.done)
}

// outcome is the handle found, or nil, and whether the task is lost.
func (s *soughtTask) outcome() (found agenttool.Task, lost bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.found, s.phase == seekLost
}

func (s *soughtTask) ID() string            { return s.id }
func (s *soughtTask) Done() <-chan struct{} { return s.done }

func (s *soughtTask) State(ctx context.Context) (agenttool.TaskState, error) {
	s.mu.Lock()
	found, st := s.found, s.state
	s.mu.Unlock()
	if found != nil {
		return found.State(ctx)
	}
	return st, nil
}

// foundTask is the handle found, or nil.
func (s *soughtTask) foundTask() agenttool.Task {
	found, _ := s.outcome()
	return found
}

// Output implements agenttool.TaskOutput with the found handle's, and has
// nothing to give without one.
func (s *soughtTask) Output(ctx context.Context, since int64) ([]byte, int64, error) {
	if o, ok := s.foundTask().(agenttool.TaskOutput); ok {
		return o.Output(ctx, since)
	}
	return nil, since, nil
}

// About implements agenttool.TaskAbout with the found handle's.
func (s *soughtTask) About() string {
	if a, ok := s.foundTask().(agenttool.TaskAbout); ok {
		return a.About()
	}
	return ""
}

// Cancel ends a task not found as cancelled at once, and stops the tries. The
// one that is out goes on: what it finds is cancelled.
func (s *soughtTask) Cancel(ctx context.Context) error {
	s.mu.Lock()
	if found := s.found; found != nil {
		s.mu.Unlock()
		return found.Cancel(ctx)
	}
	defer s.mu.Unlock()
	if s.phase != seekSeeking {
		return nil
	}
	s.phase, s.cancelled = seekCancelled, context.WithoutCancel(ctx)
	s.state.Status, s.state.Message, s.state.Updated = agenttool.TaskCancelled, unreachedMessage, time.Now()
	close(s.over)
	close(s.done)
	return nil
}
