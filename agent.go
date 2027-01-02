package agentturn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// Errors returned by [Agent].
var (
	// ErrRunning is returned when Prompt, Continue, Resume, SetConfig or
	// SetTranscript is called while a run is active.
	ErrRunning = errors.New("agentturn: agent is already running")
	// ErrHeld is [ErrRunning] for an agent held idle by
	// [Agent.WhileIdle]: [Agent.Deliver] refuses so before it queues
	// anything, so a host that wrote the input first knows to take it
	// back.
	ErrHeld = fmt.Errorf("%w: it is held idle", ErrRunning)
	// ErrInputRequired is returned when the last run left calls
	// unanswered, deferred to the caller or cut off by an abort or a
	// failure; answer them through [Agent.Resume], or open the next
	// [Agent.Prompt] with their outputs, each built with [Answer.Item]
	// to carry what a Resume's answer says of it. The typed errors of tools/agent
	// and tools/a2a match it with errors.Is, so a host can ask "does any
	// sub-agent need input" once, and implement [InputRequired], which
	// names what each waits on.
	ErrInputRequired = errors.New("agentturn: pending tool calls must be resumed before continuing")
	// ErrTerminated is returned by [Agent.Deliver] when the last run
	// ended on a terminating result, [StopTerminate] or
	// [StopPartialTerminate], and no run has started since: what the
	// result says is the host's to read before the next run, a
	// handoff's transfer above all, whose receiver's run the host
	// starts under the receiver's configuration. The items stay queued
	// for that run, which takes them before its first model call; a
	// host whose terminating result was the run's answer starts it with
	// [Agent.Continue].
	ErrTerminated = errors.New("agentturn: the last run ended on a terminating result; the delivery waits for the host's next run")
	// ErrAborted is returned by [Agent.Deliver], and a [Delivery]'s
	// Wait, when an abort stopped the agent before a run took the
	// delivery's items: an abort of the run in flight before it took
	// them, with that run's end, or one that arrived after the accept
	// and before the run that takes them started, with no end, since
	// no run ended on it. The error wraps the abort's cause as well,
	// so errors.Is(err, context.Canceled) holds for [Agent.Abort]; a
	// caller tells it from its own wait ending by ErrAborted. The items
	// stay queued for the host's next run.
	ErrAborted = errors.New("agentturn: aborted before a run took the delivery")
	// ErrDropped is returned by [Agent.Deliver], and a [Delivery]'s
	// Wait, when [Agent.DropQueued] dropped the delivery's items before
	// a run took them: they are no longer queued, so no run takes them
	// and none is started for them. A delivery a run took before the
	// drop is settled as it would have been.
	ErrDropped = errors.New("agentturn: queued input dropped before a run took the delivery")
	// ErrNoDrop is the answer to a drop of queued input when the
	// [Control] asked offers none, one that is no [Dropper]: a front
	// serving such a Control answers a drop with it, front/control's
	// Handler as its no_drop code, which its Client decodes back to
	// ErrNoDrop. A front that drops queued input as part of a cancel
	// can treat it as nothing to withdraw.
	ErrNoDrop = errors.New("agentturn: the agent offers no drop of queued input")
)

// InputRequired is the error of a composition tool whose callee, a
// child run or a remote agent's task, stopped waiting on an answer
// nobody could give inside the call: tools/agent's and tools/a2a's
// InputRequiredError implement it, and a third such tool should. One
// errors.As finds what is waiting whichever tool failed, where a type
// switch per implementation misses the next one. An implementation
// also matches [ErrInputRequired] under errors.Is.
type InputRequired interface {
	error
	// PendingCalls names what the callee waits on, in one shape.
	PendingCalls() []WaitingCall
}

// WaitingCall is one item a callee waits on, as [InputRequired] names
// it: a call the callee's model made that its policy deferred, or a
// question a remote task asked that is not a call.
type WaitingCall struct {
	// ID is the item's ID: the call's call ID, or the question's
	// message ID, else the task's ID when the task sent none.
	ID string
	// Name and Args are the call's, the arguments those it would run
	// with; both are empty for a question that is not a call.
	Name string
	Args json.RawMessage
	// Callee is what waits: the child's run ID, or the remote task's
	// ID.
	Callee string
}

var (
	// ErrNotPending is returned when Resume was given an answer for a
	// call that is not pending, left a pending call unanswered, or was
	// called with nothing pending, and when a Prompt opens with an
	// output for a call that is not pending.
	ErrNotPending = errors.New("agentturn: output does not answer a pending call")
	// ErrAmbiguousCall is returned when Resume was asked to approve a
	// call that may already have run, one [PendingCall.MayHaveRun]
	// reports, whose tool does not say it can run again: agenttool's
	// replay is unknown, or keyed and the key of the dispatch it would
	// repeat is not known, or keyed and the approval changes the
	// arguments under that key, or keeps them under another. Such a
	// call must not run again; answer
	// it with [OutcomeUnknown] so the model can check before it asks
	// again, or, when the host accepts the risk, approve it with
	// [Answer.WithRunAgain].
	ErrAmbiguousCall = errors.New("agentturn: a call that may have run cannot run again")
	// ErrCallAnswered is returned when Resume was asked to approve a
	// call pending as [PendingAnswered], [PendingRejected] or
	// [PendingReturned]: a record answered it without running it again,
	// refused it, or holds what its tool returned, and only its output
	// may follow.
	ErrCallAnswered = errors.New("agentturn: an answered call is owed its output and nothing else")
	// ErrNotReleased is returned, wrapping the hook's error, when Resume's
	// [Config.BeforeRelease] failed: nothing ran, and the calls wait for
	// the same answers.
	ErrNotReleased = errors.New("agentturn: whether the waiting calls may still run could not be decided")
)

// Agent is the stateful loop: a transcript, queues, subscribers and run
// control over [Run]. One run at a time; a second Prompt while one is
// active returns [ErrRunning]. The zero Agent has no model and is idle;
// use [New].
//
// Subscribers are called synchronously, in registration order, for every
// event, so every event is a barrier: the loop does not move to the next
// phase until each subscriber has returned, a tool that raises an event
// with [Invoke] waits for them, and so does a caller queueing an item
// with [Agent.Steer]. One event is delivered at a time, whichever
// goroutine raised it, so a subscriber is never entered from two
// goroutines at once. A subscriber that steers or prompts the agent
// from inside an event does so with the context it was handed, which
// carries the delivery it already holds, or from another goroutine. A subscriber that returns an
// error ends the run with ReasonError. Every event is delivered with a
// context whose cancellation is lifted: [Agent.Abort] reaches the model
// stream and the running tools, and the events that follow it, the
// tool_end of a cut-off call and the run_end among them, still reach a
// subscriber that writes durable state with a context it can use. A
// subscriber that fails while the run is being aborted ends it with
// ReasonAborted and its error joined to the context error on RunEnd.Err.
type Agent struct {
	cfg Config

	// tasksOnce makes tasks, the agent's tasks and their watchers
	// (Config.Tasks), on first use.
	tasksOnce sync.Once
	tasks     *agentTasks

	// emitMu is the delivery barrier: one event reaches the subscribers
	// at a time, whichever goroutine raised it.
	emitMu sync.Mutex

	mu sync.Mutex
	// inbox is the agent's event producers and watched sources
	// (agenttool RFC 0002, Part II), made on first use and guarded by
	// mu.
	inbox *eventHub
	// eventOrigins is where the event items of the transcript came from.
	eventOrigins itemOrigins
	transcript   Transcript
	subs         []subscription
	nextSub      int
	steer        []queuedItem
	followUp     []queuedItem
	running      bool
	// runEnded is set once the run's end has been delivered, so a
	// quarantine made between it and the run's return is reported
	// ([QuarantineAdded]) rather than carried by no event.
	runEnded bool
	// lastCtx is the values of the context the last run was started
	// with, without its cancellation: the context an event that
	// belongs to no run, [QuarantineAdded], is delivered under, so a
	// subscriber that tells sessions apart by the context, a recorder
	// filing a host's child, finds the run's.
	lastCtx context.Context
	// quarantineOwed are the events that belong to no run and have not
	// been delivered yet: the [QuarantineAdded] events Agent.Quarantine
	// raised and the [QueueDropped] events Agent.DropQueued did.
	quarantineOwed []Event
	// held is set while [Agent.WhileIdle] runs its function: no run
	// starts, and nothing else is refused.
	held bool
	// closing is set once the run in flight is past its last drain of
	// the queues, before its run_end: an item steered after it waits
	// for the next run, so Deliver starts one rather than joining.
	closing bool
	// drains counts the drains of the steer queue that took something,
	// and seen is what it was when the last request was sent, so
	// Deliver can tell a model call has seen the items it queued.
	drains int
	seen   int
	// progress is closed and replaced when seen moves, a run marks
	// itself past its last drain, or a run ends: what Deliver waits on.
	progress chan struct{}
	// lastEnd is the end of the last run, for a Deliver whose items that
	// run took and ended without a model call seeing them.
	lastEnd *RunEnd
	// aborts counts the aborts the agent has received, run or no run,
	// and abortCause is the last one's cause, so a delivery accepted
	// before an abort that found no run to stop, the run in flight
	// having ended or being past its last drain, starts none (#312).
	aborts     int
	abortCause error
	// eventStarter is the producer whose events started the run in
	// flight, nil for a run anything else started: an abort of the run
	// holds it from starting another until a person's run has run
	// (agenttool RFC 0002, Part II).
	eventStarter *producer
	// hostFirst is [WithHostFirstRun], cleared by the first run that
	// starts: no event starts a run while it is set.
	hostFirst bool
	// queued holds the accepts not yet reported: Steer and FollowUp
	// append, and the goroutine that owns delivery reports them at its
	// next event, or, while a run is in flight, the accept itself when
	// no event is being delivered and otherwise the delivery under way
	// as it lets the barrier go (reportQueued, #302).
	queued []*Queued
	// onReport holds, by item, what to call once that item's queued report
	// has been taken ([Agent.whenReported]).
	onReport map[openresponses.Item]func()
	// queuedOutside counts the accepts among queued that came from
	// outside the agent's subscribers, which a delivery under way keeps
	// reporting as it lets the barrier go; a subscriber's own waits for
	// the run's next event once one pass has been made (unlockEmit).
	queuedOutside int
	// events is the context the run in flight delivers its events
	// under, which a queued report made outside its events is
	// delivered under too.
	events context.Context
	// queuedErr is a subscriber's error on a queued report that no run
	// has been told of, which the next event of a run returns, ending
	// the run as an error on a report ahead of it would ([Agent.holdReport]).
	queuedErr reportError
	// failed is the subscription that returned dispatch's last error.
	failed int
	// steered is closed by a steer and replaced when the steer queue is
	// drained, so a tool's batch hears a steer made during it.
	steered chan struct{}
	runID   string
	turn    int
	cancel  context.CancelCauseFunc
	// runCancel cancels the context RunContext hands the run's tools,
	// which outlives the run's own.
	runCancel context.CancelCauseFunc
	idle      chan struct{}
	pending   []PendingCall
	// notes are the notes the last run owed and could not append, with
	// nothing pending to wait on ([RunEnd.Notes]); the next run appends
	// them first.
	notes []Note
	// seeded is what WithPending gave, applied to the pending calls
	// once every option has run.
	seeded []PendingCall
	// reserved holds the call IDs a record names beyond the transcript,
	// which a call the model makes must not take.
	reserved map[string]bool
	// reasoning says which model produced the reasoning items of the
	// transcript it knows, so a run leaves another model's out of its
	// requests.
	reasoning ReasoningModels
	// persons names the person's own messages of the transcript it
	// knows, which a run puts on the transform's context.
	persons PersonMessages
	// quarantine holds the items quarantined for the rest of the
	// conversation, shared with each run.
	quarantine *quarantine
	// asks holds the questions QuestionElicitor raised that Reply can
	// still answer, by ID.
	asks map[string]*asking
	// waiting holds the questions delivered and not yet closed, in the
	// order they were asked, and replays the ones each subscriber that
	// attached while they waited is owed, by subscription ID: sent
	// before the next event it gets, or by Subscribe's own delivery if
	// none comes first.
	waiting []*Question
	replays map[int][]*Question
	// settleHook, set by tests alone, is called by a delivery waiting
	// for the run in flight, with a.mu released: woke false as it
	// starts to wait, true once the run has moved and before it looks.
	settleHook func(woke bool)
}

type subscription struct {
	id int
	fn func(context.Context, Event) error
}

// Option configures a new Agent.
type Option func(*Agent)

// WithTranscript starts the agent from an existing transcript, as when
// resuming a session. Function calls anywhere in it that have no
// output are pending, with [PendingUnknown] as their reason since the
// loop cannot say whether they ran, as they would be after the run
// that made them: Prompt and Continue return [ErrInputRequired] until
// [Agent.Resume] has answered them, or a Prompt opens with their
// outputs. Resume holds an approval of such a call to the replay rule,
// since it may have run; [WithPending] says which ones did not.
func WithTranscript(t Transcript) Option {
	return func(a *Agent) {
		a.transcript = append(Transcript(nil), t...)
		a.pending = pendingCalls(unansweredCalls(a.transcript), PendingUnknown)
	}
}

// WithPending says why the calls the seeded transcript leaves without
// an output are pending, and with what key they were handed to their
// tools, from a record that knows more than the transcript does: a
// session's dispatch entries tell a call that never started from one
// that may have run. Each is matched to a pending call by its call ID,
// with the same name and arguments; one that matches none is ignored,
// and a pending call it does not list stays [PendingUnknown]. A call
// it lists as never started, or as deferred before any dispatch, is
// approved without the replay rule [Agent.Resume] applies to the
// others, and one it lists as answered takes only an output. It applies to the
// transcript [WithTranscript] gives, whichever option comes first; for
// one [Agent.SetTranscript] sets later, [Agent.SetPending] does the
// same. The session package's AgentOptions gives both options for a
// stored session.
func WithPending(pending []PendingCall) Option {
	return func(a *Agent) {
		a.seeded = append([]PendingCall(nil), pending...)
	}
}

// WithReservedCallIDs names call IDs a call the model makes must not
// take although the transcript does not hold them: the calls a
// compaction folded out of a session's context, or a trim dropped, are
// still on its path, those of a branch a rewind or a fork left are
// still in the session, and a provider that numbers its calls per
// response repeats their IDs. A call that repeats one runs under an ID
// of the loop's own, as a call repeating one in the transcript does.
// The session package's AgentOptions gives every call ID in a stored
// session.
func WithReservedCallIDs(ids []string) Option {
	return func(a *Agent) { a.reserve(ids) }
}

// WithHostFirstRun keeps the agent's first run the host's: no event
// starts a run until the agent has started one some other way, by Prompt,
// Continue, Resume or a delivery, whatever its producer's consent. The
// events handed over before stay queued, and that run takes them. A late
// result's run is a delivery's, and counts as a first run too. It is for
// a host that has a source watched ([Agent.Watch]) before it prompts.
//
// Experimental: agenttool RFC 0002.
func WithHostFirstRun() Option {
	return func(a *Agent) { a.hostFirst = true }
}

// New builds an agent.
func New(cfg Config, opts ...Option) *Agent {
	a := &Agent{cfg: cfg, idle: closedChan(), steered: make(chan struct{}), progress: make(chan struct{}), quarantine: &quarantine{}}
	for _, opt := range opts {
		opt(a)
	}
	a.seedPending()
	return a
}

// seedPending applies what WithPending gave to the pending calls.
func (a *Agent) seedPending() {
	mergePending(a.pending, a.seeded)
	a.seeded = nil
}

// mergePending replaces each of pending with what known says of the
// same call, matched by call ID and, where known has the call, its name
// and arguments, keeping the transcript's own call item.
func mergePending(pending, known []PendingCall) {
	byID := make(map[string]PendingCall, len(known))
	for _, p := range known {
		if p.Call != nil {
			byID[p.Call.CallID] = p
		}
	}
	for i, p := range pending {
		q, ok := byID[p.Call.CallID]
		if !ok || q.Call.Name != p.Call.Name || q.Call.Arguments != p.Call.Arguments {
			continue
		}
		q.Call = p.Call
		q.Notes = liveNotes(q.Notes)
		pending[i] = q
	}
}

// keepNotes moves the notes the calls of known waited with onto the
// last call of pending that known held too, and drops them when none
// is: the calls pending at once are of one batch, and its notes wait
// while any of them does.
func keepNotes(pending, known []PendingCall) {
	for i := range pending {
		pending[i].Notes = liveNotes(pending[i].Notes)
	}
	var notes []Note
	ids := map[string]bool{}
	for _, p := range known {
		notes = append(notes, p.Notes...)
		if p.Call != nil {
			ids[p.Call.CallID] = true
		}
	}
	last := -1
	for i := range pending {
		pending[i].Notes = nil
		if ids[pending[i].Call.CallID] {
			last = i
		}
	}
	if last >= 0 && len(notes) > 0 {
		pending[last].Notes = notes
	}
}

// keepOwed keeps the owed notes whose call's output is in t: they
// follow that output, and one whose output is gone goes with it. A note
// about no call is kept, since nothing says it is gone.
func keepOwed(notes []Note, t Transcript) []Note {
	if len(notes) == 0 {
		return nil
	}
	answered := map[string]bool{}
	for _, item := range t {
		if out, ok := item.(*openresponses.FunctionCallOutput); ok {
			answered[out.CallID] = true
		}
	}
	var out []Note
	for _, n := range notes {
		if n.CallID == "" || answered[n.CallID] {
			out = append(out, n)
		}
	}
	return out
}

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// Config returns the agent's configuration. It is safe to call from any
// goroutine, a hook's and a subscriber's among them. The value is a copy
// of the struct whose slices and maps are the agent's own: treat them as
// read-only, and change the configuration with [Agent.SetConfig].
func (a *Agent) Config() Config {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cfg
}

// SetConfig replaces the configuration for the next run: model,
// instructions, reasoning, tools, hooks, all of it. It returns
// [ErrRunning] while a run is active. Subscribers and the queues are
// kept, so anything steered or queued under the old configuration
// goes to the next run under the new one; a session recorder attached
// to the agent sees the change as a config delta on the next turn.
//
// The transcript is kept too, reasoning items included, and the loop
// owns what a change of model means for them: a reasoning item carries
// a signature only its own provider accepts, so each request leaves
// out the ones a model with another [Config.ModelName] produced, which
// the agent attributed as its runs went (see [ReasoningModels]). The
// transcript and a record of it keep them, and a configuration that
// switches back to that model is sent them again. A configuration with
// an empty ModelName names no model, so nothing is attributed to it
// and nothing is left out of its requests. A session recorder
// describes what a request leaves out with the format's omit setting,
// so the responses after such a change keep their request hash.
func (a *Agent) SetConfig(cfg Config) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return ErrRunning
	}
	a.cfg = cfg
	return nil
}

// SetTranscript replaces the transcript, as when switching to another
// branch of a session, or when a handoff trims what the receiving
// configuration sees, between runs and once. A handoff's trim must
// leave a transcript the receiver can continue ([CanContinue]): one
// that would leave a model output last, a transfer's preamble once its
// call is trimmed, is continued with a developer message naming the
// transfer, the sender and the receiver as the next run's prompt, as the
// handoff package does, so a recorder writes it. It returns
// [ErrRunning] while a run is active. A session recorder writing the agent describes
// a trim the format can describe, items left out with their order kept,
// outputs or images sent as a placeholder, with an omit before the next
// response, which keeps its hash; one that moves to another branch of
// the record is the session package's MoveTo. A handoff to another model need not trim the previous model's
// reasoning items: the loop leaves them out of each request, as
// [Agent.SetConfig] says, for every item it attributed, which the new
// transcript keeps when it holds the same item. A transcript rebuilt
// from elsewhere has no attribution until [WithReasoningModels] or
// [ContextWithReasoningModels] gives it.
// The pending calls are derived from the new transcript as
// [WithTranscript] derives them, except that a call the agent already
// had pending, the same call under the same ID, keeps its reason, key
// and arguments: a held call stays held. Any other is [PendingUnknown],
// so an approval of it is held to the replay rule as for any call that
// may have run, until [Agent.SetPending] says what a record knows of
// it. The notes held for the calls pending before
// ([PendingCall.Notes]) stay while one of those calls is still pending,
// on the last of them, and are dropped when none is. The notes a failed
// run owed after outputs already in ([RunEnd.Notes]) stay while the
// output of the call each is about is in the new transcript. Whatever
// the old
// transcript was waiting on and the new one does not hold is
// forgotten, and whatever the new one is waiting on must be answered
// through [Agent.Resume]. Queued Steer and FollowUp items are
// kept and go to the next run on the new transcript; a host that does
// not want them there reads them from [Agent.State] first. The call IDs
// the old transcript holds stay reserved, as [Agent.ReserveCallIDs]
// reserves them, since a session that recorded them holds them on the
// branch the agent left.
func (a *Agent) SetTranscript(t Transcript) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return ErrRunning
	}
	for _, item := range a.transcript {
		if call, ok := item.(*openresponses.FunctionCall); ok && call.CallID != "" {
			a.reserve([]string{call.CallID})
		}
	}
	known := a.pending
	a.transcript = append(Transcript(nil), t...)
	a.reasoning = a.reasoning.retain(a.transcript)
	a.persons = a.persons.retain(a.transcript)
	a.pending = pendingCalls(unansweredCalls(a.transcript), PendingUnknown)
	mergePending(a.pending, known)
	// The notes waiting on the calls pending before stay while one of
	// those calls is still pending, on the last of them; those owed
	// after the old transcript's outputs go with it.
	keepNotes(a.pending, known)
	a.notes = keepOwed(a.notes, a.transcript)
	// A report's error is held for the run that answers the calls.
	if len(a.pending) == 0 {
		a.queuedErr = reportError{}
	}
	return nil
}

// SetPending says why the calls the transcript leaves without an output
// are pending, and with what key and arguments they were handed to
// their tools, as [WithPending] does for a new agent: after
// [Agent.SetTranscript] to a branch of a session, with what the
// session package's Pending reads there. Each is matched to a pending
// call by its call ID, with the same name and arguments, and ignored
// when it matches none. It returns
// [ErrRunning] while a run is active.
func (a *Agent) SetPending(pending []PendingCall) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return ErrRunning
	}
	mergePending(a.pending, pending)
	return nil
}

// ReserveCallIDs adds to the call IDs a call the model makes must not
// take, as [WithReservedCallIDs] does for a new agent: after
// [Agent.SetTranscript] to a session's context, with every call ID in
// the session. The IDs reserved earlier stay reserved. It returns
// [ErrRunning] while a run is active.
func (a *Agent) ReserveCallIDs(ids ...string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return ErrRunning
	}
	a.reserve(ids)
	return nil
}

func (a *Agent) reserve(ids []string) {
	for _, id := range ids {
		if a.reserved == nil {
			a.reserved = map[string]bool{}
		}
		a.reserved[id] = true
	}
}

// State is a snapshot of the agent.
type State struct {
	// Transcript is a copy of the slice; items are shared.
	Transcript Transcript
	// Running is true from the run's start until its run_end has been
	// delivered, which is after the run's last drain of the queues: it
	// does not say that a steer will be taken; [Agent.Deliver] does.
	Running bool
	RunID   string
	Turn    int
	// Steering and FollowUps count the queued items; Steered and Queued
	// are the items themselves, copies of the queues, so a host can
	// persist what it accepted and queue it again after a restart.
	Steering  int
	FollowUps int
	Steered   openresponses.Items
	Queued    openresponses.Items
	// Pending lists the calls awaiting outputs, each with why: deferred,
	// cut off by an abort or a failure, or found unanswered in a seeded
	// transcript. Continue refuses until Resume has answered them, and
	// Prompt unless it opens with their outputs.
	Pending []PendingCall
	// Held is true while [Agent.WhileIdle] holds the agent: no run
	// starts and [Agent.Deliver] refuses with [ErrHeld].
	Held bool
	// Notes are the notes the last run owed after outputs already in the
	// transcript and could not append ([RunEnd.Notes]), which the next
	// run appends first.
	Notes []Note
}

// State returns a snapshot.
func (a *Agent) State() State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return State{
		Transcript: append(Transcript(nil), a.transcript...),
		Running:    a.running,
		RunID:      a.runID,
		Turn:       a.turn,
		Steering:   len(a.steer),
		FollowUps:  len(a.followUp),
		Steered:    queuedItems(a.steer),
		Queued:     queuedItems(a.followUp),
		Pending:    append([]PendingCall(nil), a.pending...),
		Held:       a.held,
		Notes:      slices.Clone(a.notes),
	}
}

// WithNotes seeds the notes a run owed and could not append
// ([RunEnd.Notes]), for an agent rebuilt from a record: the next run
// appends them first, each as it arrived, with its Mode and Trigger, and
// they stay while the output of the call each is about ([Note.CallID])
// is in the transcript. A recorder writes them from the run's end, and
// a host restoring the session passes them here beside [WithPending],
// which carries the notes waiting on calls still pending. A note with no
// item is left out.
func WithNotes(notes []Note) Option {
	return func(a *Agent) { a.notes = liveNotes(notes) }
}

// WhileIdle runs fn while no run is active and none can start: a
// prompt, a continue, a resume or a delivery that would start a run is
// refused with [ErrRunning] until fn returns. The check that the agent
// is idle and the hold are one step, as a run's start is, so fn sees no
// run begin between the two. A delivery refused meanwhile queues
// nothing. It returns [ErrRunning] without calling fn
// while a run is active or another WhileIdle holds the agent, and
// otherwise what fn returns. fn may call the agent's setters,
// [Agent.SetTranscript], [Agent.SetPending], [Agent.SetNotes],
// [Agent.SetReasoningModels] and the others, which a run would refuse;
// it must not start a run, which is refused. This is how a host makes a
// change of several steps one operation, such as a rewind that moves a
// record and the agent with it (#220).
func (a *Agent) WhileIdle(fn func() error) error {
	a.mu.Lock()
	if a.running || a.held {
		a.mu.Unlock()
		return ErrRunning
	}
	a.held = true
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.held = false
		a.mu.Unlock()
	}()
	return fn()
}

// SetReasoningModels says which model produced the reasoning items of
// the transcript, as [WithReasoningModels] does for a new agent: after
// [Agent.SetTranscript] to a branch of a session, with what the session
// package's TranscriptModels reads there. What it says is added to what
// the agent knows, item by item. It returns [ErrRunning] while a run is
// active.
func (a *Agent) SetReasoningModels(m ReasoningModels) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return ErrRunning
	}
	a.reasoning = a.reasoning.merged(m)
	return nil
}

// SetNotes replaces the notes the next run appends first, as
// [WithNotes] seeds them: after [Agent.SetTranscript] to a branch of a
// session, with what the record says that branch owed. It returns
// [ErrRunning] while a run is active.
func (a *Agent) SetNotes(notes []Note) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running {
		return ErrRunning
	}
	a.notes = liveNotes(notes)
	return nil
}

// Prompt appends items and runs until idle. It returns when the run_end
// subscribers have returned, with the [RunEnd] that says how the run
// ended: done, stopped, input_required with the pending calls, or
// aborted with the context error on RunEnd.Err. The error is set only
// when the run could not start ([ErrNoPrompt], [ErrRunning],
// [ErrInputRequired], [ErrNotPending], [ErrNoModel]) or ended with
// ReasonError, in which case it is RunEnd.Err and the RunEnd is
// returned alongside. A [Trigger] attached to ctx with
// [ContextWithTrigger] is carried on the run's RunStart.
//
// While calls are pending, a prompt that opens with a
// function_call_output for each of them is accepted: the outputs are
// appended with their item events ahead of the message, so the next
// model call sees the answers and the message together, which is what
// a front wants after an abort when the user's next line is the next
// prompt. A leading output for a call that is not pending returns
// [ErrNotPending]; a prompt that leaves a pending call unanswered
// returns [ErrInputRequired]. Such a prompt carries, per output,
// everything a Resume's [Answer] can: an output built with
// [Answer.Item] puts who decided, why, where it was taken from and
// whether it reports a failure on the run's context, as Resume puts
// its answers' with [ContextWithDeciders], [ContextWithReasons],
// [ContextWithOrigins] and [ContextWithFailures], so a session
// recorder records it as it records a resume's, its output marked
// failed only when the answer says so (#305). A host may attach those
// itself to ctx instead; an output's own mark stands over the
// context's for its call. A plain output says none of it.
func (a *Agent) Prompt(ctx context.Context, items ...openresponses.Item) (*RunEnd, error) {
	if len(items) == 0 {
		return nil, ErrNoPrompt
	}
	return a.run(withAnswerMarks(ctx, items), items, nil, nil, false, false)
}

// withAnswerMarks puts what the leading outputs of a prompt built with
// [Answer.Item] say of themselves on the run's context, as
// [Agent.Resume] puts its answers', added to what ctx already holds:
// an output's own mark stands over the context's for its call.
func withAnswerMarks(ctx context.Context, items openresponses.Items) context.Context {
	var deciders, reasons, origins map[string]string
	var failures map[string]bool
	for _, item := range items {
		m, _ := item.(markedItem)
		base, _ := Unhide(item)
		out, ok := base.(*openresponses.FunctionCallOutput)
		if !ok {
			break
		}
		if m.answer == nil {
			continue
		}
		if deciders == nil {
			deciders, reasons, origins = contextMap(ctx, decidersKey{}), contextMap(ctx, reasonsKey{}), contextMap(ctx, originsKey{})
			failures, _ = ctx.Value(failuresKey{}).(map[string]bool)
			failures = maps.Clone(failures)
			if failures == nil {
				failures = map[string]bool{}
			}
		}
		setOrClear(deciders, out.CallID, m.answer.by)
		setOrClear(reasons, out.CallID, m.answer.reason)
		setOrClear(origins, out.CallID, m.answer.origin)
		if m.answer.failed {
			failures[out.CallID] = true
		} else {
			delete(failures, out.CallID)
		}
	}
	if deciders == nil {
		return ctx
	}
	ctx = ContextWithOrigins(ContextWithReasons(ContextWithDeciders(ctx, deciders), reasons), origins)
	return ContextWithFailures(ctx, failures)
}

// contextMap returns a copy of the map ctx holds under key, never nil.
func contextMap(ctx context.Context, key any) map[string]string {
	m, _ := ctx.Value(key).(map[string]string)
	if m = maps.Clone(m); m == nil {
		m = map[string]string{}
	}
	return m
}

// setOrClear sets m[k] to v, or deletes it when v is empty.
func setOrClear(m map[string]string, k, v string) {
	if v == "" {
		delete(m, k)
		return
	}
	m[k] = v
}

// Continue runs from the transcript as it stands with the steered
// items queued, which the run's first turn takes before its model
// call, and returns as [Agent.Prompt] does. The two together must
// satisfy [CanContinue], so a delivery a host handed back with
// [Agent.Redeliver] starts the run that takes it although the
// transcript ends with the model's answer.
func (a *Agent) Continue(ctx context.Context) (*RunEnd, error) {
	a.mu.Lock()
	pending := len(a.pending) > 0
	ok := CanContinue(append(append(Transcript(nil), a.transcript...), unhideAll(queuedItems(a.steer))...))
	a.mu.Unlock()
	if pending {
		return nil, ErrInputRequired
	}
	if !ok {
		return nil, ErrCannotContinue
	}
	return a.run(ctx, nil, nil, nil, false, false)
}

// Answer resolves one pending call for [Agent.Resume]: an output the
// caller produced, or an approval that runs the call inside the loop.
// Build one with [Output], [Approve], [ApproveWith], [Refuse] or
// [OutcomeUnknown], attach what the user said with [Answer.WithNote]
// and who said it with [Answer.WithBy].
type Answer struct {
	// CallID names the pending call.
	CallID string
	// Output, when set, answers the call without running it: a refusal
	// as text, or the result of a call the caller ran itself.
	Output *openresponses.FunctionCallOutput
	// Args, for an approval, replaces the arguments the tool receives,
	// as ToolDecision.Args does. nil keeps the call's own.
	Args json.RawMessage
	// Note is what the answerer said when answering, in its own voice:
	// a user message for an answer By "human" or by nobody, which is
	// read as a person's, and a developer message for an answer By
	// anyone else, a policy or another model, whose words are not the
	// user's. It is appended after every output of the Resume, those of
	// the answers and of the approved calls alike, so the model reads
	// the results and the note together, in that order, in the same
	// turn, and nothing comes between the calls and their outputs. It
	// is what was said at answer time: a policy's note on a call it held
	// is the holding decision's Note, which the loop says itself when an
	// approval releases the call, and does not belong here. An
	// approval's note on a call that then never reaches its tool, cut or
	// deferred again, is kept with the call until it runs or is refused;
	// the same note on the answer that approves it again is said once.
	Note string
	// Terminate ends the run with ReasonStopped and StopRefused once
	// every answer is in, without calling the model, for a refusal that
	// should end the turn so the user can say what to do instead. The
	// outputs are still appended, so the transcript stays a valid input.
	Terminate bool
	// By names who decided this answer, for the record: the session
	// format knows "human" for a person at a prompt, "policy" for a
	// rule that answered on its own and "agent" for another model. It
	// rides on the ToolDecision the loop synthesises for an approval,
	// and a session recorder writes it on the decision for an answer of
	// either kind. There is no default: a policy engine answers through
	// Resume as often as a person does, so an answer that names nobody
	// is recorded as an anonymous decision rather than guessed at.
	By string
	// Reason says why the call was answered so. For an approval it
	// rides on the ToolDecision as By does, and a session recorder
	// writes it on the proceed decision. An approval of a call that may
	// have run that gives none carries the rule that let it run again:
	// [RunAgainSafeReason], [RunAgainKeyedReason] or [RunAgainReason]. For an output answering a call
	// that may have run, it rides on the run's context with
	// [ContextWithReasons], and a session recorder writes it on the
	// answer decision before the output: "not run again: replay
	// unknown", say. An output for a call that did not run is its own
	// reason, since it is what the model sees, and this is not recorded.
	Reason string
	// Origin, for an output taken from a record rather than produced
	// now, names where it was taken from, in the terms of the library
	// that read it: agentturn/session names the entry of the output the
	// answer repeats, on a branch a rebase left or in the session this
	// one forks. The loop carries it unread, on the run's context with
	// [ContextWithOrigins] as it carries Reason, so a session recorder
	// can tie the output it writes to the one it repeats and to the
	// child session that produced it. Empty for any other answer.
	Origin string
	// Failed, for an output, says the output reports the call failed:
	// the call was given up, as one cut off whose outcome is unknown,
	// or the caller ran it and it failed. [OutcomeUnknown] sets it. The
	// loop carries it unread, on the run's context with
	// [ContextWithFailures], so a session recorder marks the output's
	// entry failed. A refusal is not a failure and does not set it.
	Failed bool
	// IdempotencyKey, for an approval, is the key the tool receives in
	// place of the one the loop would give it: the pending call's, for
	// a call that may have run, and a new one otherwise. A key names one
	// operation, so a key other than that of the dispatch the approval
	// repeats makes the call a new operation: for a keyed call that may
	// have run, Resume takes one only with new arguments, or with
	// [Answer.WithRunAgain]. A host that resumes after a restart and
	// wants the operation repeated leaves it empty, or sets the key of
	// that dispatch, which a session recorder wrote on it.
	IdempotencyKey string
	// RunAgain, for an approval, says the host accepts running a call
	// that may have run although its tool does not say that is safe.
	// It is the only way past the replay rule [Agent.Resume] applies,
	// and the proceed is recorded with [RunAgainReason] when the
	// answer gives no reason of its own.
	RunAgain bool
}

// The reasons an approval of a call that may have run carries when it
// gives none, naming the rule that let it run again.
const (
	// RunAgainReason is the reason of an approval built with
	// [Answer.WithRunAgain].
	RunAgainReason = "run again: accepted by the caller"
	// RunAgainSafeReason is the reason of an approval whose tool says
	// replay is safe.
	RunAgainSafeReason = "run again: safe"
	// RunAgainKeyedReason is the reason of an approval whose tool says
	// replay is keyed, run under the key of the dispatch it repeats or
	// with new arguments under a new one.
	RunAgainKeyedReason = "run again: keyed"
)

// Output answers a pending call with out.
func Output(out *openresponses.FunctionCallOutput) Answer {
	if out == nil {
		return Answer{}
	}
	return Answer{CallID: out.CallID, Output: out}
}

// Refuse answers a pending call with out and ends the run instead of
// calling the model: [Output] with Terminate set.
func Refuse(out *openresponses.FunctionCallOutput) Answer {
	a := Output(out)
	a.Terminate = true
	return a
}

// OutcomeUnknownReason is the reason an answer built with
// [OutcomeUnknown] carries until [Answer.WithReason] gives another.
const OutcomeUnknownReason = "not run again: outcome unknown"

// errOutcomeUnknown is what a call that may have run and must not run
// again is answered with: the output of [OutcomeUnknown], and the error
// a nested call matched to one is given.
var errOutcomeUnknown = errors.New("outcome unknown: the call was cut off after it was handed to its tool, and it may or may not have taken effect; check before calling it again")

// OutcomeUnknown answers a pending call that may have run and must not
// run again with the error agenttool's replay rule asks for, so the
// model sees that the call may or may not have taken effect and can
// check before it asks again. It carries [OutcomeUnknownReason].
func OutcomeUnknown(callID string) Answer {
	res := agenttool.ErrorResult(errOutcomeUnknown)
	out := &openresponses.FunctionCallOutput{CallID: callID, Output: res.Output}
	if res.IsError {
		out = openresponses.MarkError(out)
	}
	a := Output(out)
	a.Reason = OutcomeUnknownReason
	a.Failed = true
	return a
}

// Approve runs the pending call with the arguments it is pending with,
// [PendingCall.Args], which a decision that held it, an approval that
// did not reach its tool or a hand-off it may have run in gave it, else
// those the model gave.
func Approve(callID string) Answer { return Answer{CallID: callID} }

// ApproveWith runs the pending call with args in place of the model's
// and of any [PendingCall.Args]. Say who decided with [Answer.WithBy]:
// a record takes arguments given by nobody for the policy's, and where
// the process dies before the tool has the call they are not kept.
func ApproveWith(callID string, args json.RawMessage) Answer {
	return Answer{CallID: callID, Args: args}
}

// WithNote returns the answer with note attached.
func (a Answer) WithNote(note string) Answer {
	a.Note = note
	return a
}

// WithBy returns the answer with by attached: who decided it, in the
// session format's terms ("human", "policy", "agent").
func (a Answer) WithBy(by string) Answer {
	a.By = by
	return a
}

// WithReason returns the answer with reason attached: why an approval
// runs the call, or why an output answers a call that may have run
// without running it again.
func (a Answer) WithReason(reason string) Answer {
	a.Reason = reason
	return a
}

// WithOrigin returns the output answer with origin attached: where the
// output was taken from, in the terms of the library that read it,
// for an output a record held rather than one produced now.
func (a Answer) WithOrigin(origin string) Answer {
	a.Origin = origin
	return a
}

// WithFailed returns the output answer marked as reporting that the
// call failed: see [Answer.Failed].
func (a Answer) WithFailed() Answer {
	a.Failed = true
	return a
}

// WithIdempotencyKey returns the approval with key as the key its tool
// receives.
func (a Answer) WithIdempotencyKey(key string) Answer {
	a.IdempotencyKey = key
	return a
}

// WithRunAgain returns the approval with [Answer.RunAgain] set: the
// call runs even if it may have run and its tool does not say it can
// run again, whatever its side effect.
func (a Answer) WithRunAgain() Answer {
	a.RunAgain = true
	return a
}

// Item returns the output answer as an item for [Agent.Prompt], marked
// with what the answer says of it: who decided ([Answer.By]), why
// ([Answer.Reason]), where it was taken from ([Answer.Origin]) and
// whether it reports a failure ([Answer.Failed]). A prompt that opens
// with outputs for the pending calls is a resume, and one opening with
// such items carries what a Resume of the same answers would, so a
// session recorder records them as it records a resume's (#305). The
// loop strips the mark as it appends the output, as it strips
// [Hidden]'s; [Unhide] strips it too. The answer's Note and Terminate
// are not carried: a prompt says what follows the outputs itself. An
// approval has no output and returns nil.
func (a Answer) Item() openresponses.Item {
	if a.Output == nil {
		return nil
	}
	if a.By == "" && a.Reason == "" && a.Origin == "" && !a.Failed {
		return a.Output
	}
	return markedItem{item: a.Output, answer: &answerMarks{by: a.By, reason: a.Reason, origin: a.Origin, failed: a.Failed}}
}

// Resume answers the calls the last run left pending and continues,
// whether they were deferred to the caller or cut off by an abort or a
// failure. Every pending call must have exactly one answer, and no
// answer may name a call that is not pending. An answer is an output
// or an approval: a caller that refuses a call answers it with the
// refusal as text, which the model then sees; a caller that approves a
// deferred call lets the loop run it. [Answer.By] says who decided,
// for the record.
//
// An approved call runs with the idempotency key the answer carries,
// else that of the dispatch it repeats, the last time it was handed to
// its tool, else a new one, and with the arguments the answer carries,
// else the ones that dispatch ran with, else its own. A call that may
// already have run, pending as [PendingAborted], as [PendingUnknown]
// since the loop cannot say, or held after its dispatch
// ([PendingCall.MayHaveRun]), is ambiguous, and Resume applies
// agenttool's rule for running it again: it approves the call when
// its tool's replay for the arguments it would run with is safe, or
// keyed and either run with the arguments and under the key of the
// dispatch it repeats, which must be known, or with new arguments
// under a key the answer chose, a new operation; otherwise it returns
// [ErrAmbiguousCall] and runs nothing. [Answer.WithRunAgain] is the
// only way past it. An approval that passes the rule without a reason
// of its own carries the rule's, [RunAgainSafeReason] or
// [RunAgainKeyedReason], which a session recorder writes on the
// proceed it records for the call. An
// agent seeded with [WithPending] from a record knows which calls
// never started, and those are not checked, and which were answered
// or refused without running: those take an output, and an approval
// of one returns [ErrCallAnswered].
//
// The outputs are appended with their item events first. The approved
// calls then run as one batch as the loop runs any batch, with
// BeforeToolCall skipped for a call the approval decides, one held or
// one that may have run. A call pending as [PendingUndispatched] was
// decided by nothing, so its approval is put to BeforeToolCall, with
// the approved batch as the batch: a Block or a Defer applies as it
// would in a run, and a call it defers leaves the run ending with
// [ReasonInputRequired] once the batch is in. tool_start, tool_update
// and tool_end are emitted with Turn 0, Sequential and
// MaxParallelTools apply, AfterToolCall runs, and the outputs are
// appended in the calls' transcript order. Only then come the notes,
// so nothing splits the calls from their outputs: those a run left
// waiting on the calls this Resume answers, then the answers' notes in
// the order given, each in its answerer's voice ([Answer.Note]), then
// the approved calls' notes: the approval's, then the note of the
// decision that held the call, which the loop says itself as a
// developer message, or the one BeforeToolCall gives a call it decides
// now; with nothing approved they follow the answers' outputs. A call
// the batch defers keeps them waiting for the run that answers it, and
// a note equal to one already held for the same call is said once
// ([Note.CallID]). Anything
// steered in meanwhile follows. A batch whose results set
// Terminate ends the run with ReasonStopped without calling the model,
// and so does any answer built with [Refuse]. Otherwise the model is
// called and the run returns as [Agent.Prompt] does. With nothing
// pending, Resume returns [ErrNotPending]. [Config.BeforeRelease], when
// set, reads the answers before any of this and says which hold.
func (a *Agent) Resume(ctx context.Context, answers ...Answer) (next *RunEnd, err error) {
	a.mu.Lock()
	pending := append([]PendingCall(nil), a.pending...)
	cfg, runID := a.cfg, a.runID
	a.mu.Unlock()
	if len(pending) == 0 {
		return nil, fmt.Errorf("%w: nothing is pending", ErrNotPending)
	}
	if cfg.BeforeRelease != nil {
		var settled func(*RunEnd)
		if answers, settled, err = cfg.release(ctx, runID, pending, answers); err != nil {
			return nil, err
		}
		if settled != nil {
			defer func() { settled(next) }()
		}
	}
	byID := make(map[string]PendingCall, len(pending))
	for _, p := range pending {
		byID[p.Call.CallID] = p
	}
	var outputs openresponses.Items
	var notes []answerNote
	var approved []approval
	deciders, reasons, origins := map[string]string{}, map[string]string{}, map[string]string{}
	failures := map[string]bool{}
	terminate := false
	for _, ans := range answers {
		p, ok := byID[ans.CallID]
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrNotPending, ans.CallID)
		}
		delete(byID, ans.CallID)
		terminate = terminate || ans.Terminate
		if ans.By != "" {
			deciders[ans.CallID] = ans.By
		}
		if ans.Output != nil {
			outputs = append(outputs, ans.Output)
			if ans.Reason != "" {
				reasons[ans.CallID] = ans.Reason
			}
			if ans.Origin != "" {
				origins[ans.CallID] = ans.Origin
			}
			if ans.Failed {
				failures[ans.CallID] = true
			}
			if ans.Note != "" {
				notes = append(notes, answerNote{callID: ans.CallID, item: answerNoteItem(ans.Note, ans.By)})
			}
			continue
		}
		if p.Reason == PendingAnswered || p.Reason == PendingRejected || p.Reason == PendingReturned {
			return nil, fmt.Errorf("%w: %q", ErrCallAnswered, ans.CallID)
		}
		key := ans.IdempotencyKey
		if key == "" {
			key = p.IdempotencyKey
		}
		// A call run again runs as it was handed over, with the
		// arguments a decision gave it, unless the answer says
		// otherwise.
		args := ans.Args
		if args == nil {
			args = p.Args
		}
		reason := ans.Reason
		if p.MayHaveRun() {
			rule := RunAgainReason
			if !ans.RunAgain {
				var err error
				if rule, err = mayRunAgain(ctx, cfg, p, args, key); err != nil {
					return nil, err
				}
			}
			if reason == "" {
				reason = rule
			}
		}
		held := ""
		if p.Reason == PendingDeferred && p.Decision != nil {
			held = p.Decision.Note
		}
		approved = append(approved, approval{call: p.Call, args: args, note: ans.Note, held: held, by: ans.By, reason: reason, key: key, decide: p.Reason == PendingUndispatched, nested: p.Nested})
	}
	if len(byID) > 0 {
		return nil, fmt.Errorf("%w: %d pending call(s) unanswered", ErrNotPending, len(byID))
	}
	// An output the caller wrote raises no tool_start, so the decider
	// of an answer of that kind, its reason, where its output was
	// taken from and whether it reports a failure ride on the run's
	// context, where a recorder writing the decision and the output for
	// it finds them.
	ctx = ContextWithOrigins(ContextWithReasons(ContextWithDeciders(ctx, deciders), reasons), origins)
	ctx = ContextWithFailures(ctx, failures)
	a.mu.Lock()
	if !a.running && !a.held && (a.runID != runID || !samePending(a.pending, pending)) {
		// The answers are about the calls as read above. Another Resume may
		// have run them since, and would run them twice.
		a.mu.Unlock()
		return nil, fmt.Errorf("%w: the calls were answered or changed meanwhile", ErrNotPending)
	}
	run, err := a.startUnlock(ctx, outputs, notes, approved, true, terminate)
	if err != nil {
		return nil, err
	}
	return run()
}

// samePending reports whether a and b are the same calls, waiting for the same
// reason, neither handed to its tool between the two.
func samePending(a, b []PendingCall) bool {
	return slices.EqualFunc(a, b, func(p, q PendingCall) bool {
		return p.Call == q.Call && p.Reason == q.Reason && p.Dispatched == q.Dispatched && p.IdempotencyKey == q.IdempotencyKey
	})
}

// release puts answers to BeforeRelease, with the pending calls of the run
// runID, each with its tool. An answer Resume would refuse, one for a call
// that is not pending or a second for one, is refused before.
func (c Config) release(ctx context.Context, runID string, pending []PendingCall, answers []Answer) ([]Answer, func(*RunEnd), error) {
	open := make(map[string]bool, len(pending))
	tools := c.tools(ctx)
	pending = slices.Clone(pending)
	for i, p := range pending {
		open[p.Call.CallID] = true
		if p.Tool == nil {
			pending[i].Tool, _ = tools.Lookup(p.Call.Name)
		}
	}
	for _, ans := range answers {
		if !open[ans.CallID] {
			return nil, nil, fmt.Errorf("%w: %q", ErrNotPending, ans.CallID)
		}
		delete(open, ans.CallID)
	}
	answers, settled, err := c.BeforeRelease(ctx, &RunEnd{RunID: runID, Reason: ReasonInputRequired, Pending: pending}, slices.Clone(answers))
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrNotReleased, err)
	}
	return answers, settled, nil
}

// mayRunAgain applies agenttool's rule for running a call again to an
// approval of p, which may have run, and returns the reason it passed:
// its tool's replay for args, the arguments it would run with, asked
// under key, the key it would run under, must be safe, or keyed. A
// keyed call may run again only under the key of the dispatch it
// repeats, which must be known: another key is another operation, and
// the one that may have happened is not deduplicated. It may run with
// other arguments than that dispatch ran with only under another key,
// since those arguments are another operation too. A call no tool has
// the name of runs nothing, and the loop refuses it.
func mayRunAgain(ctx context.Context, cfg Config, p PendingCall, args json.RawMessage, key string) (string, error) {
	call := p.Call
	tool, ok := cfg.tools(ctx).Lookup(call.Name)
	if !ok {
		return "", nil
	}
	return runAgain(ctx, tool, call.CallID, orEmpty(args, call.Arguments), key, orEmpty(p.Args, call.Arguments), p.IdempotencyKey)
}

// runAgain is agenttool's rule for running a call that may have run
// again: tool's replay for args, asked under the call callID and key,
// the key it would run under, given prior and priorKey, the arguments
// and the key of the hand-off it repeats.
func runAgain(ctx context.Context, tool agenttool.Tool, callID string, args json.RawMessage, key string, prior json.RawMessage, priorKey string) (string, error) {
	ctx = agenttool.WithCall(ctx, agenttool.Call{ID: callID, Args: args, IdempotencyKey: key})
	switch agenttool.ReplayOf(ctx, tool, args) {
	case agenttool.ReplaySafe:
		return RunAgainSafeReason, nil
	case agenttool.ReplayKeyed:
		same := sameArgs(args, prior)
		switch {
		case key == "":
			return "", fmt.Errorf("%w: %q is keyed and the key of the dispatch it repeats is not known", ErrAmbiguousCall, callID)
		case same && priorKey == "":
			return "", fmt.Errorf("%w: %q is keyed and the key of the dispatch it repeats is not known, so another key would run it as a new operation", ErrAmbiguousCall, callID)
		case same && key != priorKey:
			return "", fmt.Errorf("%w: %q is keyed and would run again under another key than the dispatch it repeats, as a new operation", ErrAmbiguousCall, callID)
		case !same && key == priorKey:
			return "", fmt.Errorf("%w: %q is keyed and would run again with other arguments under the key of the dispatch it repeats", ErrAmbiguousCall, callID)
		}
		return RunAgainKeyedReason, nil
	}
	return "", fmt.Errorf("%w: %q", ErrAmbiguousCall, callID)
}

// orEmpty is args, else the call's own arguments, an empty object
// standing in for none.
func orEmpty(args json.RawMessage, own string) json.RawMessage {
	if args == nil {
		args = json.RawMessage(own)
	}
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	return args
}

// sameArgs reports whether two argument objects are the same JSON
// value, whatever their spelling.
func sameArgs(a, b json.RawMessage) bool {
	x, errX := decodeNumbers(a)
	y, errY := decodeNumbers(b)
	if errX != nil || errY != nil {
		return bytes.Equal(a, b)
	}
	return reflect.DeepEqual(x, y)
}

// decodeNumbers decodes raw keeping numbers as written, so two integers
// past float64's precision are not taken for the same one.
func decodeNumbers(raw json.RawMessage) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	err := d.Decode(&v)
	return v, err
}

// answersPending checks the outputs that open a prompt against the
// pending calls: every pending call must be answered exactly once by a
// leading function_call_output, and no leading output may name a call
// that is not pending.
func answersPending(pending []PendingCall, prompts openresponses.Items) error {
	want := make(map[string]bool, len(pending))
	for _, p := range pending {
		want[p.Call.CallID] = true
	}
	for _, item := range unhideAll(prompts) {
		out, ok := item.(*openresponses.FunctionCallOutput)
		if !ok {
			break
		}
		if !want[out.CallID] {
			return fmt.Errorf("%w: %q", ErrNotPending, out.CallID)
		}
		delete(want, out.CallID)
	}
	if len(want) > 0 {
		return fmt.Errorf("%w: %d pending call(s) unanswered", ErrInputRequired, len(want))
	}
	return nil
}

func (a *Agent) run(ctx context.Context, prompts openresponses.Items, notes []answerNote, approved []approval, resuming, terminate bool) (*RunEnd, error) {
	a.mu.Lock()
	run, err := a.startUnlock(ctx, prompts, notes, approved, resuming, terminate)
	if err != nil {
		return nil, err
	}
	return run()
}

// startUnlock calls start, with a.mu held by the caller, and releases
// it however start returns: a panic there, from a tool the
// configuration holds, leaves the agent usable by a caller that
// recovers it.
func (a *Agent) startUnlock(ctx context.Context, prompts openresponses.Items, notes []answerNote, approved []approval, resuming, terminate bool) (func() (*RunEnd, error), error) {
	defer a.mu.Unlock()
	return a.start(ctx, prompts, notes, approved, resuming, terminate)
}

// start begins a run with a.mu held, so the check that the agent is
// idle and the mark that it is running are one step, and returns the
// function that drives the run once the lock is released.
func (a *Agent) start(ctx context.Context, prompts openresponses.Items, notes []answerNote, approved []approval, resuming, terminate bool) (func() (*RunEnd, error), error) {
	if err := a.cfg.validate(); err != nil {
		return nil, err
	}
	if a.running || a.held {
		return nil, ErrRunning
	}
	if err := TriggerFromContext(ctx).Validate(); err != nil {
		return nil, err
	}
	if len(a.pending) > 0 && !resuming {
		// A prompt that opens with the outputs of every pending call
		// answers them on the way to the next message.
		if err := answersPending(a.pending, prompts); err != nil {
			return nil, err
		}
	}
	prior := a.pending
	a.pending = nil
	// The notes an earlier run left waiting on the calls this run
	// answers go first; the Resume's own join them once its outputs
	// are in.
	held := a.notes
	a.notes = nil
	for _, p := range prior {
		held = append(held, p.Notes...)
	}
	// The context a tool's background work derives from: the prompt's
	// values, cancelled by an abort of this run or by the prompt's own
	// cancellation, and not by the run ending.
	runCtx, runCancel := linkRunContext(ctx)
	ctx, cancel := context.WithCancelCause(ctx)
	a.eventStarter = nil
	if a.inbox != nil {
		trig := TriggerFromContext(ctx)
		// A run something else starts takes what the loop guard held
		// of every other producer (agenttool RFC 0002, Part II).
		a.inbox.release(a, trig)
		if trig.Kind == TriggerHuman || trig.IsZero() {
			// A run a person starts lifts every producer's abort hold.
			a.inbox.clearAbortHolds()
		}
	}
	a.running = true
	a.hostFirst = false
	a.lastCtx = context.WithoutCancel(ctx)
	a.closing = false
	// The run's ID is known from here, so an item queued before its
	// run_start names it rather than the run before.
	a.runID = openresponses.NewID("run")
	a.cancel = cancel
	a.runCancel = runCancel
	a.turn = 0
	a.idle = make(chan struct{})
	transcript := append(Transcript(nil), a.transcript...)
	cfg := a.cfg
	runID := a.runID
	// Subscribers get the values of ctx but never its cancellation:
	// an abort cuts the model and the tools, and what they leave
	// behind still has to be written.
	subCtx := context.WithoutCancel(context.WithValue(ctx, inRunKey{a}, runID))
	a.events = subCtx

	return func() (*RunEnd, error) {
		ctx := context.WithValue(ctx, inRunKey{a}, runID)
		r := &runner{
			cfg:            cfg,
			transcript:     transcript,
			send:           func(ev Event) error { return a.deliver(subCtx, ev) },
			steer:          a.drainSteer,
			followUp:       a.drainFollowUp,
			parked:         a.drainParked,
			last:           a.drainLast,
			inputsRecorded: a.saveCursors,
			inputsDropped:  a.dropSaves,
			closing:        a.close,
			steered:        a.steerSignal,
			runCtx:         runCtx,
			prior:          prior,
			reserved:       a.reserved,
			reasoning:      a.reasoning.merged(reasoningFromContext(ctx)),
			persons:        a.persons.merged(personsFromContext(ctx)),
			quarantine:     inheritQuarantine(ctx, a.quarantine),
			eventOrigins:   &a.eventOrigins,
			runID:          runID,
			resuming:       resuming,
			notes:          held,
			resumeNotes:    notes,
		}
		if cfg.Tasks {
			r.tasks = a.taskState()
		}
		if cfg.Events || cfg.Consent != nil {
			r.agent = a
		}
		end := r.run(ctx, prompts, approved, terminate)
		// An abort is an Abort or the run's context cancelled while the
		// run is still going, read before the cancel below; the context
		// cancelled once the run has ended is no abort.
		aborted := end.Reason == ReasonAborted || ctx.Err() != nil
		if r.tasks != nil {
			r.tasks.runEnded(runID, aborted, cfg.KeepTasksOnAbort)
		}
		cancel(nil)

		a.mu.Lock()
		if p := a.eventStarter; p != nil {
			if aborted {
				// The person stopped the work the producer's events
				// started: its next event would undo the abort.
				p.abortHeld = true
			}
			a.eventStarter = nil
		}
		a.reasoning = r.reasoning.retain(a.transcript)
		a.persons = r.persons.retain(a.transcript)
		a.running = false
		a.closing = false
		a.cancel, a.runCancel = nil, nil
		close(a.idle)
		a.signal()
		// A consented task's or source's events queued as the run passed
		// its last drain, which no run would otherwise take; a call's own
		// inbox's never kick one.
		kick := func() {}
		if a.inbox != nil && a.inbox.kickable(a) {
			kick = a.kickOnce()
		}
		a.mu.Unlock()
		kick()
		// What was accepted as the run ended, past its last report, is
		// reported now if the agent waits on calls.
		a.reportQueued()

		if end.Reason == ReasonError {
			return end, end.Err
		}
		return end, nil
	}, nil
}

// deliver calls every subscriber for one event, one event at a time.
// Delivery is the barrier: the run's events and the events a nested
// call raises from a tool's goroutine pass through it, so a subscriber
// is never entered from two goroutines at once. The items [Agent.Steer]
// and [Agent.FollowUp] accepted since the last event are reported
// first, so an item is always announced before anything it produces.
//
// Outside a run a question delivers, asked by a call that outlived its
// run or sent to a new subscriber, and the queued reports of an agent
// waiting on calls ([Agent.queuedOwed]), none from a subscriber, so a
// subscriber never waits on a barrier it is itself holding: steering
// from inside an event queues the item and returns.
func (a *Agent) deliver(ctx context.Context, ev Event) (err error) {
	a.emitMu.Lock()
	defer func() {
		if ferr := a.unlockEmit(); err == nil {
			err = ferr
		}
	}()
	a.mu.Lock()
	var held reportError
	// An error of a report is a run's to tell: a question asked between
	// runs leaves it.
	running := a.running
	if running {
		held, a.queuedErr = a.queuedErr, reportError{}
	}
	a.mu.Unlock()
	_, last := ev.(*RunEnd)
	if held.err != nil && !last {
		// A queued report made outside the run's events failed: the
		// run ends before this event, as for a report ahead of it.
		return held.err
	}
	ahead := a.drainQueued(ctx)
	if ahead.err != nil && !last {
		// A run ends on it. With none to end, the next is told.
		if !running {
			a.holdReport(ahead)
		}
		return ahead.err
	}
	// run_end is delivered whatever failed ahead of it, and what no run
	// ended on is held for the one that answers the calls.
	var behind reportError
	if last {
		defer func() {
			a.holdReport(held)
			a.holdReport(ahead)
			a.holdReport(behind)
		}()
	}
	if err := a.dispatch(ctx, ev); err != nil {
		return err
	}
	if err := a.flushQuarantine(ctx); err != nil {
		return err
	}
	if last {
		// Nothing follows the run's end, so what a subscriber accepted
		// while it was being delivered is reported now rather than
		// waiting for a run that may never come.
		behind = a.drainQueued(ctx)
		return behind.err
	}
	return nil
}

// reportError is the error a subscriber returned for a queued report,
// and its subscription. The zero value is none.
type reportError struct {
	err error
	sub int
}

// holdReport keeps e for the next event of a run to return, when there is
// a run to tell: one in flight, or the one that answers the calls
// pending. The first held stays, and none is kept for a subscriber that
// has gone.
func (a *Agent) holdReport(e reportError) {
	a.mu.Lock()
	defer a.mu.Unlock()
	toTell := a.running && !a.runEnded || len(a.pending) > 0
	if e.err == nil || a.queuedErr.err != nil || !toTell {
		return
	}
	if slices.ContainsFunc(a.subs, func(s subscription) bool { return s.id == e.sub }) {
		a.queuedErr = e
	}
}

// drainQueued reports the items accepted since the last event, in the
// order they were accepted, and returns the first error. It is one pass:
// an item a subscriber accepts while these are being delivered waits for
// the next event, which is what keeps a subscriber that steers on every
// queued event from spinning here. A report stays in a.queued until it is
// made, so an item dropped before its turn is not reported. An error in a
// run ends the pass, and the rest stay owed: the run ends on it and
// reports them. With no run to end the rest are reported now. The report
// that failed is not made again, since another subscriber may have had
// it.
func (a *Agent) drainQueued(ctx context.Context) (first reportError) {
	a.mu.Lock()
	batch := slices.Clone(a.queued)
	// Counts the accepts from here on: what a break in a run leaves is
	// reported by the first pass of the barrier's release all the same.
	a.queuedOutside = 0
	a.mu.Unlock()
	for _, report := range batch {
		a.mu.Lock()
		// One that is no longer the next was dropped meanwhile.
		next := len(a.queued) > 0 && a.queued[0] == report
		if next {
			a.queued = a.queued[1:]
		}
		a.mu.Unlock()
		if !next {
			continue
		}
		err := a.dispatch(ctx, report)
		if err == nil {
			a.reported(report.Item)
			continue
		}
		a.mu.Lock()
		if first.err == nil {
			first = reportError{err, a.failed}
		}
		inRun := a.running && !a.runEnded
		a.mu.Unlock()
		if inRun {
			break
		}
	}
	return first
}

// recordsItems reports whether anything could put an item on a record: a
// subscriber, or the host's RedeliverLate. With neither, nothing is to be
// waited for.
func (a *Agent) recordsItems() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.subs) > 0 || a.cfg.RedeliverLate != nil
}

// whenReported has fn called, once, when the queued report of item has
// reached every subscriber and none failed: a recorder among them has the
// item from then on. fn is never called for an item dropped first, one whose
// report a subscriber failed, or one that no run or pending call comes to
// report. Call it before queueing item.
func (a *Agent) whenReported(item openresponses.Item, fn func()) {
	base, _, _ := marks(item)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.onReport == nil {
		a.onReport = map[openresponses.Item]func(){}
	}
	a.onReport[base] = fn
}

// reported calls what waits on the queued report of item.
func (a *Agent) reported(item openresponses.Item) {
	a.mu.Lock()
	fn := a.onReport[item]
	delete(a.onReport, item)
	a.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// reportQueued reports the items accepted since the last event, when
// they are owed outside a run's events ([Agent.queuedOwed]) and no event
// is being delivered: a quiet tool raises none, and a host showing what
// it accepted would otherwise show a steer typed while the tool runs
// only once it ends (#302), and an agent waiting on an approval none
// until it is answered. A delivery under way reports them as it lets the
// barrier go ([Agent.unlockEmit]), and a subscriber's own accept is
// always reported so, since its delivery holds the barrier. Called with
// neither a.mu nor a.emitMu held.
//
// The caller takes the barrier only when it is free, which a
// subscriber's never is, and hands it to a goroutine that reports: the
// accept returns at once, and no subscriber runs on the caller's
// goroutine, under whatever locks it holds.
func (a *Agent) reportQueued() {
	a.mu.Lock()
	owed := a.queuedOwed()
	a.mu.Unlock()
	if !owed || !a.emitMu.TryLock() {
		return
	}
	go func() {
		a.flushQueued()
		_ = a.unlockEmit()
	}()
}

// flushQueued is one pass of drainQueued outside a run's events, under
// the run's context, or with no run in flight the context of an event
// that belongs to none. A subscriber's error is kept for the run's next
// event, the next run's first when none is in flight. The caller holds
// a.emitMu.
func (a *Agent) flushQueued() {
	a.mu.Lock()
	ctx, running, owed := a.events, a.running, a.queuedOwed()
	a.mu.Unlock()
	if !owed {
		return
	}
	if !running {
		ctx = a.eventContext()
	}
	a.holdReport(a.drainQueued(ctx))
}

// queuedOwed reports, with a.mu held, whether there are accepts to
// report outside a run's events. A run in flight has them until its
// run_end is delivered, whose own delivery reports what is left. An idle
// agent waiting on pending calls has them while it has a subscriber to
// tell: no run takes them before the calls are answered, and a host that
// records must not hold them in memory until then. An idle agent with
// nothing pending keeps them for the next run's start. A run has none
// owed once a report of it failed, which its next event answers.
func (a *Agent) queuedOwed() bool {
	inRun := a.running && !a.runEnded && a.events != nil && a.queuedErr.err == nil
	waiting := !a.running && len(a.pending) > 0 && len(a.subs) > 0
	return (inRun || waiting) && len(a.queued) > 0
}

// dispatch updates state from the event and calls every subscriber in
// registration order.
func (a *Agent) dispatch(ctx context.Context, ev Event) error {
	a.mu.Lock()
	switch e := ev.(type) {
	case *RunStart:
		a.runID = e.RunID
		a.runEnded = false
	case *TurnStart:
		a.turn = e.Turn
	case *ItemEnd:
		a.transcript = append(a.transcript, e.Item)
	case *RunEnd:
		a.pending = e.Pending
		a.notes = e.Notes
		a.lastEnd = e
		if a.inbox != nil {
			a.inbox.runEnded(e.RunID)
		}
		// Taken under a.mu with the end marked, so a quarantine made
		// since the run took its copy is in it or reported after it,
		// never in neither.
		if q := a.quarantine.list(); len(q) > 0 {
			e.Quarantined = q
		}
		a.runEnded = true
	case *ToolStart:
		if a.inbox != nil {
			a.inbox.toolStarted(e.RunID, e.CallID)
		}
	case *Question:
		a.waiting = append(a.waiting, e)
	case *QuestionClosed:
		a.waiting = slices.DeleteFunc(a.waiting, func(q *Question) bool { return q.ID == e.ID })
	}
	// Snapshot the subscriber list and release the lock before calling
	// out: a subscriber may Subscribe, unsubscribe or read State. The
	// questions a new subscriber is owed are taken with it, so each
	// reaches it before this event, a question's close included.
	subs := append([]subscription(nil), a.subs...)
	replays := a.takeReplays(subs)
	a.mu.Unlock()
	ctx = a.subscriberContext(ctx)
	for _, s := range subs {
		var err error
		for _, q := range replays[s.id] {
			if err = s.fn(ctx, q); err != nil {
				break
			}
		}
		if err == nil {
			err = s.fn(ctx, ev)
		}
		if err != nil {
			a.mu.Lock()
			a.failed = s.id
			a.mu.Unlock()
			return err
		}
	}
	if _, ok := ev.(*TurnStart); ok {
		// Every subscriber took the turn_start, so the request goes out
		// carrying everything drained so far.
		a.mu.Lock()
		a.seen = a.drains
		a.signal()
		a.mu.Unlock()
	}
	return nil
}

// takeReplays removes and returns the questions owed to the
// subscribers of subs. a.mu is held.
func (a *Agent) takeReplays(subs []subscription) map[int][]*Question {
	if len(a.replays) == 0 {
		return nil
	}
	out := map[int][]*Question{}
	for _, s := range subs {
		if qs, ok := a.replays[s.id]; ok {
			out[s.id] = qs
			delete(a.replays, s.id)
		}
	}
	return out
}

// Subscribe registers fn for every event and returns a function that
// removes it. Subscribing during a run takes effect from the next event.
// The questions waiting for an answer when fn subscribes are sent to it
// first ([Question]): before the next event it gets, or, when none
// comes, from a goroutine of the agent's, through the delivery barrier,
// with an error fn returns for them dropped. No other past event is
// sent.
//
// fn queues ([Agent.Queue], [Agent.Accept]) with the context it was
// handed, which marks the accept as a subscriber's own:
// it is reported once more as the event's delivery ends and otherwise
// at the run's next event. An accept made under another context counts
// as an outside caller's, which the delivery keeps reporting, up to a
// few passes, before the run goes on. A subscriber that keeps the
// context it was handed and queues with it later, after its event, is
// still taken for a subscriber: its item is reported at the run's next
// event, not at once.
//
// fn does not start a run from inside an event, since a run delivers its
// events one at a time behind the one fn holds. While a run goes,
// [Agent.Prompt] and its like return [ErrRunning]. From any event that
// comes while the agent is idle, a [Queued] report, a [QueueDropped], a
// [QuarantineAdded] or a question asked between runs, a run fn starts
// with Prompt, Continue or Resume blocks for ever, whatever its context.
// A goroutine fn starts can start one: it waits for the event to be
// delivered.
func (a *Agent) Subscribe(fn func(context.Context, Event) error) (unsubscribe func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	id := a.nextSub
	a.nextSub++
	a.subs = append(a.subs, subscription{id: id, fn: fn})
	if len(a.waiting) > 0 {
		if a.replays == nil {
			a.replays = map[int][]*Question{}
		}
		a.replays[id] = append([]*Question(nil), a.waiting...)
		go a.flushReplay(id, fn)
	}
	return func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.replays, id)
		if a.queuedErr.sub == id {
			a.queuedErr = reportError{}
		}
		for i, s := range a.subs {
			if s.id == id {
				// The three-index slice forces a fresh array, so a
				// snapshot taken by deliver is never written through.
				a.subs = append(a.subs[:i:i], a.subs[i+1:]...)
				return
			}
		}
	}
}

// flushReplay sends the subscriber id the questions it is owed, unless
// an event has already carried them to it. It holds the barrier, so a
// subscriber is still entered from one goroutine at a time; it runs on
// a goroutine of its own because Subscribe may be called from inside a
// subscriber, which holds the barrier already.
func (a *Agent) flushReplay(id int, fn func(context.Context, Event) error) {
	a.emitMu.Lock()
	defer func() { _ = a.unlockEmit() }()
	a.mu.Lock()
	qs := a.replays[id]
	delete(a.replays, id)
	a.mu.Unlock()
	ctx := a.subscriberContext(context.Background())
	for _, q := range qs {
		if fn(ctx, q) != nil {
			return
		}
	}
}

// Steer queues items to be injected after the current tool batch,
// before the next model call. When the agent is idle they are consumed
// by the next run before its first model call, after its prompt, or
// after the batch of calls a Resume approved.
//
// Each item is reported to the subscribers as a [Queued] event, so a
// host writing what it accepted has it before the run appends it and
// can tell an item it accepted from one a run produced. The report is
// not the accept: the item is queued when this returns, and the event
// is delivered under the delivery barrier. A run in flight reports it
// without waiting for its next event (#302): at once, on a goroutine
// of its own, when no event is being delivered, and otherwise right
// after the event that is, so a steer made while a quiet tool runs is
// reported while it runs; one a subscriber makes while that report is
// delivered waits for the run's next event, so a subscriber that steers
// on every report does not spin. Steer carries no context to tell a
// subscriber's call from another's, so a steer made from elsewhere
// while a report is delivered waits so too: a host whose input must be
// reported at once queues it with [Agent.Queue], whose context tells
// it from a subscriber's, the one it was handed. An agent idle with
// calls pending reports it at once too, since no run takes it before
// they are answered; one idle with nothing pending reports it at the
// start of the next run. The report follows the accept, so a host that
// must not lose an input writes it before calling here rather than from
// the event. A run in flight takes it unless it is past its last drain,
// after its final turn_end or once it has decided to stop, when it
// waits for the next run like an item steered into an idle agent; a
// host whose input arrives on its own time and must reach the model
// calls [Agent.Deliver] instead. A run that stops after a turn, on its
// turn limit, a stop hook or a terminating result, decides so before
// it drains, so what was steered during that turn is not appended to
// it: the next run takes it, after its prompt, so a host that wants it
// answered first calls [Agent.Continue] rather than Prompt.
//
// It never blocks on the delivery barrier, so steering from inside a
// subscriber is safe: the item is queued and the event follows on the
// next one.
//
// The queues live in memory: an item accepted here is in no record
// until a run appends it or a subscriber writes it, and it survives
// [Agent.Abort], [SetConfig] and [SetTranscript] but not the process. A
// session recorder writes each [Queued] report as a queued entry and
// hands the inputs a resumed session owes back with its Requeue; a
// host without one reads the queues back from [Agent.State] and queues
// them again after a restart.
//
// A steered item is appended with its own item events, which reach
// every subscriber. A subscriber that steers in reaction to an event
// the steered item itself produces, an item_end during a run for
// instance, feeds the run forever, and nothing reports it: the loop
// cannot tell a reaction from a fresh input. Steer from a front, a
// monitor or another goroutine, or from a subscriber only on events it
// can tell apart from its own items, such as a tool_end or a specific
// item type it never steers.
//
// Steer queues under no trigger, so its items name none, a recorder
// writes none for them, and none of them is the person's own message
// ([PersonMessages]) that a fold keeps, whatever the run's trigger. A
// steer a person typed goes through [Agent.Queue] under a context with
// a trigger of kind [TriggerHuman].
func (a *Agent) Steer(items ...openresponses.Item) {
	// No trigger, so nothing to refuse.
	_ = a.enqueue(context.Background(), QueueSteer, false, items)
}

// FollowUp queues items to be injected when the run would otherwise
// end, so the agent keeps going instead of going idle. The queue has
// the same life, the same [Queued] event and the same caveat about
// subscribers as [Agent.Steer], and like it queues under no trigger: a
// follow-up a person typed goes through [Agent.Queue] under a trigger
// of kind [TriggerHuman] to count as theirs.
func (a *Agent) FollowUp(items ...openresponses.Item) {
	_ = a.enqueue(context.Background(), QueueFollowUp, false, items)
}

// Queue is [Agent.Steer] or [Agent.FollowUp], as mode says, for an
// input with a provenance of its own: the [Trigger] attached to ctx
// with [ContextWithTrigger] rides on each item's [Queued] report, so a
// recorder writes what brought the input in, a second person steering
// or a scheduled firing that overlapped a run, rather than only what
// started the run it joins. Nothing else is read from ctx, and it
// never blocks on delivery. A mode other than QueueSteer queues a
// follow-up. A trigger whose Extra cannot be written is refused with
// [ErrTriggerExtra], and nothing is queued.
func (a *Agent) Queue(ctx context.Context, mode QueueMode, items ...openresponses.Item) error {
	return a.enqueue(ctx, mode, a.outside(ctx), items)
}

// enqueue is Queue; outside says whether the accept is known to come
// from outside the agent's subscribers, which Steer and FollowUp,
// having no context to tell by, cannot say.
func (a *Agent) enqueue(ctx context.Context, mode QueueMode, outside bool, items openresponses.Items) error {
	if mode != QueueSteer {
		mode = QueueFollowUp
	}
	trigger := TriggerFromContext(ctx)
	if err := trigger.Validate(); err != nil {
		return err
	}
	how := InputSteer
	if mode == QueueFollowUp {
		how = InputFollowUp
	}
	a.mu.Lock()
	a.queue(trigger, mode, how, outside, items)
	a.mu.Unlock()
	a.reportQueued()
	return nil
}

// fromSubscriberKey marks the context an agent hands its subscribers,
// so an accept made with it is known as a subscriber's own.
type fromSubscriberKey struct{ a *Agent }

// subscriberContext is ctx as the agent's subscribers are handed it.
func (a *Agent) subscriberContext(ctx context.Context) context.Context {
	if ctx.Value(fromSubscriberKey{a}) != nil {
		return ctx
	}
	return context.WithValue(ctx, fromSubscriberKey{a}, true)
}

// outside reports whether an accept made with ctx comes from outside
// the agent's subscribers: its context is not one a subscriber of the
// agent was handed.
func (a *Agent) outside(ctx context.Context) bool {
	return ctx.Value(fromSubscriberKey{a}) == nil
}

// Redeliver queues items as [Agent.Deliver] queues them, a steer that
// reaches the turn that takes it as [InputDeliver] and is reported with
// that Input, with the [Trigger] on ctx, but neither waits nor starts a
// run: it is how a host hands back a delivery a record owes, before
// the agent's first run, as agentturn/session's Requeue does. The host
// then starts the run that takes it when nothing else will, with
// [Agent.Continue], or leaves it for the resume while calls are
// pending. A run in flight reports them as [Queued] as [Agent.Steer]
// says, without waiting for its next event. A trigger whose Extra
// cannot be written is refused with [ErrTriggerExtra], and nothing is
// queued.
func (a *Agent) Redeliver(ctx context.Context, items ...openresponses.Item) error {
	trigger := TriggerFromContext(ctx)
	if err := trigger.Validate(); err != nil {
		return err
	}
	a.mu.Lock()
	a.queue(trigger, QueueSteer, InputDeliver, a.outside(ctx), items)
	a.mu.Unlock()
	a.reportQueued()
	return nil
}

// Deliver hands items to the model, for an input that arrives on its
// own time: a background task's result, a detached child's answer. The
// items are queued as [Agent.Queue] queues a steer, with the [Trigger]
// on ctx, and Deliver waits until a model call has seen them or no run
// will take them. [Agent.Accept] is the same delivery in two steps, for
// a caller that must answer once the items are queued, a view
// forwarding a person's steer. They reach the turn that takes them as [InputDeliver]
// among [TurnStartInfo.Inputs], where a steered item reads
// [InputSteer], so a [Config.BeforeTurn] hook that acts on a user's
// message tells a delivery from a steer, which the transcript's tail,
// where an output delivered after a steer looks like a resume's, does
// not say.
//
// A run in flight drains them after its batch, or when it would
// otherwise end, and Deliver returns joined true once the request that
// follows the drain has gone out. A run that decides to stop after its
// turn, on its turn limit, a stop hook, a guard in ShouldStopAfterTurn
// or a terminating result, decides before it drains and leaves them
// queued, as does a run past its last drain, after its final turn_end,
// while [State].Running still reads true. Deliver then waits for that
// run to end and, as with an idle agent, starts a run on ctx that takes
// the items before its first model call, as [Agent.Continue] would
// after a steer, and returns that run's end as Prompt returns it,
// joined false. The stop is not repeated for the delivered items: a
// host that wants it to stick reads the reason on the end returned and
// on the run it asked for, or aborts the run Deliver started.
//
// A run that ended on a terminating result is the exception: what the
// result says is the host's to read, a handoff's transfer whose
// receiver the host continues under its own configuration among it, so
// while no run has started since, Deliver starts none, leaves the items
// queued for the host's next run, which takes them before its first
// model call, and returns [ErrTerminated] with that run's end. A
// delivery that arrives once the receiver's run is in flight joins it
// as any delivery does.
//
// A run in flight that is aborted before it drains the items leaves
// them queued, and Deliver returns joined false, that run's end and
// [ErrAborted], wrapping the abort's cause, and starts nothing: the
// abort stopped the agent, whoever asked, and a run started for the
// items would undo it. The host's next run takes them. An abort that
// arrives once the items are accepted and before the run that takes
// them starts, which finds no run to stop since the run in flight is
// past its last drain or has ended, stops the agent the same way:
// Deliver starts nothing, leaves the items queued and returns
// [ErrAborted] with no end, since no run ended on the abort. A run
// that took the items and was then aborted did not refuse them: its
// end comes back as below, with no error.
//
// A run that drained the items and then ended before a model call, on
// a guard before the call, an abort or a failure, has them in its
// transcript unanswered: Deliver returns joined false with the end of
// the last run, which is that one unless another began and ended as
// well before Deliver looked, and starts nothing, since what stopped
// the run is the host's to look at. When no run can be started the
// items stay queued, and the error says why: [ErrInputRequired] while
// calls are pending, the run having stopped for input, whose Resume
// then takes them after its batch; [ErrCannotContinue] when the items
// do not end in something a model can answer; or ctx's error when it
// ended while Deliver waited.
//
// Called from inside the agent's run, from a tool, a hook, a
// subscriber or a child run one of its tools made, with the context it
// was handed, Deliver does not wait, since the run waits on the caller:
// it returns joined true when the run will still drain the items, whose
// stop decisions then apply as they do to any steer, and [ErrRunning]
// when the run is past its last drain, when they wait for the next run.
// A job running on [RunContext], and anything called with a context not
// derived from the run's, waits as any caller does.
func (a *Agent) Deliver(ctx context.Context, items ...openresponses.Item) (joined bool, end *RunEnd, err error) {
	mark, settled, err := a.acceptDelivery(ctx, items)
	if err != nil {
		return false, nil, err
	}
	a.reportQueued()
	if settled != nil {
		return settled.joined, settled.end, settled.err
	}
	return a.settleDelivery(ctx, mark)
}

// Accept is [Agent.Deliver] in two steps ([Accepter]): it queues the
// items as Deliver does, with the [Trigger] on ctx, and returns once
// they are queued, without waiting for a run to take them. The
// [Delivery] it returns gives what Deliver would have returned, once
// the agent has settled it, and the agent settles it whether or not
// anyone waits: the items join the run in flight, or the agent starts
// the run that takes them once that run has ended, on ctx's values
// without its cancellation, so the caller going away neither stops
// that run nor leaves the items for an input that may never come. Only
// [Agent.Abort] stops a run so started, and an abort before that run
// starts settles the delivery with [ErrAborted], starting none, as
// Deliver says: with the end of the run in flight when the abort
// reached it before it took the items, and none when it found no run
// to stop. A run in flight reports the
// items as [Queued] as [Agent.Steer] says, without waiting for its
// next event.
//
// Deliver's rules settle it: the outcomes, the errors that leave the
// items queued, and the exception for a run that ended on a
// terminating result. Called from inside the run it is settled at once,
// joined, or with [ErrRunning] when the run is past its last drain.
// Accept returns an error, and queues nothing, when Deliver refuses
// before queueing: [ErrHeld] during [Agent.WhileIdle], [ErrNoPrompt]
// for no items, and [ErrTriggerExtra].
func (a *Agent) Accept(ctx context.Context, items ...openresponses.Item) (*Delivery, error) {
	mark, settled, err := a.acceptDelivery(ctx, items)
	if err != nil {
		return nil, err
	}
	a.reportQueued()
	d, settle := NewDelivery()
	if settled != nil {
		settle(settled.joined, settled.end, settled.err)
		return d, nil
	}
	ctx = context.WithoutCancel(ctx)
	go func() { settle(a.settleDelivery(ctx, mark)) }()
	return d, nil
}

// deliveryOutcome is a delivery's, settled as it was accepted.
type deliveryOutcome struct {
	joined bool
	end    *RunEnd
	err    error
}

// deliveryMark is where a delivery was accepted, which its outcome is
// measured from: the count of steer drains, the end of the last run
// then, so an end since is told from it, and the count of aborts, so
// an abort since is.
type deliveryMark struct {
	drains int
	end    *RunEnd
	aborts int
	drop   *dropMark
}

// acceptDelivery queues items as a delivery and returns the mark its
// outcome is measured from. It returns an error, and queues nothing,
// for a delivery refused before queueing, and an outcome for one
// settled at once: one made from inside the run, which waits on the
// caller.
func (a *Agent) acceptDelivery(ctx context.Context, items openresponses.Items) (deliveryMark, *deliveryOutcome, error) {
	var none deliveryMark
	if err := TriggerFromContext(ctx).Validate(); err != nil {
		return none, nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.held {
		// No run starts during WhileIdle, so the items would wait for
		// whatever the hold made of the agent: refused before anything
		// is queued.
		return none, nil, ErrHeld
	}
	mark, before := deliveryMark{drains: a.drains, end: a.lastEnd, aborts: a.aborts}, len(a.steer)
	a.queue(TriggerFromContext(ctx), QueueSteer, InputDeliver, a.outside(ctx), items)
	if len(a.steer) == before {
		return none, nil, ErrNoPrompt
	}
	mark.drop = &dropMark{}
	for i := before; i < len(a.steer); i++ {
		a.steer[i].drop = mark.drop
	}
	if a.running && !a.closing && ctx.Value(inRunKey{a}) == a.runID {
		// Called from inside the run, by a tool, a hook, a subscriber or
		// a child run a tool made, which the run waits on: the items
		// join it as a steer, and waiting for its next request would
		// wait on the caller.
		return mark, &deliveryOutcome{joined: true}, nil
	}
	if a.running && ctx.Value(inRunKey{a}) == a.runID {
		// Inside a run past its last drain, which ends only once the
		// caller returns: the items wait for the next run.
		return mark, &deliveryOutcome{err: ErrRunning}, nil
	}
	return mark, nil, nil
}

// settleDelivery waits for the outcome of a delivery accepted at mark,
// and starts the run that takes it on ctx when no run will.
func (a *Agent) settleDelivery(ctx context.Context, mark deliveryMark) (joined bool, end *RunEnd, err error) {
	drains := mark.drains
	a.mu.Lock()
	for {
		if mark.drop != nil && mark.drop.dropped {
			// The items were dropped before a run took them: no run
			// takes them, and none is started for them.
			a.mu.Unlock()
			return false, nil, ErrDropped
		}
		if a.seen > drains {
			// A request went out after the drain that took the items.
			a.mu.Unlock()
			return true, nil, nil
		}
		if !a.running {
			break
		}
		if a.progress == nil {
			a.progress = make(chan struct{})
		}
		progress := a.progress
		a.mu.Unlock()
		if a.settleHook != nil {
			a.settleHook(false)
		}
		select {
		case <-progress:
		case <-ctx.Done():
			return false, nil, ctx.Err()
		}
		if a.settleHook != nil {
			a.settleHook(true)
		}
		a.mu.Lock()
	}
	if mark.drop != nil && mark.drop.dropped {
		a.mu.Unlock()
		return false, nil, ErrDropped
	}
	if a.drains != drains {
		// A run took the items and ended before a model call saw them.
		end := a.lastEnd
		a.mu.Unlock()
		if end != nil && end.Reason == ReasonError {
			return false, end, end.Err
		}
		return false, end, nil
	}
	if end := a.lastEnd; end != nil && end != mark.end && end.Reason == ReasonAborted {
		// The run in flight was aborted before it took the items: an
		// abort is the host's, or the person's, to stop the agent, and
		// a run started here would undo it. The items stay queued for
		// the host's next run.
		a.mu.Unlock()
		return false, end, aborted(end.Err)
	}
	if a.aborts != mark.aborts {
		// An abort arrived after the accept and found no run to stop:
		// the run in flight was past its last drain or had ended, and
		// the run that takes the items had not started. It stopped the
		// agent all the same, so none starts here; checked under the
		// lock start takes, an abort either lands before this or
		// reaches the run started below (#312).
		cause := a.abortCause
		a.mu.Unlock()
		return false, nil, aborted(cause)
	}
	if len(a.pending) > 0 {
		a.mu.Unlock()
		return false, nil, ErrInputRequired
	}
	if end := a.lastEnd; end != nil && end.Reason == ReasonStopped && (end.Cause == StopTerminate || end.Cause == StopPartialTerminate) {
		// A terminating result is the host's to read: a run started
		// here would answer under the configuration that handed the
		// conversation off, and race the host's switch to the
		// receiver, whose run takes the items instead (#274, #290).
		a.mu.Unlock()
		return false, end, ErrTerminated
	}
	if !CanContinue(append(append(Transcript(nil), a.transcript...), unhideAll(queuedItems(a.steer))...)) {
		a.mu.Unlock()
		return false, nil, ErrCannotContinue
	}
	run, err := a.startUnlock(ctx, nil, nil, nil, false, false)
	if err != nil {
		return false, nil, err
	}
	end, err = run()
	return false, end, err
}

// aborted is the error of a delivery an abort stopped before a run
// took it: [ErrAborted], wrapping the abort's cause too.
func aborted(cause error) error {
	if cause == nil {
		cause = context.Canceled
	}
	return fmt.Errorf("%w: %w", ErrAborted, cause)
}

// inRunKey marks the context of everything an agent's run calls, its
// tools, hooks and subscribers and what they call in turn, with the
// run's ID, so Deliver can tell a caller the run is waiting on. The
// run context of background work does not carry it.
type inRunKey struct{ a *Agent }

// queuedItem is one item in a queue: the item as it was given, hidden
// mark included, how it arrived, a steer, a follow-up or a delivery,
// which the turn that takes it reports among its inputs, and the
// trigger it was queued with.
type queuedItem struct {
	item    openresponses.Item
	mode    InputMode
	trigger Trigger
	// report is the item's [Queued] report, which a drop made before it
	// was delivered withdraws, and drop the mark of the delivery that
	// queued it, nil for an item queued otherwise.
	report *Queued
	drop   *dropMark
	// event marks an item an event producer handed over, nil for any
	// other: a run takes such an item at its first drain, and its
	// producer counts it against its bound until it is taken.
	event *eventMark
	// outside says whether the accept came from outside the agent's
	// subscribers, which a.queuedOutside counts while report is owed.
	outside bool
}

// dropMark says whether [Agent.DropQueued] dropped a delivery's items
// before a run took them. It is read and set with a.mu held.
type dropMark struct{ dropped bool }

// queuedItems returns the items of q, as [State] hands a queue back.
func queuedItems(q []queuedItem) openresponses.Items {
	if len(q) == 0 {
		return nil
	}
	items := make(openresponses.Items, len(q))
	for i, e := range q {
		items[i] = e.item
	}
	return items
}

// inputsOf returns q as the turn that takes it reports it.
func inputsOf(q []queuedItem) []TurnInput {
	if len(q) == 0 {
		return nil
	}
	inputs := make([]TurnInput, len(q))
	for i, e := range q {
		inputs[i] = TurnInput{Item: e.item, Mode: e.mode, Trigger: e.trigger}
	}
	return inputs
}

// queue is Queue with a.mu held; how says how the items arrived, which
// mode alone does not, since Deliver queues a steer, and outside
// whether the accept came from outside the agent's subscribers.
func (a *Agent) queue(trigger Trigger, mode QueueMode, how InputMode, outside bool, items openresponses.Items) {
	runID := ""
	if a.running && !a.closing {
		runID = a.runID
	}
	for _, item := range items {
		if item == nil {
			continue
		}
		base, hidden, copied := marks(item)
		prov := provenance(item)
		// An item's own source stands over the trigger it was queued
		// under, for it alone.
		itemTrigger := trigger
		if prov != nil && !prov.Source.IsZero() {
			itemTrigger = prov.Source
		}
		report := &Queued{RunID: runID, Item: base, Mode: mode, Input: how, Hidden: hidden, Copied: copied, Trigger: itemTrigger, Provenance: prov}
		entry := queuedItem{item: item, mode: how, trigger: itemTrigger, report: report, outside: outside}
		if mode == QueueSteer {
			a.steer = append(a.steer, entry)
			select {
			case <-a.steered:
			default:
				close(a.steered)
			}
		} else {
			a.followUp = append(a.followUp, entry)
		}
		a.queued = append(a.queued, report)
		if outside {
			a.queuedOutside++
		}
	}
}

func (a *Agent) drainSteer() []TurnInput {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.takeSteer()
}

// takeSteer empties the steer queue with a.mu held.
func (a *Agent) takeSteer() []TurnInput {
	items := a.steer
	a.steer = nil
	if len(items) > 0 {
		// What was heard has been taken; the next batch listens afresh.
		a.steered = make(chan struct{})
		a.drains++
	}
	a.eventsTaken(items, true)
	return inputsOf(items)
}

// drainLast drains both queues for a run that would otherwise end,
// steered items first, and when both are empty marks the run past its
// last drain in the same step, so nothing steered can fall between the
// drain and the mark.
func (a *Agent) drainLast() []TurnInput {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.eventsTaken(a.followUp, true)
	items := append(a.takeSteer(), inputsOf(a.followUp)...)
	a.followUp = nil
	if len(items) == 0 {
		a.closing = true
		a.signal()
	}
	return items
}

// close marks the run past its last drain, as it decides to stop, and
// reports whether an item is still queued, which the next run takes.
func (a *Agent) close() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closing {
		a.closing = true
		a.signal()
	}
	return len(a.steer) > 0 || len(a.followUp) > 0
}

// signal wakes whatever waits on progress, with a.mu held.
func (a *Agent) signal() {
	if a.progress != nil {
		close(a.progress)
	}
	a.progress = make(chan struct{})
}

// steerSignal returns the channel the next steer closes, already
// closed when a steered item is waiting to be drained.
func (a *Agent) steerSignal() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.steered
}

func (a *Agent) drainFollowUp() []TurnInput {
	a.mu.Lock()
	defer a.mu.Unlock()
	items := a.followUp
	a.followUp = nil
	a.eventsTaken(items, true)
	return inputsOf(items)
}

// DropQueued empties both queues and returns what they held, steered
// and delivered items first, then follow-ups, each in the order it was
// queued and as it was given, marks included, so a front can put a
// person's input back where they typed it. It is how a host withdraws
// input it queued and no longer wants, a person's first ctrl+c among
// them: [Agent.Abort] stops the run and leaves the queues for the next
// one, which would otherwise take what the person meant to cancel.
//
// A [Agent.Deliver] or [Delivery] waiting on dropped items is settled
// with [ErrDropped] and starts no run. An item whose [Queued] report
// has not been delivered yet, one queued into an idle agent with nothing
// pending among them, is never reported. When anything was dropped, a [QueueDropped] event carrying
// it is delivered to the subscribers, at once or, from inside a
// delivery, right after the event being delivered, as
// [QuarantineAdded] is, so a view showing the queue clears it; an error
// a subscriber returns for it is returned with the items, which are
// dropped either way. Nothing is read from ctx.
//
// The queues live in memory, so a dropped item is gone from the agent;
// a record that wrote it as queued still owes it. A session recorder's
// Control drops through its own DropQueued, which records the
// withdrawal before it returns, so a resumed session does not hand it
// back. The in-memory drop comes first and the record second, since
// what is withdrawn is known only once the drop has taken it: a crash
// between the two leaves the items dropped but not withdrawn on the
// record, so a session resumed from it hands them back as queued input
// and its next run takes them. The opposite gap, withdrawn on the
// record while still queued and then run, cannot happen.
func (a *Agent) DropQueued(ctx context.Context) (openresponses.Items, error) {
	a.mu.Lock()
	q := append(append([]queuedItem(nil), a.steer...), a.followUp...)
	if len(q) == 0 {
		a.mu.Unlock()
		return nil, nil
	}
	if len(a.steer) > 0 {
		// Nothing is waiting to be drained any more, so the next steer
		// closes a fresh signal, as takeSteer replaces it. With no steer
		// queued the signal is still open and a tool's batch may be
		// waiting on it: replacing it would leave that tool deaf to the
		// next steer.
		a.steered = make(chan struct{})
	}
	a.steer, a.followUp = nil, nil
	// An event producer's items are no longer waiting for the agent,
	// though no run took them.
	a.eventsTaken(q, false)
	// gone maps each dropped item's report to whether its accept came
	// from outside, so only the outside reports withdrawn from
	// a.queued leave a.queuedOutside.
	gone := make(map[*Queued]bool, len(q))
	items := make(openresponses.Items, len(q))
	for i, e := range q {
		items[i] = e.item
		gone[e.report] = e.outside
		delete(a.onReport, e.report.Item)
		if e.drop != nil {
			e.drop.dropped = true
		}
	}
	a.queued = slices.DeleteFunc(a.queued, func(r *Queued) bool {
		outside, ok := gone[r]
		if ok && outside {
			a.queuedOutside--
		}
		return ok
	})
	a.queuedOutside = max(0, a.queuedOutside)
	a.quarantineOwed = append(a.quarantineOwed, &QueueDropped{Items: slices.Clone(items)})
	// A delivery waiting on the run in flight looks again.
	a.signal()
	a.mu.Unlock()
	if !a.emitMu.TryLock() {
		// The delivery under way reports it as it lets the barrier go.
		return items, nil
	}
	err := a.flushQuarantine(a.eventContext())
	if uerr := a.unlockEmit(); err == nil {
		err = uerr
	}
	return items, err
}

// Abort cancels the active run, if any. The model stream and running
// tools see the cancellation through their context and the run ends
// with ReasonAborted and context.Canceled on RunEnd.Err. The queues are
// untouched: anything steered or queued and not yet appended goes to
// the next run, unless the host drops it with [Agent.DropQueued]. An abort with no run to stop, the run in flight past
// its last drain or ended, still stops a delivery accepted before it
// from starting the run that takes its items, as [Agent.Deliver] says.
func (a *Agent) Abort() { a.AbortCause(nil) }

// AbortCause is [Agent.Abort] with a reason: cause is what
// context.Cause reports to everything the run called, and what the run
// ends with on RunEnd.Err, so a recorder writes it as the run's end and
// a product can count why its runs were cut. A stream rule that
// matched, an advisor that raised a blocker, a coordinator that
// cancelled a job and a user pressing Esc are four things a session
// otherwise records identically as "context canceled". A nil cause is
// [Agent.Abort].
//
// A cause that a caller wants errors.Is(err, context.Canceled) to keep
// matching should wrap it; the tools of the run see context.Canceled
// from their own context either way, since that is what ctx.Err
// reports.
func (a *Agent) AbortCause(cause error) {
	a.mu.Lock()
	cancel, runCancel := a.cancel, a.runCancel
	// Recorded with no run going too: a delivery accepted before it
	// starts no run (#312).
	a.aborts++
	a.abortCause = cause
	if a.abortCause == nil {
		a.abortCause = context.Canceled
	}
	a.mu.Unlock()
	if cancel != nil {
		cancel(cause)
	}
	if runCancel != nil {
		if cause == nil {
			cause = context.Canceled
		}
		runCancel(cause)
	}
}

// WaitForIdle blocks until no run is active or ctx is done. An agent
// that has never run is idle.
func (a *Agent) WaitForIdle(ctx context.Context) error {
	a.mu.Lock()
	idle := a.idle
	a.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
