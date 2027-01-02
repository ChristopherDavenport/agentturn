package a2a

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/front/responses"
	childagent "github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
	"github.com/a2aproject/a2a-go/a2asrv/eventqueue"
	"github.com/a2aproject/a2a-go/log"
)

// Executor serves an agentturn.Config as an A2A agent. Create one with
// [New] and hand it to a2asrv.NewHandler.
type Executor struct {
	cfg         agentturn.Config
	store       ConversationStore
	callerTools []*openresponses.FunctionTool
	recorderFor RecorderFor
	chosenBy    func(ctx context.Context, principal string) bool
	origins     func(ctx context.Context, principal string) bool
	handoff     func(context.Context, *agentturn.RunEnd, []*agentturn.ToolEnd) (agentturn.Config, bool)
	maxHandoffs int
	// ended is [WithEndedTasks]'s.
	ended       func(agentturn.KeptTask) bool
	trim        func(ctx context.Context, from, to agentturn.Config, t agentturn.Transcript) agentturn.Transcript
	start       func(context.Context, agentturn.Transcript) (agentturn.Config, bool)
	route       Route
	auth        *Authenticator
	escalate    bool
	owners      Owners
	escalations memoryEscalations

	mu      sync.Mutex
	cancels map[a2a.TaskID]context.CancelFunc
	// busy holds, by context ID, the claim of each conversation with a
	// task, a cancel or the end of a park on it, so one conversation runs
	// one at a time.
	busy map[string]*lease
	// canceled holds, by context ID, the last task a cancel ended with no
	// run active, so a message on that task the SDK let through before
	// the cancel does not run on the conversation the cancel settled.
	canceled map[string]canceledMark
	// answered holds the tasks whose run ended with an answer while their
	// status is not written yet: a cancel comes too late for them.
	answered map[a2a.TaskID]bool
	waiting  memoryWaiting
	// deliverBusy is [WithDeliverWhileBusy]; running holds the tasks
	// whose run is in flight, and owed, by context ID, the steers a task
	// left queued when it stopped for input, for the task that answers.
	deliverBusy bool
	running     map[a2a.TaskID]*running
	owed        map[string]owedSteers
	// quarantines holds, by context ID, what the conversation's tasks
	// quarantined, one copy of each item, which the next task's agent
	// builds under (#281).
	quarantines map[string]*agentturn.QuarantineSet
	// heard holds, by context ID, what the conversation's callers said: how
	// often each message, by its hash ([wordsOf]). Nothing drops it, so it
	// grows with the conversations served, by a hash a message.
	heard map[string]map[[sha256.Size]byte]int
	// holdWatches is [WithHoldForWatches].
	holdWatches bool
	// answerWait bounds [Executor.answerCut], closeTasksWait when zero.
	answerWait time.Duration
	// parks holds, by task, the agents of tasks that stopped for their
	// caller's answer with background work running, and parkedFor is
	// [WithParkedFor]; maxParked is [WithMaxParked].
	parks     map[a2a.TaskID]*parked
	parkedFor time.Duration
	maxParked int
	// unended holds the parks registered or taken out to be ended and not
	// ended yet, and closed says [Executor.Close] was called.
	unended map[*parked]struct{}
	closed  bool
	// server is the [Server] that serves the executor, or nil.
	server *Server
}

// ErrConversationBusy is the cause of the error a message gets when its
// context ID already has a task in flight. It is wrapped with
// a2a.ErrInvalidRequest, which is what a caller across the wire sees, with
// the task under [DetailBusyTask].
var ErrConversationBusy = errors.New("conversation has a task in flight")

// DetailBusyTask is the key, in the details of the error that refuses a
// message to a busy context (a2a.Error's Details, the data of the JSON-RPC
// error), of the ID of the task in flight, a string, which the message also
// says: a caller may read, follow or cancel that task, or, under
// [WithDeliverWhileBusy], send to it. It is absent while a cancel holds the
// context. Under [WithAuthenticator] only the principal whose context it is
// gets this far; any other is told the context's task is not found.
const DetailBusyTask = "agentturn.busy_task"

// RefusedText is the status message of a task a guard refused. It is
// fixed, so a guard's reason never reaches the caller.
const RefusedText = "the agent's guard refused this request"

// FilteredText is the status message of a task whose run the model's
// provider stopped with its content filter
// (agentturn.StopContentFilter). It is fixed. The refusal text the
// model gave is in the task's artifacts, as any text of a message is,
// so the caller reads why; the provider's category stays with the
// host, on the run's end and in the record.
const FilteredText = "the model's provider refused this request"

// UndecidedText is what the status of a task that goes on waiting says when
// the agent's Config.BeforeRelease failed on the caller's answer. It is fixed:
// the hook's error is the host's, and goes to the SDK's log.
const UndecidedText = "whether the calls may still run could not be decided, so none did; answer again"

var _ a2asrv.AgentExecutor = (*Executor)(nil)

// Option configures an [Executor].
type Option func(*Executor)

// WithConversationStore replaces the in-memory conversation store. A
// store that outlives the process should also implement
// [EscalationStore] and [WaitingStore], as [ConversationStore] says, or
// a restart loses which calls were put to the caller and which task the
// conversation waits on.
func WithConversationStore(s ConversationStore) Option {
	return func(e *Executor) { e.store = s }
}

// WithCallerTools declares function tools every caller executes itself,
// in addition to any a message declares under [MetaCallerTools].
func WithCallerTools(tools ...*openresponses.FunctionTool) Option {
	return func(e *Executor) { e.callerTools = append(e.callerTools, tools...) }
}

// RecorderFor attaches what records one conversation's runs to the
// agent that drives a task in it, before the task's run starts. The
// executor calls it for every task with the task's context ID and a
// fresh agent seeded with the stored transcript and configured with
// the run's configuration, the caller-owned tools and the hook that
// defers them included. What it subscribes to that agent is called
// with every event of the run, synchronously and before the executor
// relays the event, so a recorder writes a call's dispatch before the
// tool runs, and the loop goes at the pace of the recorder's durable
// writes and the relay together. A subscriber error ends the run with
// ReasonError, which fails the task, or with ReasonAborted when the
// run was being aborted, which cancels it. The function may replace
// the agent's configuration with SetConfig, to route
// Config.ToolRecorder to the conversation's record, and it returns the
// context the run is prompted with, derived from ctx, which carries
// whatever the tools and child runs read to attribute their writes,
// and a detach function the executor calls when the task's run is
// over, or, for an agent kept parked for the caller's answer
// ([WithParkedFor]), when the executor is done with that agent; detach
// may be nil. An error, or a nil context, makes the send
// fail before any task exists: the caller gets the error and nothing
// was run or stored.
//
// The transcript comes from the [ConversationStore], not from the
// record. After an aborted or failed run the store drops the calls
// that will never be answered, so the next message is a valid input,
// while the session keeps them as cut off; seed from the store, as
// the executor does, and treat the session as the record of what
// happened rather than as the conversation's source.
//
// A host records each conversation as its own session with the
// session module, which this one does not import:
//
//	a2a.WithRecorderFor(func(ctx context.Context, contextID string, a *agentturn.Agent) (context.Context, func(), error) {
//		rec, err := openRecorder(ctx, store, contextID) // session.Start or session.Resume
//		if err != nil {
//			return nil, nil, err
//		}
//		cfg := a.Config()
//		cfg.ToolRecorder = rec.RecordFunc()
//		if err := a.SetConfig(cfg); err != nil {
//			return nil, nil, err
//		}
//		ctx = a2a.ContextWithRedeliverer(session.ContextWithSessionID(ctx, rec.SessionID()), rec)
//		ctx = a2a.ContextWithEntries(ctx, rec) // under WithOrigins
//		return ctx, rec.Attach(a), nil
//	})
//
// [ContextWithRedeliverer] has the steers [WithDeliverWhileBusy] takes
// into the task go through the recorder, which writes each before the
// agent holds it; without it a steer reaches the record only when its
// queued event does, and a quit before then loses it.
// The returned context is the only one the configuration's hooks see.
// A host whose hooks record verdicts of their own, a kit built on this
// agent, puts its recorder on that context as well, with the kit's
// ContextWithRecorder, since the session ID alone records the agent's
// run and nothing the hooks decide: without it those verdicts are
// written nowhere and a restart restores none of them.
type RecorderFor func(ctx context.Context, contextID string, a *agentturn.Agent) (context.Context, func(), error)

// WithRecorderFor records every conversation the executor serves
// through fn.
func WithRecorderFor(fn RecorderFor) Option {
	return func(e *Executor) { e.recorderFor = fn }
}

// WithHandoff is asked when a task's run stops on StopTerminate or
// StopPartialTerminate. A configuration it returns continues the same
// transcript within the same task: the executor sets it on the task's
// agent and continues, so what [WithRecorderFor] subscribed records
// the switch and the receiver's run, and the receiver's text streams
// into the task as the sender's did. The caller-owned tools are
// offered under it as under the executor's own configuration, and a
// ToolRecorder or ToolElicitor the configuration leaves nil is kept
// from the agent's, where a recorder put its own. false ends the task
// as it would without the option. fn is given the run's end and the
// tool_end events of the batch that stopped it, in completion order,
// calls a tool made with agentturn.Invoke left out: the destination is
// in a result's Details, which the model never sees, or in end.Items,
// the terminating call and its output. It is asked again each time a
// run it started stops the same way, so a pair of agents that hand
// back and forth runs until fn declines, the task is canceled or the
// task has followed [WithMaxHandoffs] of them,
// [responses.DefaultMaxHandoffs] by default, after which the task
// fails with [ErrTooManyHandoffs].
//
// The receiver's run is continued under
// agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: "handoff",
// Ref: sender.Name}), the sender being the configuration whose run
// stopped, so the receiver's BeforeTurn context and its run_start, and
// so the record, say why it ran, as they do for a host that continues
// the receiver in process.
//
// Without the option, or when it declines, a terminating stop with no
// answer completes the task with the text of the last output of a
// call whose result set Terminate, as tools/agent reports the same
// stop.
//
// The handoff lasts for the task. The conversation's next task is
// started by [WithStart], or under the executor's own configuration
// without it.
func WithHandoff(fn func(ctx context.Context, end *agentturn.RunEnd, results []*agentturn.ToolEnd) (agentturn.Config, bool)) Option {
	return func(e *Executor) { e.handoff = fn }
}

// WithMaxHandoffs bounds the [WithHandoff] switches one task follows,
// as RFC 0001 requires of a host that takes handoffs: when a run after
// n of them ends on one more that WithHandoff takes, the task fails
// with a status message saying so ([ErrTooManyHandoffs]), rather than
// completing with a transfer's text. The conversation keeps the
// transfer, so under [WithTransfers] its next task starts with the
// receiver of the last one. n of 0 or less means
// [responses.DefaultMaxHandoffs], the one bound both fronts and
// agentturn/handoff default to.
func WithMaxHandoffs(n int) Option { return func(e *Executor) { e.maxHandoffs = n } }

// WithHoldForWatches keeps a task working while its agent watches an
// event source whose events may start a run (agentturn's Agent.Watch,
// with consent), as it does while the agent's tasks run: what the agent
// answers when an event wakes it reaches the caller as an update of the
// task. The task ends when the watches do (Agent.EndWatches), or is
// canceled, and its completed status then says which watches ended
// ([MetaWatchEnded]) in place of the last answer, which is in the task's
// artifacts, as every answer is. Off by default, a task ending with its agent's
// answer and its watches with it. A watch is taken on the task's agent,
// in [RecorderFor] for one, on the context it returns. See the package
// documentation's section on the agent's tasks.
//
// A blocking message/send then waits as long as a watch is open. An agent
// that stops for input while watching is parked and takes one of
// [WithMaxParked]'s places. A run stopped at its turn limit keeps
// watching.
func WithHoldForWatches() Option { return func(e *Executor) { e.holdWatches = true } }

// ErrTooManyHandoffs is front/responses' [responses.ErrTooManyHandoffs],
// which a task stopped at [WithMaxHandoffs]' bound fails with.
var ErrTooManyHandoffs = responses.ErrTooManyHandoffs

// WithHandoffTrim trims what the receiver of a [WithHandoff] switch
// sees, once, between the sender's run and the receiver's: fn is given
// the sender's configuration, the receiver's and the agent's
// transcript, and returns the one the receiver continues, set with
// Agent.SetTranscript, so what [WithRecorderFor] attached records the
// trim. It must be one the loop can continue (agentturn.CanContinue),
// or the task fails. The trim applies to the receiver's runs within the
// task and, under [WithTransfers], the receiver's later tasks: each
// starts from the conversation trimmed at every handoff the route finds
// in it (responses.TrimHandedOff), while the [ConversationStore] keeps
// the history whole, since the next task finds its agent by the
// transfer in it. agentturn/handoff's Team.Trim is one.
func WithHandoffTrim(fn func(ctx context.Context, from, to agentturn.Config, t agentturn.Transcript) agentturn.Transcript) Option {
	return func(e *Executor) { e.trim = fn }
}

// WithStart picks the configuration a task starts under from the
// conversation: the transcript the [ConversationStore] holds for the
// task's context ID with the message's items after it. A configuration
// it returns is used in place of the executor's, with the caller-owned
// tools offered under it as under the executor's own; false keeps the
// executor's. A configuration it returns is given the executor's
// ToolRecorder and ToolElicitor where it leaves them nil, as a
// [WithHandoff] receiver is given the sender's, so a call its hook
// holds is put to the same people. It is how the receiver of a handoff answers the
// conversation's later messages. The executor keeps no configuration
// between tasks, so the conversation, which holds the transfer call
// and its output, says who has it. A host whose handoff tools are
// named for their destination takes the last one that ran, with
// [HandedTo]: a call is a handoff only when its output is the
// transfer tool's own text, so one a guard withheld, a hook blocked or
// the tool failed on is not.
//
// The stored transcript holds only calls the model made, since a
// message may not carry a function_call, but the caller answers the
// calls to the tools it declares under [MetaCallerTools], and a
// declared tool may take any name the agent does not offer. Give the
// route to [WithTransfers] as well, which refuses a message declaring
// a tool the route takes, so no transfer's output is the caller's; fn
// alone cannot tell.
//
//	route := func(call *openresponses.FunctionCall) (agentturn.Config, string, bool) {
//		name := strings.TrimPrefix(call.Name, "transfer_to_")
//		cfg, ok := agents[name]
//		return cfg, transferText(name), ok
//	}
//	a2a.WithStart(func(_ context.Context, t agentturn.Transcript) (agentturn.Config, bool) {
//		return a2a.HandedTo(t, route)
//	})
//
// fn is also asked, with the stored conversation up to a pending call
// and nothing after it, which configuration made that call, when the
// conversation holds a pending call the caller does not own; it may
// be called several times for one message, so it must be a function of
// the transcript it is given alone, as [HandedTo] is, with no side
// effects and no reading of the message's items.
func WithStart(fn func(ctx context.Context, t agentturn.Transcript) (agentturn.Config, bool)) Option {
	return func(e *Executor) { e.start = fn }
}

// WithTransfers says the conversation's handoffs are the transfer
// calls route names, as [Handoffs] finds them. Without [WithStart] a
// task starts where the last of them left the conversation, as
// WithStart does with [HandedTo], the receiver given the executor's
// ToolRecorder and ToolElicitor where it has none of its own; with it, WithStart picks the start,
// in whichever order the two are given, and the rest of this option
// applies all the same. A message that declares a caller-owned tool
// route takes is refused as invalid params, as is one declaring a
// tool the agent offers, so a transfer is never answered by the
// caller. And the reasoning items of the stored transcript are
// attributed, with responses.Attribute, to the agents that had the
// conversation when they were produced, those before the first
// transfer to the executor's own configuration, so a request leaves
// out another model's reasoning, whose signature its provider
// refuses. Without it the
// stored reasoning items are of unknown origin and sent to whichever
// model runs; the ones produced within a task, the sender's before a
// [WithHandoff] switch included, are attributed either way.
func WithTransfers(route Route) Option {
	return func(e *Executor) {
		e.route = route
	}
}

// WithEndedTasks says which tasks of another owner end with the A2A task whose
// agent has them: ends reports true for one that is to be cancelled when that
// task ends or is canceled, or its parked agent is let go of. A task the agent's
// own tools run is cancelled in any case; one of a server the agent calls is
// left running without the option, as a command it started may be meant to be.
//
// A host whose agent has agents of its own names the tool that sends to them.
// Without that a cancel stops the first agent alone, and those it gave work to
// go on asking their models and calling tools for nobody. A cancel that their
// server refuses leaves them running too. The caller of a canceled task does not
// learn that, which A2A has no form for and which is not known yet when the
// task's status says canceled; the agent's record does
// (agentturn.BackgroundCancelRefused).
func WithEndedTasks(ends func(agentturn.KeptTask) bool) Option {
	return func(e *Executor) { e.ended = ends }
}

// New builds an executor for cfg.
func New(cfg agentturn.Config, opts ...Option) *Executor {
	e := &Executor{cfg: cfg, cancels: map[a2a.TaskID]context.CancelFunc{}, busy: map[string]*lease{}}
	for _, opt := range opts {
		opt(e)
	}
	if e.store == nil {
		e.store = &MemoryStore{}
	}
	if e.owners == nil {
		if o, ok := e.store.(Owners); ok {
			e.owners = o
		} else {
			e.owners = &MemoryOwners{}
		}
	}
	if e.escalate && e.auth == nil {
		// An approval lets a call run on the caller's word, so the
		// caller must be someone.
		panic("front/a2a: WithEscalation requires WithAuthenticator")
	}
	if e.auth != nil && e.auth.Scheme != nil && e.auth.Name == "" {
		// The card would lose the scheme, and a caller would not learn
		// what to send.
		panic("front/a2a: WithAuthenticator's Authenticator has a Scheme and no Name; name the scheme the card declares it under, such as \"bearer\"")
	}
	return e
}

// escalationStore is where the calls a task put to its caller are
// kept: the conversation store when it keeps them, else memory.
func (e *Executor) escalationStore() EscalationStore {
	if s, ok := e.store.(EscalationStore); ok {
		return s
	}
	return &e.escalations
}

// waitingStore is where the task each conversation waits on is kept:
// the conversation store when it keeps it, else memory.
func (e *Executor) waitingStore() WaitingStore {
	if s, ok := e.store.(WaitingStore); ok {
		return s
	}
	return &e.waiting
}

// Execute runs the loop for one message and translates the run into A2A
// events. It returns nil after a terminal or input-required status has
// been written; a returned error, including a failure to write an
// event, makes the SDK fail the task.
func (e *Executor) Execute(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue) error {
	if reqCtx.Message == nil {
		return fmt.Errorf("%w: message is required", a2a.ErrInvalidParams)
	}
	if e.server != nil && !e.server.take(reqCtx) {
		return ErrServerClosed
	}
	ctx, principal, err := e.authenticated(ctx)
	if err != nil {
		return err
	}
	if err := e.takeOwnership(ctx, principal, reqCtx.TaskID, reqCtx.ContextID); err != nil {
		return err
	}
	ctx = e.fromCaller(ctx, principal, reqCtx.Message, reqCtx.TaskID)
	approvals, rest, err := approvalsOf(reqCtx.Message)
	if err != nil {
		return fmt.Errorf("%w: %w", a2a.ErrInvalidParams, err)
	}
	if len(approvals) > 0 && !e.escalate {
		return fmt.Errorf("%w: the message carries approvals, and this agent puts no call to its caller", a2a.ErrInvalidParams)
	}
	if err := e.checkChosen(ctx, principal, approvals); err != nil {
		return fmt.Errorf("%w: %w", a2a.ErrInvalidParams, err)
	}
	prompts, err := ItemsFromMessage(rest)
	if err != nil {
		return fmt.Errorf("%w: %w", a2a.ErrInvalidParams, err)
	}
	if len(prompts) == 0 && len(approvals) == 0 {
		return fmt.Errorf("%w: message has no usable parts", a2a.ErrInvalidParams)
	}
	for i, item := range prompts {
		// A call is the agent's to make. One a caller wrote would sit in
		// the stored conversation as the agent's, a transfer WithStart
		// reads as a handoff among them; only an output answering a
		// pending call has a use in a message.
		if _, ok := item.(*openresponses.FunctionCall); ok {
			return fmt.Errorf("%w: item %d is a function_call; a message may carry function_call_output items answering pending calls, never a call", a2a.ErrInvalidParams, i)
		}
	}
	declared, err := callerTools(reqCtx.Message)
	if err != nil {
		return fmt.Errorf("%w: %w", a2a.ErrInvalidParams, err)
	}
	// The conversation is loaded, run and saved by one task at a time:
	// a second task on the same context ID would run on a stale
	// transcript, one save would drop the other's turn, and two
	// recorders would write one record at once. The second is refused
	// rather than made to wait, so a caller is not left holding a task
	// it cannot see, and a served agent that sends to its own
	// conversation fails instead of waiting on itself.
	//
	// The run's context is not the request's: it lives on its own, so an
	// agent left waiting for its caller's answer (parked) keeps the
	// record attached and its work running after the request is over.
	// While this message runs the request's end is the run's, as it
	// always was.
	runCtx, cancelRun := context.WithCancelCause(context.WithoutCancel(ctx))
	cancel := context.CancelFunc(func() { cancelRun(nil) })
	untie := context.AfterFunc(ctx, func() { cancelRun(context.Cause(ctx)) })
	// untiePk does the same for the run of a parked agent, once it is
	// this message's.
	var untiePk func() bool
	stopTies := func() {
		untie()
		if untiePk != nil {
			untiePk()
		}
	}
	defer stopTies()
	cl, pk, err := e.claim(reqCtx.ContextID, reqCtx.TaskID, cancel)
	for ending := (*parkEnding)(nil); errors.As(err, &ending); cl, pk, err = e.claim(reqCtx.ContextID, reqCtx.TaskID, cancel) {
		// The bound is ending the conversation's park: the answer waits
		// for the record to be let go of, and goes the way an answer
		// does after a restart. Or a cancel of the task is settling its
		// calls, and the claim then finds the task canceled.
		select {
		case <-ending.done:
		case <-ctx.Done():
			cancel()
			return context.Cause(ctx)
		}
	}
	if errors.Is(err, errCanceled) {
		// A cancel ended the task after the SDK let this message through
		// and settled the conversation: the task stays canceled.
		cancel()
		_ = e.finish(context.WithoutCancel(ctx), reqCtx, q, a2a.TaskStateCanceled, nil)
		return nil
	}
	if err != nil {
		cancel()
		return err
	}
	// kept is the park this message leaves behind when it ends: the one
	// it took, until the answer it carries is the run's, and the agent it
	// parks itself.
	kept := pk
	// handedOff says the agent, its record and its tasks were left to
	// kept, so the cleanup below leaves them.
	handedOff := false
	leave := sync.OnceFunc(func() {
		// The request ends when this message does, and must not end a
		// run that outlives it.
		stopTies()
		if kept != nil {
			if !cl.free(kept) {
				// Ended with the conversation still held, so no message
				// attaches a record beside the one being let go of.
				kept.end()
				cl.free(nil)
			}
			return
		}
		cl.free(nil)
		cancel()
	})
	defer leave()
	transcript, err := e.store.Load(ctx, reqCtx.ContextID)
	if err != nil {
		return fmt.Errorf("load conversation %q: %w", reqCtx.ContextID, err)
	}
	// A task started under another configuration, the receiver the
	// conversation was handed to, puts its questions and records its
	// tools' writes where the executor's own does, as a WithHandoff
	// switch within a task does (#234).
	start := inherit(e.startFor(runCtx, slices.Concat(transcript, prompts)), e.cfg)
	caller := slices.Concat(e.callerTools, declared)
	callers := callerNames(caller)
	// offered is what the task's configuration reads the caller-owned
	// tools from: the parked agent's own, or one for the agent built here.
	var offered *offeredTools
	// The calls this task put to its caller, which an approval may run
	// as the policy decided; any other pending call of the agent's own
	// is dropped below, as one the caller cannot answer.
	var escalated []Escalated
	asked := map[string]Escalated{}
	if e.escalate {
		all, err := e.escalationStore().LoadEscalated(ctx, reqCtx.ContextID)
		if err != nil {
			return fmt.Errorf("load escalated calls of %q: %w", reqCtx.ContextID, err)
		}
		for _, c := range all {
			if c.Call != nil && c.Task == string(reqCtx.TaskID) {
				escalated = append(escalated, c)
				asked[c.Call.CallID] = c
			}
		}
	}
	transcript, closed := e.closeOwnPending(runCtx, transcript, caller, asked)
	for _, item := range prompts {
		if fco, ok := item.(*openresponses.FunctionCallOutput); ok && closed[fco.CallID] != "" {
			// The message answers a call the caller can never answer,
			// one to the agent's own tool, which is closed above; a
			// message that does not answer it goes on without it.
			return fmt.Errorf("%w: function_call_output %q answers a call to %q, the agent's own tool, which the caller cannot answer", a2a.ErrInvalidParams, fco.CallID, closed[fco.CallID])
		}
	}
	if len(unanswered(transcript)) == 0 {
		for _, item := range prompts {
			if fco, ok := item.(*openresponses.FunctionCallOutput); ok {
				// Nothing is pending: the call has its output already, a
				// cancel's refusal say, and a second would make the
				// conversation an invalid input.
				return fmt.Errorf("%w: function_call_output %q answers no pending call", a2a.ErrInvalidParams, fco.CallID)
			}
		}
	}
	if err := checkAnswers(transcript, prompts, approvals, asked); err != nil {
		// A follow-up that does not answer the pending calls leaves the
		// task where it was, input-required, with the calls repeated
		// and the rule stated; failing the task would make it
		// unrecoverable. The task is the one the conversation waits on,
		// and the conversation is free before the caller sees the status,
		// so a cancel that follows it settles the calls. With no call to
		// repeat, an approval sent outside the task it answers, the
		// conversation still waits on the task it did, whose calls a
		// cancel of this one must not settle.
		pending := unanswered(transcript)
		if len(pending) > 0 {
			if err := e.waitingStore().SaveWaiting(ctx, reqCtx.ContextID, string(reqCtx.TaskID)); err != nil {
				return fmt.Errorf("save the task %q waits on: %w", reqCtx.ContextID, err)
			}
		}
		leave()
		return e.inputRequired(ctx, reqCtx, q, pending, err.Error(), escalated, nil)
	}
	if err := e.checkDeclared(runCtx, declared, start); err != nil {
		return fmt.Errorf("%w: %w", a2a.ErrInvalidParams, err)
	}
	// The message is taken: the conversation has moved on to this task,
	// and the agent another task left waiting is not answered any more.
	// One refused above leaves it waiting.
	for _, o := range e.takeOthers(reqCtx.ContextID, reqCtx.TaskID) {
		o.end()
	}
	// The answers this message makes to the calls the conversation waits
	// on, which resume the agent a task left parked.
	var answers []agentturn.Answer
	if len(approvals) > 0 || pk != nil {
		answers = answersOf(prompts, approvals, escalated, asked, principal)
	}
	if pk != nil && !samePending(pk.agent.State().Pending, answers) {
		// The parked agent waits on other calls than these answers
		// answer: the conversation is answered as after a restart, by a
		// new agent, and the parked one's work ends with it.
		// Registered first, so a cancel from here on finds this run and
		// one before it shows on the park's context.
		cl.register(cancel)
		if pk.ctx.Err() != nil {
			cancel()
		}
		kept = nil
		pk.end()
		pk = nil
	}
	var agent *agentturn.Agent
	var detach func()
	var quarantined *agentturn.QuarantineSet
	var rt *running
	// parkCtx is the context the agent's record lives in.
	var parkCtx context.Context
	// closing says the agent's tasks are owed an end when this message
	// leaves without handing them to a park.
	closing := false
	defer func() {
		if closing {
			e.closeTasks(runCtx, agent)
		}
		if detach != nil && !handedOff {
			detach()
		}
	}()
	if pk != nil {
		// The answer goes to the agent the task left waiting, with its
		// record, its tasks and its context: the run is the park's, under
		// this message's trigger and principal, and the request's end is
		// its end for as long as this message runs.
		kept = nil
		agent, detach, quarantined, offered, parkCtx = pk.agent, pk.detach, pk.quarantined, pk.caller, pk.ctx
		cancel = pk.cancel
		untiePk = context.AfterFunc(ctx, func() { pk.cancelCause(context.Cause(ctx)) })
		untie()
		cancelRun(nil)
		runCtx = pk.ctx
		if t := agentturn.TriggerFromContext(ctx); t.Kind != "" {
			runCtx = agentturn.ContextWithTrigger(runCtx, t)
		}
		if e.auth != nil {
			runCtx = ContextWithPrincipal(runCtx, principal)
		}
		closing = true
		if !sameTools(offered.list(), caller) {
			// This message declares other tools than the task did: they
			// are what the answered run offers. A configuration that
			// reads the list already sees them; one built with no list is
			// wrapped as it stands, so what the host set on the agent
			// stays.
			offered.set(caller)
			if !offered.isWrapped() {
				if err := agent.SetConfig(e.runConfig(agent.Config(), offered)); err != nil {
					return fmt.Errorf("set the configuration of task %q: %w", reqCtx.TaskID, err)
				}
			}
		}
		if e.deliverBusy {
			rt = e.track(runCtx, reqCtx.TaskID, reqCtx.ContextID, agent, redelivererFrom(runCtx), true)
			defer e.untrack(reqCtx.TaskID)
		}
	} else {
		var models agentturn.ReasoningModels
		if e.route != nil {
			models = responses.Attribute(transcript, e.cfg, Handoffs(transcript, e.route))
		}
		// The agent sees the conversation trimmed as each handoff's trim
		// left it, the receiver's later tasks included (#276); the store
		// keeps it whole, for the route to find the handoffs in.
		seen := transcript
		if e.route != nil && e.trim != nil {
			seen = responses.TrimHandedOff(runCtx, transcript, e.cfg, e.route, e.trim)
		}
		// What an earlier task quarantined stays out of this one's requests:
		// the set is the conversation's, bound to the transcript as loaded.
		quarantined = e.quarantineFor(reqCtx.ContextID, seen)
		// The task's first run is the message's: an event of a source
		// RecorderFor has the agent watch starts none before it, which
		// would not be relayed, and would refuse the message's own.
		opts := []agentturn.Option{agentturn.WithTranscript(seen), agentturn.WithReasoningModels(models), agentturn.WithQuarantineSet(quarantined), agentturn.WithPersonMessages(e.heardIn(reqCtx.ContextID, seen)), agentturn.WithHostFirstRun()}
		if len(approvals) > 0 {
			// The calls the last run deferred, the caller's and the escalated
			// ones alike, were never handed to a tool; an escalated one
			// carries the decision the policy made about it, its note
			// included, which the loop says when the approval releases it.
			var seeded []agentturn.PendingCall
			for _, c := range escalated {
				seeded = append(seeded, agentturn.PendingCall{Call: c.Call, Reason: agentturn.PendingDeferred, Decision: c.Decision})
			}
			opts = append(opts, agentturn.WithPending(seeded))
		}
		offered = newOfferedTools(caller)
		agent = agentturn.New(e.runConfig(start, offered), opts...)
		// What Tell writes through, one for the agent, which a park keeps.
		// RecorderFor's context has it, so a run of a source it watches does.
		tl := &teller{}
		runCtx = context.WithValue(runCtx, tellerKey{}, tl)
		tl.run = runCtx
		if e.recorderFor != nil {
			rctx, d, err := e.recorderFor(runCtx, reqCtx.ContextID, agent)
			if d != nil {
				detach = sync.OnceFunc(d)
			}
			if err == nil && rctx == nil {
				err = errors.New("RecorderFor returned a nil context")
			}
			if err != nil {
				return fmt.Errorf("record conversation %q: %w", reqCtx.ContextID, err)
			}
			runCtx = rctx
		}
		parkCtx = runCtx
		if e.deliverBusy {
			// Tracked once the record is attached, so a steer, and one the
			// last task left owed, goes through what records it.
			rt = e.track(runCtx, reqCtx.TaskID, reqCtx.ContextID, agent, redelivererFrom(runCtx), false)
			defer e.untrack(reqCtx.TaskID)
		}
	}
	if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, nil)); err != nil {
		return err
	}
	if agent.Config().BeforeRelease != nil {
		// It answers the calls held beside the asked ones itself.
		answers = withoutReleases(answers, escalated)
	}
	undecided := ""
	run := func(ctx context.Context) (*agentturn.RunEnd, error) { return agent.Prompt(ctx, prompts...) }
	if len(approvals) > 0 || pk != nil {
		run = func(ctx context.Context) (*agentturn.RunEnd, error) {
			next, err := agent.Resume(ctx, answers...)
			if !errors.Is(err, agentturn.ErrNotReleased) {
				return next, err
			}
			if ctx.Err() != nil {
				return &agentturn.RunEnd{Reason: agentturn.ReasonAborted, Err: context.Cause(ctx)}, nil
			}
			// Nothing ran: the task waits on, as before the answer.
			log.Error(ctx, "agentturn: Config.BeforeRelease failed; the task waits for its answer again", err, "task", reqCtx.TaskID, "context", reqCtx.ContextID)
			undecided = UndecidedText
			return &agentturn.RunEnd{Reason: agentturn.ReasonInputRequired, Pending: agent.State().Pending}, nil
		}
	}
	// Tell writes to this message's queue while the run goes and to none
	// after, so no message follows the status that ends the execution.
	// None, and nothing to open, on a context RecorderFor did not derive
	// from the one it was given.
	tl, _ := runCtx.Value(tellerKey{}).(*teller)
	tl.use(ctx, q, reqCtx)
	defer tl.use(ctx, nil, nil)
	out := e.relay(ctx, runCtx, cancel, reqCtx, q, agent, run, offered, rt, e.originsFor(ctx, runCtx, principal))
	out.undecided = undecided
	if r := out.end.Reason; out.writeErr == nil && (r == agentturn.ReasonDone || r == agentturn.ReasonStopped) {
		if cl.answered() {
			// Until the task's status is written, below, or the A2A server is
			// given the error that fails the task.
			defer cl.concluded()
		} else {
			// A cancel found the run as it answered, and has said that the
			// task is canceled: so it is. The answer stays in the
			// conversation, as it is on the record.
			end := *out.end
			end.Reason = agentturn.ReasonAborted
			out.end = &end
		}
	}
	tl.use(ctx, nil, nil)
	if e.holdWatches {
		// Read before closeTasks ends the watches still open.
		out.watchEnded = watchEndedText(agent)
	}
	// A run that stopped for the caller's answer while the agent's tasks
	// are in motion leaves the agent parked, tasks and record with it;
	// any other end closes the tasks with the task.
	keep := out.end.Reason == agentturn.ReasonInputRequired && out.writeErr == nil && e.parkBound() > 0 && e.inMotion(runCtx, agent, reqCtx.ContextID)
	closing = true
	if !keep {
		closing = false
		e.closeTasks(runCtx, agent)
	}
	e.keepQuarantine(reqCtx.ContextID, quarantined)
	e.keepHeard(reqCtx.ContextID, agent.PersonMessages())
	// Before the record lets go of the session, and before the conversation
	// is stored.
	if isCut(out.end.Reason) && e.answerCut(runCtx, agent, &out) && detach != nil {
		// What hangs may hold what the detach waits for.
		d := detach
		detach = func() { go d() }
	}
	if err := e.persist(ctx, reqCtx.ContextID, transcript, out); err != nil {
		return err
	}
	if out.writeErr != nil {
		// The run was cut short because an event could not be written;
		// the AgentExecutor contract is to return that error, not to
		// report the task as canceled.
		return out.writeErr
	}
	escalated = nil
	if e.escalate {
		if out.end.Reason == agentturn.ReasonInputRequired {
			for _, p := range out.end.Pending {
				// Only a call the policy deferred, with the decision
				// that did, is the caller's to approve or held beside
				// one; anything else of the agent's own is never run on
				// the caller's word.
				if p.Call != nil && !callers[p.Call.Name] && p.Reason == agentturn.PendingDeferred && p.Decision != nil {
					escalated = append(escalated, Escalated{Task: string(reqCtx.TaskID), Call: p.Call, Decision: p.Decision})
				}
			}
		}
		if err := e.escalationStore().SaveEscalated(ctx, reqCtx.ContextID, escalated); err != nil {
			return fmt.Errorf("save escalated calls of %q: %w", reqCtx.ContextID, err)
		}
	}
	waiting := ""
	if out.end.Reason == agentturn.ReasonInputRequired {
		waiting = string(reqCtx.TaskID)
	}
	if err := e.waitingStore().SaveWaiting(ctx, reqCtx.ContextID, waiting); err != nil {
		return fmt.Errorf("save the task %q waits on: %w", reqCtx.ContextID, err)
	}
	// The run is over and stored. The record lets go of the session and
	// the conversation is free before the caller can see the task's
	// status, so a cancel that follows the status finds no run and
	// settles what the run left; detaching first keeps two recorders off
	// one session.
	if closing {
		// The agent stays parked, with its tasks and its record, unless
		// the run's context ended on the way: an agent with no one to
		// answer for it goes with the task.
		stopTies()
		if runCtx.Err() == nil {
			if pk == nil {
				pk = &parked{e: e, task: reqCtx.TaskID, contextID: reqCtx.ContextID, agent: agent, ctx: parkCtx, cancel: cancel,
					cancelCause: cancelRun, detach: detach, quarantined: quarantined, caller: offered,
					ended: make(chan struct{})}
			}
			// A new question, so a new bound.
			pk.deadline = time.Time{}
			kept, handedOff, closing = pk, true, false
		} else {
			closing = false
			e.closeTasks(runCtx, agent)
		}
	}
	if detach != nil && !handedOff {
		detach()
	}
	leave()
	return e.conclude(ctx, reqCtx, q, out, escalated)
}

// answersOf is what the message's answers say to the calls its task's
// conversation waits on: the function_call_output items it carries, the
// approvals it carries as the caller's decisions, and the policy's
// release of each call it held beside one the caller is asked about.
func answersOf(prompts openresponses.Items, approvals []Approval, escalated []Escalated, asked map[string]Escalated, principal string) []agentturn.Answer {
	answers := make([]agentturn.Answer, 0, len(prompts)+len(approvals))
	for _, item := range prompts {
		if fco, ok := item.(*openresponses.FunctionCallOutput); ok {
			answers = append(answers, agentturn.Output(fco))
		}
	}
	for _, a := range approvals {
		answers = append(answers, a.answer(asked[a.CallID], principal))
	}
	// A held call is released by the policy whatever the caller
	// answered the call it was held beside: a refusal refuses that
	// call alone, as a plain refusal does in the primary's loop
	// (agentpolicy's Engine.Release), where only an answer that ends
	// the turn refuses the calls held beside it. The caller's
	// refusal here does not end the run.
	for _, c := range escalated {
		if !c.asked() {
			answers = append(answers, c.release())
		}
	}
	return answers
}

// withoutReleases is answers without those of the calls escalated holds
// beside an asked one.
func withoutReleases(answers []agentturn.Answer, escalated []Escalated) []agentturn.Answer {
	return slices.DeleteFunc(answers, func(a agentturn.Answer) bool {
		return slices.ContainsFunc(escalated, func(c Escalated) bool { return !c.asked() && c.Call.CallID == a.CallID })
	})
}

// quarantineFor returns the set a task's agent builds under: what the
// conversation's earlier tasks quarantined, bound to t, the transcript
// the task loaded.
func (e *Executor) quarantineFor(contextID string, t agentturn.Transcript) *agentturn.QuarantineSet {
	e.mu.Lock()
	held := e.quarantines[contextID]
	e.mu.Unlock()
	if held == nil {
		held, _ = agentturn.NewQuarantineSet()
	}
	return held.Bind(t)
}

// keepQuarantine adds to the conversation's set what the task's set,
// from quarantineFor, holds beyond it, one copy of each item: what the
// task's hooks and tools quarantined, and what a recorder attached to
// its agent found quarantined in the record.
func (e *Executor) keepQuarantine(contextID string, task *agentturn.QuarantineSet) {
	if len(task.Items()) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	held := e.quarantines[contextID]
	if held == nil {
		held, _ = agentturn.NewQuarantineSet()
		if e.quarantines == nil {
			e.quarantines = map[string]*agentturn.QuarantineSet{}
		}
		e.quarantines[contextID] = held
	}
	held.Merge(task)
}

// heardIn returns the messages of t, the transcript a task loaded, that the
// conversation's earlier agents knew as the caller's own
// (agentturn.PersonMessages), so the next one's folds keep them as theirs did.
// They are known by what they say: a store may decode the transcript afresh. One
// that t holds more often than the caller said it, as when a host's note has the
// same words, is nobody's: which copy is whose cannot be told.
func (e *Executor) heardIn(contextID string, t agentturn.Transcript) agentturn.PersonMessages {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := agentturn.PersonMessages{}
	if len(e.heard[contextID]) == 0 {
		return out
	}
	saying := map[[sha256.Size]byte][]*openresponses.Message{}
	for _, item := range t {
		if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser {
			words := wordsOf(m)
			saying[words] = append(saying[words], m)
		}
	}
	for words, times := range e.heard[contextID] {
		if len(saying[words]) <= times {
			for _, m := range saying[words] {
				out[m] = true
			}
		}
	}
	return out
}

// keepHeard adds m, what a task's agent knows of its caller's messages, those of
// the tasks before it among them, to the conversation's.
func (e *Executor) keepHeard(contextID string, m agentturn.PersonMessages) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.heard == nil {
		e.heard = map[string]map[[sha256.Size]byte]int{}
	}
	if e.heard[contextID] == nil && len(m) > 0 {
		e.heard[contextID] = map[[sha256.Size]byte]int{}
	}
	said := map[[sha256.Size]byte]int{}
	for msg := range m {
		said[wordsOf(msg)]++
	}
	for words, times := range said {
		e.heard[contextID][words] = max(times, e.heard[contextID][words])
	}
}

// wordsOf is the hash of what m says, whatever ID or status a store gave it.
func wordsOf(m *openresponses.Message) [sha256.Size]byte {
	said := *m
	said.ID, said.Status = "", ""
	data, _ := json.Marshal(&said)
	return sha256.Sum256(data)
}

// errCanceled is what claim returns for a task a cancel ended with no
// run active.
var errCanceled = errors.New("task cancelled")

// claimed is a conversation a task holds: marked busy, with the task's
// run registered for a cancel to find.
type claimed struct {
	e         *Executor
	contextID string
	task      a2a.TaskID
	// freed says free has let go of the conversation; e.mu guards it.
	freed bool
}

// free lets go of the conversation and the run's registration, once
// however often it is called, and with park leaves that agent parked
// under the task in the same step, so a message that answers it finds
// it from the moment the conversation is free. It reports false, and
// keeps hold of the conversation, when park cannot be kept, because its
// context has ended, as many agents as may be are parked already or the
// executor is closed: the caller ends it and then calls free(nil).
func (c *claimed) free(park *parked) bool {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.freed {
		return true
	}
	if park != nil {
		if c.e.closed || park.ctx.Err() != nil || !park.admitted && c.e.parkFull() {
			return false
		}
		park.admitted = true
		if c.e.parks == nil {
			c.e.parks = map[a2a.TaskID]*parked{}
			c.e.unended = map[*parked]struct{}{}
		}
		c.e.parks[c.task] = park
		c.e.unended[park] = struct{}{}
		park.watch()
	}
	c.freed = true
	c.e.letGo(c.contextID)
	delete(c.e.cancels, c.task)
	return true
}

// answered notes that the task's run ended with an answer, which a cancel from
// here on does not undo, until concluded. It reports false when a cancel came
// before, which stands.
func (c *claimed) answered() bool {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if held := c.e.busy[c.contextID]; held != nil && held.canceled {
		return false
	}
	if c.e.answered == nil {
		c.e.answered = map[a2a.TaskID]bool{}
	}
	c.e.answered[c.task] = true
	return true
}

// concluded ends what answered began: the task's end is with the A2A server.
func (c *claimed) concluded() {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	delete(c.e.answered, c.task)
}

// takeOthers takes out of the registry the parks of the conversation's
// other tasks, for the caller, which holds the conversation, to end.
func (e *Executor) takeOthers(contextID string, task a2a.TaskID) []*parked {
	e.mu.Lock()
	defer e.mu.Unlock()
	var others []*parked
	for id, p := range e.parks {
		if p.contextID == contextID && id != task {
			delete(e.parks, id)
			others = append(others, p)
		}
	}
	return others
}

// register makes cancel the cancel of the task's run.
func (c *claimed) register(cancel context.CancelFunc) {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	c.e.cancels[c.task] = cancel
}

// claim marks the conversation busy and registers cancel as the task's
// run, in one step, so a cancel of the task finds the run from the
// moment it holds the conversation. It returns what undoes both, the
// error a message on a busy conversation gets, or errCanceled for the
// task a cancel last ended in the conversation with no run active,
// whose mark it then removes.
//
// A park of the task, the agent a question left waiting with its
// background work, is taken in the same step, and with it the run's
// cancel in place of cancel, since the agent's run is under the park's
// context. The parks of the conversation's other tasks are left until the
// message is taken ([Executor.takeOthers]).
func (e *Executor) claim(contextID string, task a2a.TaskID, cancel context.CancelFunc) (c *claimed, taken *parked, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cancels == nil {
		e.cancels = map[a2a.TaskID]context.CancelFunc{}
	}
	if held := e.busy[contextID]; held != nil {
		if held.ending || task != "" && held.canceling == task {
			return nil, nil, &parkEnding{held.done}
		}
		return nil, nil, e.busyError(contextID, held.task)
	}
	if mark, ok := e.canceled[contextID]; ok {
		// The mark serves one message that was on its way, or the
		// conversation has moved on to another task.
		delete(e.canceled, contextID)
		if mark.task == task {
			return nil, nil, errCanceled
		}
	}
	if p := e.parks[task]; p != nil && p.contextID == contextID {
		delete(e.parks, task)
		taken = p
		// The agent is the task's run now, and not Close's to end.
		delete(e.unended, p)
		taken.unwatch()
		cancel = taken.cancel
	}
	e.take(contextID).task = task
	e.cancels[task] = cancel
	return &claimed{e: e, contextID: contextID, task: task}, taken, nil
}

// busyError refuses a message to a conversation that open holds, and names
// it. Execute has made the conversation the sender's before it claims it
// (takeOwnership), as it did for the open task, so both are one principal's.
func (e *Executor) busyError(contextID string, open a2a.TaskID) error {
	cause := fmt.Errorf("%w: %w", a2a.ErrInvalidRequest, ErrConversationBusy)
	if open == "" {
		// A cancel holds it, and the task it ends takes no message.
		return a2a.NewError(cause, fmt.Sprintf("context %q has a task in flight; send again once it has ended", contextID))
	}
	instead := "send again once it has ended"
	if e.deliverBusy {
		instead = "send to that task, with its ID as the message's task, or send again once it has ended"
	}
	return a2a.NewError(cause, fmt.Sprintf("context %q has a task in flight, %q; %s", contextID, open, instead)).
		WithDetails(map[string]any{DetailBusyTask: string(open)})
}

// outcome is what relay reports about a run.
type outcome struct {
	// end is the last run's end; items holds what every run appended,
	// the sender's and each receiver's after a handoff.
	end   *agentturn.RunEnd
	items openresponses.Items
	// results are the tool_end events of the last run's last batch.
	results  []*agentturn.ToolEnd
	lastText string
	// writeErr is the first failure to write an event to the queue; it
	// aborted the run.
	writeErr error
	// bounded says the task stopped at WithMaxHandoffs' bound, with a
	// handoff left untaken.
	bounded error
	// watchEnded is the line a completed status says of the watches that
	// ended, "" for none.
	watchEnded string
	// heldEnd is end as it stood at the last held status, whose caller
	// that run's answer was given to.
	heldEnd *agentturn.RunEnd
	// undecided is [UndecidedText] when no run answered the message, whose
	// answers the agent's BeforeRelease failed on.
	undecided string
	// cut is what each call a failed or aborted run left without an output
	// is answered with, and notes what waited on those calls.
	cut   []agentturn.Answer
	notes []agentturn.Note
	// origin is that of the last item the model wrote, and outputs those of
	// the calls' outputs, by call ID; both nil where origins do not cross.
	origin  map[string]any
	outputs map[string]map[string]any
}

// unsaid is a message of the model's not on the task yet.
type unsaid struct {
	text   string
	item   openresponses.Item
	origin map[string]any
	// ctx is that of the event the item ended with, naming its run.
	ctx context.Context
}

// relay prompts the agent and writes its assistant text to the task from a
// subscriber, after whatever RecorderFor subscribed. An artifact is what a
// run answers with, so a message is held until the run shows what it was:
// text a tool of the model's is then run after is progress, the message of a
// working status of its own, and any other is an artifact of its own, whole, written
// by the next turn or the run's end. A withheld or replaced message is taken
// as an OutputGuard left it, and an aborted run writes nothing more, since
// its canceler may have settled the task. It
// continues it under each configuration WithHandoff returns, and,
// under [WithDeliverWhileBusy], while a steer a caller delivered into
// the task is still queued after a run, as a delivery's own continue
// would. After a run that ended with an answer it waits while the
// agent's tasks are in motion and follows the runs their late results
// start (hold). A failed write aborts the run through cancel and is reported
// on the outcome; the run's own end and error are reported alongside.
func (e *Executor) relay(ctx, runCtx context.Context, cancel context.CancelFunc, reqCtx *a2asrv.RequestContext, q eventqueue.Queue, agent *agentturn.Agent, run func(context.Context) (*agentturn.RunEnd, error), offered *offeredTools, rt *running, from *origins) outcome {
	var out outcome
	// unwritten are the messages of the run not on the task yet.
	var unwritten []unsaid
	tl, _ := runCtx.Value(tellerKey{}).(*teller)
	// mu guards unwritten and what the subscriber keeps on out: a late result
	// or an event may start a run while relay reads how the last one ended.
	var mu sync.Mutex
	fail := func(err error) {
		if out.writeErr == nil {
			out.writeErr = err
		}
		cancel()
	}
	// each writes what is unwritten, a message at a time with its origin.
	each := func(write func(text string, origin map[string]any) error) {
		for _, m := range unwritten {
			if m.origin == nil {
				// Recorded since, once its stream had named the response.
				m.origin = from.of(m.ctx, m.item)
			}
			if err := write(m.text, m.origin); err != nil {
				fail(err)
			}
		}
		unwritten = nil
	}
	// answered writes what is unwritten as the run's answers.
	answered := func() {
		each(func(text string, origin map[string]any) error { return writeArtifact(ctx, q, reqCtx, text, origin) })
	}
	ends := &runEnds{wake: make(chan struct{}, 1)}
	if rt != nil {
		rt.mu.Lock()
		rt.wake = ends.wake
		rt.mu.Unlock()
	}
	// over is set once the outcome is given: a run a late result or an event
	// starts after that is none of the task's, and is ended with the agent.
	over := false
	done := func() outcome {
		mu.Lock()
		defer mu.Unlock()
		over = true
		return out
	}
	unsubscribe := agent.Subscribe(func(ectx context.Context, ev agentturn.Event) error {
		mu.Lock()
		defer mu.Unlock()
		if over {
			return nil
		}
		switch ev := ev.(type) {
		case *agentturn.RunEnd:
			// The canceler of an aborted run may have settled the task.
			if ev.Reason == agentturn.ReasonAborted {
				unwritten = nil
			}
			answered()
			ends.add(ev)
		case *agentturn.RunStart, *agentturn.TurnStart:
			// Another turn with no tool run since: a steer, a refused call.
			answered()
			// The status's text is the last answer's alone.
			out.lastText, out.results = "", nil
		case *agentturn.ToolDispatch:
			// A tool of the model's runs: what it said first was progress.
			if ev.Parent != "" || len(unwritten) == 0 {
				return nil
			}
			out.lastText = ""
			each(func(text string, origin map[string]any) error {
				msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: text})
				setOrigin(msg, origin)
				return q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, msg))
			})
		case *agentturn.ToolEnd:
			if ev.Parent == "" {
				out.results = append(out.results, ev)
			}
		case *agentturn.ItemEnd:
			ectx := agentturn.ContextWithRunID(ectx, ev.RunID)
			switch item := ev.Item.(type) {
			case *openresponses.FunctionCall:
				out.origin = from.of(ectx, item)
				tl.wrote(item.CallID, out.origin)
			case *openresponses.FunctionCallOutput:
				if o := from.of(ectx, item); o != nil {
					if out.outputs == nil {
						out.outputs = map[string]map[string]any{}
					}
					out.outputs[item.CallID] = o
				}
			}
			// A hidden or copied message a hook added is not said to the caller.
			if m, ok := ev.Item.(*openresponses.Message); ok && m.Role == openresponses.RoleAssistant && !ev.Hidden && !ev.Copied {
				out.lastText, out.origin = m.Text(), from.of(ectx, m)
				if text := messageText(m); text != "" {
					unwritten = append(unwritten, unsaid{text: text, item: m, origin: out.origin, ctx: ectx})
				}
			}
		}
		return nil
	})
	defer unsubscribe()
	// held tells the caller the task waits on n tasks of its agent, and
	// on what it watches.
	held := func(n, watches int) {
		out.heldEnd = out.end
		msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: heldText(n, watches)})
		meta := map[string]any{"tasks": float64(n)}
		if watches > 0 {
			meta["watches"] = float64(watches)
		}
		msg.SetMeta(MetaHeld, meta)
		if err := q.Write(ctx, a2a.NewStatusUpdateEvent(reqCtx, a2a.TaskStateWorking, msg)); err != nil {
			mu.Lock()
			defer mu.Unlock()
			fail(err)
		}
	}
	end, err := run(runCtx)
	limit := e.maxHandoffs
	if limit <= 0 {
		limit = responses.DefaultMaxHandoffs
	}
	for handoffs := 0; ; {
		if end == nil {
			// The run never started: a misuse the loop refused before
			// any event, which fails the task as a run would.
			end = &agentturn.RunEnd{Reason: agentturn.ReasonError, Err: err}
		}
		ends.drop(end)
		out.end = end
		out.items = append(out.items, end.Items...)
		mu.Lock()
		failed, results := out.writeErr != nil, out.results
		mu.Unlock()
		if failed {
			e.outstanding(rt, nil)
			return done()
		}
		var next agentturn.Config
		ok := false
		if e.handoff != nil && terminated(end) {
			next, ok = e.handoff(runCtx, end, results)
		}
		if !ok {
			var more bool
			if end, err, more = e.settleTask(runCtx, agent, rt, ends, end, &out, held); !more {
				return done()
			}
			continue
		}
		if handoffs == limit {
			// The caller is told, not answered with the transfer's
			// text: the agents handed the task back and forth.
			out.bounded = fmt.Errorf("%w: the agents handed the task on %d times and %s would hand it to %s again; stopped", ErrTooManyHandoffs, limit, agent.Config().Name, next.Name)
			if agent.State().Steering > 0 {
				// A delivery waiting on the agent is taken in one run
				// under the configuration it holds, whose own transfer
				// is not followed, before the task fails (#290).
				if end, _ = agent.Continue(runCtx); end != nil {
					out.end = end
					out.items = append(out.items, end.Items...)
				}
			}
			e.outstanding(rt, nil)
			return done()
		}
		handoffs++
		prev := agent.Config()
		if e.trim != nil {
			if err = agent.SetTranscript(e.trim(runCtx, prev, next, agent.State().Transcript)); err != nil {
				end = nil
				continue
			}
		}
		// The receiver inherits what the sender's configuration holds
		// before the run's hook is built, so the hook's fallback
		// elicitor is the inherited one.
		cfg := e.runConfig(inherit(next, prev), offered)
		if err = agent.SetConfig(cfg); err == nil {
			handed := agentturn.ContextWithTrigger(runCtx, agentturn.Trigger{Kind: "handoff", Ref: prev.Name})
			if agentturn.CanContinue(agent.State().Transcript) {
				end, err = agent.Continue(handed)
			} else {
				// The trim left a model output last: the note is the
				// receiver's input, so the run appends it, the store
				// and a recorder keep it, and a later task's trim of
				// the history adds none (#276).
				end, err = agent.Prompt(handed, responses.HandoffNote(responses.TransferName(results), prev, next))
			}
		} else {
			end = nil
		}
	}
}

// settleTask is what relay does after a run of the task's agent that no
// handoff follows, which ended with end: it reports the end of the next
// run of the task with more true, or more false when the task is over,
// with out as it ends.
//
// After a run that ended with an answer the task stays working while
// the tasks its agent's calls handed back are in motion (hold): a late
// result starts a run of the agent's own, which is this task's as the
// first was. Then a steer delivered into the task and not yet taken
// keeps the task going, the run it starts being the task's, and so does
// a delivery a terminating stop left queued, for which the agent
// started no run (agentturn.ErrTerminated): the task's agent goes with
// the task (#290). A late result that starts its run first takes what
// was queued, so a continue refused because the agent is running goes
// back to following that run.
func (e *Executor) settleTask(runCtx context.Context, agent *agentturn.Agent, rt *running, ends *runEnds, end *agentturn.RunEnd, out *outcome, held func(int, int)) (next *agentturn.RunEnd, err error, more bool) {
	for {
		if end.Reason == agentturn.ReasonDone || end.Reason == agentturn.ReasonStopped {
			// After a terminating result the agent starts no run for an
			// event, so no watch could move the task on.
			late, canceled := e.hold(runCtx, agent, rt, ends, e.holdWatches && !terminated(end), held)
			if n := len(late); n > 0 {
				for _, l := range late[:n-1] {
					out.items = append(out.items, l.Items...)
				}
				return late[n-1], nil, true
			}
			if canceled {
				// Given up with no run going: the task ends as a run
				// aborted would end it.
				out.end = &agentturn.RunEnd{Reason: agentturn.ReasonAborted, Err: context.Cause(runCtx)}
				e.outstanding(rt, nil)
				return nil, nil, false
			}
			if !rt.waiting() && agent.State().Running {
				// The steer hold returned for was taken by the run of an
				// event or a late result that started since: it is the
				// task's, and followed.
				continue
			}
		}
		ctx := runCtx
		trigger, steered := e.outstanding(rt, end)
		if steered {
			ctx = agentturn.ContextWithTrigger(runCtx, trigger)
		} else if !terminated(end) || agent.State().Steering == 0 {
			return nil, nil, false
		}
		next, err = agent.Continue(ctx)
		if next == nil && errors.Is(err, agentturn.ErrRunning) && runCtx.Err() == nil {
			if errors.Is(err, agentturn.ErrHeld) {
				time.Sleep(heldRetry)
			}
			continue
		}
		return next, err, true
	}
}

// heldRetry is how long settleTask waits before continuing an agent
// again that agentturn's Agent.WhileIdle held.
const heldRetry = 10 * time.Millisecond

// runEnds keeps the ends of the agent's runs as relay's subscriber sees
// them, for the runs relay did not start: the ones the agent starts
// for its tasks' late results.
type runEnds struct {
	mu   sync.Mutex
	ends []*agentturn.RunEnd
	// wake is sent to, never blocking, at each run's end and at each
	// steer delivered into the task.
	wake chan struct{}
}

func (r *runEnds) add(end *agentturn.RunEnd) {
	r.mu.Lock()
	r.ends = append(r.ends, end)
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// drop forgets end, a run relay started.
func (r *runEnds) drop(end *agentturn.RunEnd) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ends = slices.DeleteFunc(r.ends, func(e *agentturn.RunEnd) bool {
		return e == end || e.RunID != "" && e.RunID == end.RunID
	})
}

// take returns the ends kept, in order, and forgets them.
func (r *runEnds) take() []*agentturn.RunEnd {
	r.mu.Lock()
	defer r.mu.Unlock()
	ends := r.ends
	r.ends = nil
	return ends
}

// hold keeps a task open, after a run of its agent that ended with an
// answer, while the tasks the agent's calls handed back are in motion
// (agenttool RFC 0002, The harness's part, step 7): the executor makes
// an agent a message and lets go of it when the task ends, so a late
// result arriving after that would start a run nobody relays, stores or
// records. It returns the ends of the runs the agent started meanwhile,
// one per late result that found it idle, with no run in flight; none
// once the tasks are at rest (agentturn's Agent.WaitForTasks), or once
// a steer delivered into the task waits to be taken; and canceled when
// runCtx ended first, a cancel of the task or the host stopping, having
// aborted a run in flight. With watches set, under
// [WithHoldForWatches], a watch with consent holds the task as a running
// task does (agentturn's Agent.WaitForWatches), its events starting the
// runs. With tasks running, or such a watch open, when it starts it tells
// the caller so through held.
func (e *Executor) hold(runCtx context.Context, agent *agentturn.Agent, rt *running, ends *runEnds, watches bool, held func(int, int)) (late []*agentturn.RunEnd, canceled bool) {
	// A steer that landed past a run's last drain may have had its wake
	// used by that run's end, and under a watch no other may come: it is
	// seen to before the task waits again, once no run that may take it
	// is going.
	if rt.waiting() && agent.WaitForIdle(runCtx) == nil {
		if late := ends.take(); len(late) > 0 || rt.waiting() {
			return late, false
		}
	}
	wait := agent.WaitForTasks
	watched := 0
	if watches {
		wait, watched = agent.WaitForWatches, wakingWatches(agent)
	}
	if n := len(agent.Tasks()); (n > 0 || watched > 0) && runCtx.Err() == nil {
		// The caller is told why the task that answered is still
		// working ([MetaHeld]), so it can wait, or cancel.
		held(n, watched)
	}
	for {
		ctx, stop := context.WithCancel(runCtx)
		rest := make(chan error, 1)
		go func() { rest <- wait(ctx) }()
		woken := false
		select {
		case <-rest:
		case <-ends.wake:
			woken = true
			stop()
			<-rest
		}
		stop()
		if runCtx.Err() != nil {
			// A late result's run is on the run's values without its
			// cancellation, so only an abort stops it. The tasks go too, so
			// none that ends now starts another.
			agent.AbortCause(context.Cause(runCtx))
			e.closeTasks(runCtx, agent)
			_ = agent.WaitForIdle(context.WithoutCancel(runCtx))
			return ends.take(), true
		}
		if woken && agent.WaitForIdle(runCtx) != nil {
			continue
		}
		if late := ends.take(); len(late) > 0 || !woken {
			return late, false
		}
		if rt.waiting() {
			return nil, false
		}
	}
}

// heldText is what a held task's status message says it waits on: tasks
// of the agent's, sources it watches, or both.
func heldText(tasks, watches int) string {
	var on []string
	follows, them := "the task's answer follows when that work has ended", "it"
	if tasks > 0 {
		noun := "task"
		if tasks > 1 {
			noun = "tasks"
		}
		on = append(on, fmt.Sprintf("waiting on %d %s it started in the background", tasks, noun))
	}
	if watches > 0 {
		on = append(on, fmt.Sprintf("watching %d event source(s)", watches))
		follows = "what it answers next follows"
	}
	if tasks+watches > 1 {
		them = "them"
	}
	return fmt.Sprintf("The agent has answered so far and is %s; %s. Cancel the task to stop %s.", strings.Join(on, " and "), follows, them)
}

// wakingWatches counts what the agent watches that may wake it, the
// watches with consent.
func wakingWatches(agent *agentturn.Agent) (n int) {
	for _, w := range agent.Watched() {
		if w.Consent != "" {
			n++
		}
	}
	return n
}

// watchEndedText is what a completed status says of the agent's watches
// with consent that ended, not those its session's close ended, "" for
// none. A failed watch's error stays with the host: it may hold what a
// caller should not see.
func watchEndedText(agent *agentturn.Agent) string {
	var ended []string
	for _, w := range agent.EndedWatches() {
		if w.Consent == "" || w.Reason == agentturn.CancelReasonSessionClosed {
			continue
		}
		reason := w.Reason
		if strings.HasPrefix(reason, "failed: ") {
			reason = "failed"
		}
		ended = append(ended, cmp.Or(w.Source, w.ID)+": "+reason)
	}
	if len(ended) == 0 {
		return ""
	}
	return "The agent no longer watches " + strings.Join(ended, "; ") + "."
}

// closeTasksWait is how long a task's end waits for its agent's tasks, and a
// run of it, to let go.
const closeTasksWait = 5 * time.Second

// closeTasks ends what the task's agent still has in motion when the
// task ends, before the record lets go of the session: the agent goes
// with the task, and no run of it would take a late result. A task of another
// owner is left running but for one [WithEndedTasks] names. One that came
// before the tasks were closed may have started a run nobody follows, which
// only an abort stops: the agent would work on for a caller that stopped it.
func (e *Executor) closeTasks(ctx context.Context, agent *agentturn.Agent) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTasksWait)
	defer cancel()
	_, _ = agent.CloseTasksFunc(ctx, e.ended)
	agent.Abort()
	_ = agent.WaitForIdle(ctx)
}

// messageText returns the text and refusal parts of m in order, what
// its deltas carry when they carry the message whole.
func messageText(m *openresponses.Message) string {
	var b strings.Builder
	for _, part := range m.Content {
		switch p := part.(type) {
		case *openresponses.OutputText:
			b.WriteString(p.Text)
		case *openresponses.Refusal:
			b.WriteString(p.Refusal)
		}
	}
	return b.String()
}

// terminated reports whether a terminating tool result stopped the run.
func terminated(end *agentturn.RunEnd) bool {
	return end.Reason == agentturn.ReasonStopped && (end.Cause == agentturn.StopTerminate || end.Cause == agentturn.StopPartialTerminate)
}

// terminatingText returns the last output, with a text, in items of a
// call whose result set Terminate. A sibling that did not, and a call
// blocked or failed, whose output is the reason or the error, is not
// the tools' answer.
func terminatingText(items openresponses.Items, results []*agentturn.ToolEnd) (*openresponses.FunctionCallOutput, bool) {
	answered := map[string]bool{}
	for _, res := range results {
		if res.Result.Terminate && !res.Blocked && res.Err == nil {
			answered[res.CallID] = true
		}
	}
	for i := len(items) - 1; i >= 0; i-- {
		if out, ok := items[i].(*openresponses.FunctionCallOutput); ok && answered[out.CallID] && out.Output.Text != "" {
			return out, true
		}
	}
	return nil, false
}

// persist stores the conversation after a run: everything the run
// appended. A call deferred to the caller stays unanswered on purpose,
// since the caller answers it on the next message; a held call to one
// of the agent's own tools was answered within the run, by the
// elicitor or a refusal, so none is left pending. After an abort or a
// failure no call stays unanswered: [Executor.answerCut] answered them,
// and one its run could not is answered here, so the next message is a
// valid input that says what became of each call.
func (e *Executor) persist(ctx context.Context, contextID string, transcript agentturn.Transcript, out outcome) error {
	next := append(transcript, out.items...)
	switch out.end.Reason {
	case agentturn.ReasonDone, agentturn.ReasonStopped, agentturn.ReasonInputRequired:
	default:
		next = closeCut(next, out.cut, out.notes)
	}
	if err := e.store.Save(ctx, contextID, next); err != nil {
		return fmt.Errorf("save conversation %q: %w", contextID, err)
	}
	return nil
}

// conclude writes the task's final status from the run's reason.
func (e *Executor) conclude(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue, out outcome, escalated []Escalated) error {
	switch out.end.Reason {
	case agentturn.ReasonInputRequired:
		return e.inputRequired(ctx, reqCtx, q, agentturn.PendingCalls(out.end.Pending), out.undecided, escalated, out.origin)
	case agentturn.ReasonDone, agentturn.ReasonStopped:
		if out.bounded != nil {
			return e.finish(ctx, reqCtx, q, a2a.TaskStateFailed, errorMessage(reqCtx, out.bounded))
		}
		if out.end.Cause == agentturn.StopContentFilter {
			// The provider's content filter ended the model's response:
			// the agent refused the task as a guard's stop does, and
			// the text before the refusal is no answer (#314).
			return e.finish(ctx, reqCtx, q, a2a.TaskStateRejected, a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: FilteredText}))
		}
		if _, ok := out.end.Answer(); out.end.Cause == agentturn.StopGuard && !ok {
			// A guard stopped the run before the agent answered, at
			// whichever hook: the agent refused the task, which neither
			// completed, empty or with a preamble, nor failed, which a
			// caller would retry or re-plan. The guard's error stays
			// with the host: its text may carry the rule a caller could
			// phrase around.
			return e.finish(ctx, reqCtx, q, a2a.TaskStateRejected, a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, a2a.TextPart{Text: RefusedText}))
		}
		text, origin := out.lastText, out.origin
		_, answered := out.end.Answer()
		if terminated(out.end) && !answered {
			// A terminating result nobody handed off from answered on
			// the model's behalf; text before its call was a preamble.
			if t, ok := terminatingText(out.end.Items, out.results); ok {
				text, origin = t.Output.Text, out.outputs[t.CallID]
				if out.watchEnded != "" {
					// The status's text is taken below, and this answer
					// is in no artifact yet.
					if err := writeArtifact(ctx, q, reqCtx, text, origin); err != nil {
						return err
					}
				}
			}
		}
		if out.watchEnded != "" {
			// A note beside the answer, which is in the artifacts.
			text, origin = out.watchEnded, nil
		}
		// Always a message, with no part when there is no text, or a caller
		// that follows the stream keeps a progress status's for the answer.
		msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx)
		if text != "" {
			msg.Parts = a2a.ContentParts{a2a.TextPart{Text: text}}
		}
		setOrigin(msg, origin)
		// A run the watching outlasted gave its answer at a held status,
		// and the stop that came with it is not said after.
		given := answered && out.watchEnded != "" && out.heldEnd == out.end
		if out.end.Reason == agentturn.ReasonStopped && out.end.Incomplete != nil && !given {
			// The answer was cut at the model's output limit. It is
			// still the agent's answer, so the task completes, and the
			// status message says it was cut, one with no text when the
			// limit came before any (#314).
			if details, err := detailsMeta(out.end.Incomplete); err == nil {
				msg.SetMeta(MetaIncomplete, details)
			}
		}
		if out.end.Reason == agentturn.ReasonStopped && out.end.Cause != "" && out.end.Cause != agentturn.StopGuard && out.end.Incomplete == nil && !terminated(out.end) && !given {
			// The run stopped short, at its turn limit for one: the
			// caller is told the cause, with or without text, so it can
			// tell an agent that gave no answer from one that gave an
			// empty one. A guard's stop after an answer is not told: it
			// is the host's, as the guard's error is.
			stopped := map[string]any{"cause": string(out.end.Cause)}
			if !answered {
				// The agent gave no answer: the caller is told what it
				// had got to, as tools/agent tells a local child's
				// parent, the text the message may hold being no
				// answer.
				stopped["partial"] = childagent.PartialWork(out.items)
			}
			msg.SetMeta(MetaStopped, stopped)
		}
		if out.watchEnded != "" {
			msg.SetMeta(MetaWatchEnded, true)
		}
		return e.finish(ctx, reqCtx, q, a2a.TaskStateCompleted, msg)
	case agentturn.ReasonAborted:
		// The canceler usually wrote the canceled status already and the
		// SDK then cancels this context; a failed write here is expected.
		_ = e.finish(context.WithoutCancel(ctx), reqCtx, q, a2a.TaskStateCanceled, nil)
		return nil
	default:
		return e.finish(ctx, reqCtx, q, a2a.TaskStateFailed, errorMessage(reqCtx, out.end.Err))
	}
}

// detailsMeta is d as the JSON object a task store keeps: the types a
// JSON decode yields, its extension members included.
func detailsMeta(d *openresponses.IncompleteDetails) (map[string]any, error) {
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	return m, json.Unmarshal(raw, &m)
}

// checkDeclared refuses a tool a message declares that would stand in
// for one of the agent's: a name the executor's configuration or the
// one the task starts under offers, whose calls the caller would
// answer in the agent's place, or one the route takes for a transfer,
// whose output the caller would write as the transfer tool's.
func (e *Executor) checkDeclared(ctx context.Context, declared []*openresponses.FunctionTool, start agentturn.Config) error {
	if len(declared) == 0 {
		return nil
	}
	own := e.ownTools(ctx, start)
	for i, ft := range declared {
		if _, ok := own.Lookup(ft.Name); ok {
			return fmt.Errorf("%s[%d]: tool %q is owned by the agent", MetaCallerTools, i, ft.Name)
		}
		if e.transfers(ft.Name) {
			return fmt.Errorf("%s[%d]: tool %q is a handoff the agent makes", MetaCallerTools, i, ft.Name)
		}
	}
	return nil
}

// ownTools returns the tools the agent offers: the executor's
// configuration's and those of the one the task starts under.
func (e *Executor) ownTools(ctx context.Context, start agentturn.Config) agenttool.Set {
	return agenttool.Set(slices.Concat(e.cfg.ResolveTools(ctx), start.ResolveTools(ctx)))
}

// transfers reports whether the route [WithTransfers] gave takes a call
// to name for a handoff.
func (e *Executor) transfers(name string) bool {
	if e.route == nil {
		return false
	}
	_, _, ok := e.route(&openresponses.FunctionCall{Name: name})
	return ok
}

// closeOwnPending drops from t every pending call to a tool the agent
// owned when it made the call and the caller does not own, and returns
// the dropped calls by ID with their names. A run no longer leaves such
// a call pending, since the hook asks the elicitor or refuses it, so
// one in the store was left by an older release or seeded; the caller
// cannot answer it, and listing it to the caller again on every message
// would wedge the conversation, so it is dropped as a call that will
// never be answered.
//
// Ownership is judged by the configuration that made the call, the one
// the conversation up to that call starts under as [WithStart] or the
// route shows it, which [startFor] picks, and the executor's own for a
// host whose handoffs [WithHandoff] alone makes, not by the one the
// next message starts under: a receiver of a
// handoff may own a name the sender offered as the caller's stub, and
// the sender's deferred call to it is the caller's. A pending call
// whose name the caller owns under [WithCallerTools] or the message's
// declaration is the caller's whatever the agent owns. A transfer the
// route takes is the agent's under any configuration.
func (e *Executor) closeOwnPending(ctx context.Context, t agentturn.Transcript, caller []*openresponses.FunctionTool, asked map[string]Escalated) (agentturn.Transcript, map[string]string) {
	answered := answeredCalls(t)
	callers := map[string]bool{}
	for _, ft := range caller {
		callers[ft.Name] = true
	}
	closed := map[string]string{}
	for i, item := range t {
		fc, ok := item.(*openresponses.FunctionCall)
		if !ok || answered[fc.CallID] || callers[fc.Name] {
			continue
		}
		if _, escalated := asked[fc.CallID]; escalated {
			// The caller approves it: this task put it to the caller.
			continue
		}
		if e.transfers(fc.Name) {
			closed[fc.CallID] = fc.Name
			continue
		}
		maker := e.startFor(ctx, t[:i])
		if _, ok := agenttool.Set(maker.ResolveTools(ctx)).Lookup(fc.Name); ok {
			closed[fc.CallID] = fc.Name
		}
	}
	if len(closed) == 0 {
		return t, nil
	}
	out := make(agentturn.Transcript, 0, len(t))
	for _, item := range t {
		if fc, ok := item.(*openresponses.FunctionCall); ok && closed[fc.CallID] != "" {
			continue
		}
		out = append(out, item)
	}
	return out, closed
}

// inherit returns next with the question and tool record channels of
// from wherever next has none of its own: a configuration a run starts
// or continues under that is not the one the serving side set up, a
// handoff's receiver or the agent a later task starts under, puts a
// held call to the same people and records its tools' writes in the
// same place.
func inherit(next, from agentturn.Config) agentturn.Config {
	if next.ToolRecorder == nil {
		next.ToolRecorder = from.ToolRecorder
	}
	if next.ToolElicitor == nil {
		next.ToolElicitor = from.ToolElicitor
	}
	return next
}

// startFor returns the configuration a task over t starts under:
// [WithStart]'s choice, else where the last transfer [WithTransfers]'
// route takes left the conversation, else the executor's own.
func (e *Executor) startFor(ctx context.Context, t agentturn.Transcript) agentturn.Config {
	switch {
	case e.start != nil:
		if cfg, ok := e.start(ctx, t); ok {
			return cfg
		}
	case e.route != nil:
		if cfg, ok := HandedTo(t, e.route); ok {
			return cfg
		}
	}
	return e.cfg
}

// offeredTools are the caller-owned tools a task's configuration offers.
// The list is the task's, read at each request, so a message that answers
// the task may declare other tools without the agent's configuration,
// which the host may have changed, being built again.
type offeredTools struct {
	mu    sync.Mutex
	tools []*openresponses.FunctionTool
	stubs []agenttool.Tool
	// wrapped says the configuration [Executor.runConfig] last built with
	// the list reads it.
	wrapped bool
}

func newOfferedTools(tools []*openresponses.FunctionTool) *offeredTools {
	o := &offeredTools{}
	o.set(tools)
	return o
}

// set makes tools the list.
func (o *offeredTools) set(tools []*openresponses.FunctionTool) {
	stubs := make([]agenttool.Tool, 0, len(tools))
	for _, ft := range tools {
		stubs = append(stubs, &callerTool{ft: ft})
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.tools, o.stubs = tools, stubs
}

func (o *offeredTools) list() []*openresponses.FunctionTool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.tools
}

func (o *offeredTools) current() []agenttool.Tool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stubs
}

func (o *offeredTools) setWrapped(wrapped bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.wrapped = wrapped
}

func (o *offeredTools) isWrapped() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.wrapped
}

// runConfig returns the config for one run: cfg's tools plus the
// caller-owned ones, offered to the model but never executed here, and
// a BeforeToolCall that defers every call to a caller-owned tool. The
// loop then ends the run with ReasonInputRequired and the pending calls
// on the RunEnd, which is the input-required boundary of the task. The
// agent's own hook runs first and its block or rewrite is respected.
// A tool of cfg's own wins over a caller-owned one of the same name,
// which is then neither offered nor deferred: a receiver of a handoff
// may hold a name a message declared. A nested call to a caller-owned
// tool, one a tool made with agentturn.Invoke, is blocked, since the
// caller can answer only the calls the model made. With a list that is
// empty cfg's tools are left as they are; otherwise the ToolProvider
// reads offered at each call. A configuration runConfig returned may be
// given to it again, to add the list to one built without it: the inner
// hook decides and the outer one keeps its decision.
//
// The configuration keeps its tasks through an abort
// (agentturn.Config.KeepTasksOnAbort), whatever cfg says: the executor
// ends them when the A2A task ends.
//
// The caller answers only calls to the tools it owns. A call to one of
// cfg's own tools that cfg's hook defers is a question for the serving
// side, and is put to cfg.ToolElicitor with agentturn.Ask, as the loop
// puts a nested call the hook deferred: the person's accept runs the
// call and their decline refuses it, both by the decider the answer
// names or "human", and without an
// elicitor, or with no answer, the call is refused with a reason that
// says it cannot be handed to the caller. The hook therefore never
// returns Defer for a tool of cfg's own, so no such call is pending
// when the run ends, and the caller is never shown one (issue #209). A
// nested call to one of cfg's own tools that the hook defers is left
// to the loop, which asks the same elicitor and refuses the call the
// same way without one. The elicitor is read from the hook's context,
// where the loop puts the running configuration's, so one inherited
// across a handoff is seen; cfg's own is the fallback. The question is
// asked from inside the hook, before any call of the batch runs, so the
// batch waits on the answer as it would on any hook; the deferral this
// replaces ended the run.
func (e *Executor) runConfig(cfg agentturn.Config, offered *offeredTools) agentturn.Config {
	// An aborted run is the task's end, and the agent goes with the
	// task: its tasks are ended when the task is (closeTasks), which
	// delivers nothing, and not by the abort, which would queue each
	// one's late result for a next run this agent never has.
	cfg.KeepTasksOnAbort = true
	caller := offered.list()
	offered.setWrapped(len(caller) > 0)
	if len(caller) == 0 && cfg.BeforeToolCall == nil {
		// No caller-owned tool to defer to, and no hook to hold a
		// call of the agent's own.
		return cfg
	}
	if len(caller) > 0 {
		local, provider := cfg.Tools, cfg.ToolProvider
		cfg.Tools = nil
		cfg.ToolProvider = func(ctx context.Context) []agenttool.Tool {
			base := local
			if provider != nil {
				base = provider(ctx)
			}
			out := slices.Clip(base)
			for _, t := range offered.current() {
				if _, ok := agenttool.Set(base).Lookup(t.Name()); !ok {
					out = append(out, t)
				}
			}
			return out
		}
	}
	before, elicitor, escalate := cfg.BeforeToolCall, cfg.ToolElicitor, e.escalate
	// asked is the batch, by run and turn, in which a call was last
	// escalated to the caller: the hook runs for each call of a batch
	// in order before any executes, so the calls after it are seen
	// while it is set.
	var askedMu sync.Mutex
	var asked struct {
		run  string
		turn int
		set  bool
	}
	cfg.BeforeToolCall = func(ctx context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
		var decision *agentturn.ToolDecision
		if before != nil {
			var err error
			decision, err = before(ctx, info)
			if err != nil {
				return nil, err
			}
		}
		if _, ok := info.Tool.(*callerTool); !ok {
			if escalate && info.Parent == "" && info.Tool != nil {
				askedMu.Lock()
				beside := asked.set && asked.run == info.RunID && asked.turn == info.Turn
				if decision != nil && decision.Action == agentturn.Defer && !decision.Held {
					asked.run, asked.turn, asked.set = info.RunID, info.Turn, true
				}
				askedMu.Unlock()
				if beside && (decision == nil || decision.Action == agentturn.Allow) {
					// A call the hook lets run, after one of its batch
					// the caller is asked about: it is held beside
					// that one, so it does not run ahead of a call the
					// model made before it (a hook that decides each
					// call alone holds nothing itself). The hold is for
					// that order: the answers release it whether the
					// asked call was accepted or refused, and refuse it
					// only when an answer ends the turn.
					held := agentturn.ToolDecision{}
					if decision != nil {
						held = *decision
					}
					held.Action, held.Held = agentturn.Defer, true
					if held.Reason == "" {
						held.Reason = "held beside a call of its batch the caller is asked about"
					}
					return &held, nil
				}
			}
			if decision == nil || decision.Action != agentturn.Defer || info.Parent != "" || info.Tool == nil {
				// A nested call is the loop's to ask about, and a call
				// to a name no tool has is refused by the loop whatever
				// the decision, so nobody is asked about it.
				return decision, nil
			}
			if escalate {
				// The caller decides: the deferral ends the run, and the
				// task asks the caller with the policy's reason.
				return decision, nil
			}
			return askHeld(ctx, info, decision, elicitor), nil
		}
		if decision != nil && decision.Action == agentturn.Block {
			return decision, nil
		}
		if decision == nil {
			decision = &agentturn.ToolDecision{}
		}
		if info.Parent != "" {
			decision.Action = agentturn.Block
			decision.Reason = fmt.Sprintf("tool %q is owned by the caller, which answers only the calls the model makes", info.Call.Name)
			return decision, nil
		}
		decision.Action = agentturn.Defer
		return decision, nil
	}
	return cfg
}

// askHeld puts a call to one of the agent's own tools that its hook
// deferred to the elicitor on ctx, or to fallback when ctx carries
// none, and returns the decision the answer makes. With no elicitor,
// or no answer, the deferral becomes a Block that says why: the call
// is the agent's own and cannot be handed to the caller.
func askHeld(ctx context.Context, info agentturn.ToolCallInfo, decision *agentturn.ToolDecision, fallback agenttool.Elicitor) *agentturn.ToolDecision {
	if _, ok := agenttool.ElicitorFrom(ctx); !ok && fallback != nil {
		ctx = agenttool.ContextWithElicitor(ctx, fallback)
	}
	args := info.Args
	if decision.Args != nil {
		args = decision.Args
	}
	if d, ok := agentturn.Ask(ctx, agentturn.AskedCall{Parent: info.Parent, CallID: info.Call.CallID, Name: info.Call.Name, Args: args, Decision: decision}); ok {
		return d
	}
	reason := decision.Reason
	if reason == "" {
		reason = "call blocked"
	}
	refused := *decision
	refused.Action = agentturn.Block
	refused.Reason = "a call to the agent's own tool cannot be handed to the caller: " + reason
	return &refused
}

// callerTool advertises a tool the caller executes. The hook runConfig
// installs defers every call to it, so Execute runs only if that hook
// was bypassed, which is a bug worth an error output.
type callerTool struct{ ft *openresponses.FunctionTool }

func (c *callerTool) Name() string                { return c.ft.Name }
func (c *callerTool) Description() string         { return c.ft.Description }
func (c *callerTool) Parameters() json.RawMessage { return c.ft.Parameters }
func (c *callerTool) Strict() bool                { return c.ft.Strict != nil && *c.ft.Strict }

func (c *callerTool) Execute(context.Context, agenttool.Call) (agenttool.Result, error) {
	return agenttool.Result{}, fmt.Errorf("tool %q is owned by the caller and cannot run here", c.ft.Name)
}

// callerNames returns the names of the caller-owned tools.
func callerNames(caller []*openresponses.FunctionTool) map[string]bool {
	out := make(map[string]bool, len(caller))
	for _, ft := range caller {
		out[ft.Name] = true
	}
	return out
}

// answeredCalls returns the IDs of the calls in items that have an
// output.
func answeredCalls(items openresponses.Items) map[string]bool {
	answered := map[string]bool{}
	for _, item := range items {
		if fco, ok := item.(*openresponses.FunctionCallOutput); ok {
			answered[fco.CallID] = true
		}
	}
	return answered
}

// unanswered returns the function calls in t that have no output, in
// order.
func unanswered(t agentturn.Transcript) []*openresponses.FunctionCall {
	answered := answeredCalls(t)
	var out []*openresponses.FunctionCall
	for _, item := range t {
		if fc, ok := item.(*openresponses.FunctionCall); ok && !answered[fc.CallID] {
			out = append(out, fc)
		}
	}
	return out
}

// checkAnswers enforces the resume contract when the stored conversation
// waits on caller-owned calls: the message must carry exactly one
// function_call_output for each pending call and nothing else, the same
// rule agentturn.Agent.Resume applies. A pending call to a tool the
// agent owns and the caller does not never reaches it: closeOwnPending
// drops it from the conversation first, and Execute refuses a message
// answering it as invalid params (issue #209).
func checkAnswers(t agentturn.Transcript, prompts openresponses.Items, approvals []Approval, asked map[string]Escalated) error {
	pending := unanswered(t)
	if len(pending) == 0 {
		if len(approvals) > 0 {
			return fmt.Errorf("approval %q answers no pending call", approvals[0].CallID)
		}
		return nil
	}
	// own says the call is one of the agent's own tools this task put
	// to the caller, which it approves, rather than one of the caller's
	// that it answers with an output.
	want := make(map[string]bool, len(pending))
	own := make(map[string]bool, len(pending))
	for _, fc := range pending {
		c, ok := asked[fc.CallID]
		if ok && !c.asked() {
			// Held beside a call put to the caller: the policy
			// releases it with the caller's answers.
			continue
		}
		want[fc.CallID] = true
		own[fc.CallID] = ok
	}
	for _, item := range prompts {
		fco, ok := item.(*openresponses.FunctionCallOutput)
		if !ok {
			return fmt.Errorf("task is waiting on %d tool call(s); the message may only carry their function_call_output items and approvals", len(pending))
		}
		if !want[fco.CallID] {
			return fmt.Errorf("function_call_output %q does not answer a pending call", fco.CallID)
		}
		if own[fco.CallID] {
			return fmt.Errorf("function_call_output %q answers a call to the agent's own tool, which the caller approves or refuses with an approval", fco.CallID)
		}
		delete(want, fco.CallID)
	}
	for _, a := range approvals {
		if !want[a.CallID] {
			return fmt.Errorf("approval %q does not answer a pending call", a.CallID)
		}
		if !own[a.CallID] {
			return fmt.Errorf("approval %q answers a call to a tool the caller runs, which it answers with a function_call_output", a.CallID)
		}
		delete(want, a.CallID)
	}
	if len(want) > 0 {
		return fmt.Errorf("%d pending call(s) unanswered", len(want))
	}
	return nil
}

// inputRequired ends the execution with the pending calls on the status
// message, preceded by note as a text part when it is not empty.
func (e *Executor) inputRequired(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue, pending []*openresponses.FunctionCall, note string, escalated []Escalated, origin map[string]any) error {
	parts := make([]a2a.Part, 0, len(pending)+1)
	if note != "" {
		parts = append(parts, a2a.TextPart{Text: note})
	}
	asked, meta := escalation(escalated)
	parts = append(parts, asked...)
	isAsked := map[string]bool{}
	for _, c := range escalated {
		// Asked or held, the call is not one the caller answers with
		// an output.
		isAsked[c.Call.CallID] = true
	}
	for _, fc := range pending {
		dp, err := dataPart(fc)
		if err != nil {
			return err
		}
		parts = append(parts, dp)
	}
	// []any, not []string: the SDK's task store accepts only the types a
	// JSON decode produces, and so does every caller on the wire.
	ids := make([]any, 0, len(pending))
	for _, fc := range pending {
		if isAsked[fc.CallID] {
			continue
		}
		ids = append(ids, fc.CallID)
	}
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, reqCtx, parts...)
	msg.SetMeta(MetaPendingCalls, ids)
	if len(meta) > 0 {
		msg.SetMeta(MetaEscalatedCalls, meta)
	}
	setOrigin(msg, origin)
	return e.finish(ctx, reqCtx, q, a2a.TaskStateInputRequired, msg)
}

func (e *Executor) finish(ctx context.Context, reqCtx *a2asrv.RequestContext, q eventqueue.Queue, state a2a.TaskState, msg *a2a.Message) error {
	ev := a2a.NewStatusUpdateEvent(reqCtx, state, msg)
	ev.Final = true
	return q.Write(ctx, ev)
}

func errorMessage(info a2a.TaskInfoProvider, err error) *a2a.Message {
	if err == nil {
		err = errors.New("run failed")
	}
	return a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: err.Error()})
}

// taskText returns the text of a task's final message or, failing that,
// of its artifacts: what a caller reads from a completed task. The
// consume side, tools/a2a, has its own reader; this one serves the
// tests.
func taskText(task *a2a.Task) string {
	if task == nil {
		return ""
	}
	if task.Status.Message != nil {
		if s := partsText(task.Status.Message.Parts); s != "" {
			return s
		}
	}
	var b strings.Builder
	for _, a := range task.Artifacts {
		b.WriteString(partsText(a.Parts))
	}
	return b.String()
}

// partsText mirrors tools/a2a's partsText; change both together.
func partsText(parts a2a.ContentParts) string {
	var b strings.Builder
	for _, p := range parts {
		if t, ok := p.(a2a.TextPart); ok {
			b.WriteString(t.Text)
		}
	}
	return b.String()
}
