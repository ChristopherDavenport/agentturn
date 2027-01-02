package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// Errors returned before a run starts. Every error the package
// produces, sentinel or wrapped, begins with "agentturn:".
var (
	// ErrNoModel is returned when Config.Model is nil.
	ErrNoModel = errors.New("agentturn: config has no model")
	// ErrCannotContinue is returned when the transcript does not end
	// with a user message or a function call output, so there is
	// nothing for the model to answer.
	ErrCannotContinue = errors.New("agentturn: transcript must end with a user message or a function call output to continue")
	// ErrNoPrompt is returned when Run was called with no prompt items.
	ErrNoPrompt = errors.New("agentturn: no prompt items")
	// ErrGuard is what a guard wraps to end the run as a policy stop
	// rather than a failure: ReasonStopped with StopGuard, the error on
	// RunEnd.Err. BeforeTurn, BeforeModelCall, OutputGuard and
	// ShouldStopAfterTurn each read it so, and so does the loop of an
	// error the model call fails with, which a moderation wrapper around
	// the model marks: it is not retried.
	ErrGuard = errors.New("agentturn: guard stopped the run")
)

// WithheldCallOutput is the text of the output the loop appends for a
// function call of a response an [Config.OutputGuard] withheld with an
// error wrapping [ErrGuard]: the call completed in the stream before
// the message the guard stopped on, and the loop closes it, never
// having dispatched it, so the transcript holds no call without an
// output and the next prompt goes ahead. The text is fixed and never
// the guard's error, which may say what the guard kept from the model.
const WithheldCallOutput = "Error: not run: the response that made this call was withheld"

// RefusedCallOutput is the text of the output the loop appends for a
// function call of a response the provider ended incomplete with
// content_filter, which stops the run with [StopContentFilter]: the
// loop never dispatches the call and closes it, so the transcript holds
// no call without an output, the next prompt goes ahead, and a provider
// that pairs every call with a result, as Anthropic's tool_use with
// tool_result, is sent one.
const RefusedCallOutput = "Error: not run: the provider refused the response that made this call"

// EventBuffer is how many events the loop can run ahead of the consumer
// of [Run] or [Continue] before it blocks; [Agent] delivers every event
// synchronously and has no buffer.
const EventBuffer = 256

// Run appends prompts to the transcript and drives the loop until the
// agent goes idle. Events are yielded in order and the [RunEnd] is the
// single terminal: it is always the last event, its Reason says how the
// run ended and its Err carries the failure when Reason is ReasonError,
// the context error when Reason is ReasonAborted, and nil otherwise. A
// misuse before the run starts ([ErrNoPrompt], [ErrCannotContinue],
// [ErrNoModel], [ErrTriggerExtra], a duplicate tool name, or
// [ErrInputRequired] for a
// transcript with a function call that neither the transcript nor the
// prompts' leading outputs answer) yields one RunEnd with ReasonError
// and no other event.
//
// The loop runs ahead of the consumer by up to [EventBuffer] events and
// applies backpressure after that. Breaking out of the loop cancels the
// run and blocks until it has wound down.
//
// The transcript is not modified; the items the run appended are on the
// RunEnd.
func Run(ctx context.Context, t Transcript, prompts openresponses.Items, cfg Config) iter.Seq[Event] {
	if len(prompts) == 0 {
		return failNow(ErrNoPrompt)
	}
	if err := TriggerFromContext(ctx).Validate(); err != nil {
		return failNow(err)
	}
	if err := answersPending(pendingCalls(unansweredCalls(t), PendingUnknown), prompts); err != nil {
		return failNow(err)
	}
	return observe(ctx, t, prompts, cfg, false)
}

// Continue drives the loop from the transcript as it stands, which must
// satisfy [CanContinue] and answer every function call it holds. Events
// arrive as for [Run].
func Continue(ctx context.Context, t Transcript, cfg Config) iter.Seq[Event] {
	if err := TriggerFromContext(ctx).Validate(); err != nil {
		return failNow(err)
	}
	if calls := unansweredCalls(t); len(calls) > 0 {
		return failNow(fmt.Errorf("%w: %d call(s) unanswered", ErrInputRequired, len(calls)))
	}
	if !CanContinue(t) {
		return failNow(ErrCannotContinue)
	}
	return observe(ctx, t, nil, cfg, false)
}

// failNow yields the RunEnd of a run that never started.
func failNow(err error) iter.Seq[Event] {
	return func(yield func(Event) bool) { yield(&RunEnd{Reason: ReasonError, Err: err}) }
}

// CanContinue reports whether the model has something to answer: the
// transcript ends with a user message, a function call output, or an
// event or event gap item, which the model is sent as its frame.
func CanContinue(t Transcript) bool {
	if len(t) == 0 {
		return false
	}
	switch v := t[len(t)-1].(type) {
	case *openresponses.Message:
		return v.Role != openresponses.RoleAssistant
	case *openresponses.FunctionCallOutput:
		return true
	default:
		return isEventItem(v)
	}
}

// unansweredCalls returns the function calls anywhere in the transcript
// that have no function_call_output after them, in transcript order. A
// transcript is a valid input only when this is empty; a message
// appended after a dangling call does not settle it, which is the rule
// a strict server applies.
func unansweredCalls(t Transcript) []*openresponses.FunctionCall {
	answered := map[string]bool{}
	for _, item := range t {
		if out, ok := item.(*openresponses.FunctionCallOutput); ok {
			answered[out.CallID] = true
		}
	}
	var calls []*openresponses.FunctionCall
	for _, item := range t {
		if call, ok := item.(*openresponses.FunctionCall); ok && !answered[call.CallID] {
			calls = append(calls, call)
		}
	}
	return calls
}

// pendingCalls pairs each call with reason.
func pendingCalls(calls []*openresponses.FunctionCall, reason PendingReason) []PendingCall {
	if len(calls) == 0 {
		return nil
	}
	out := make([]PendingCall, len(calls))
	for i, call := range calls {
		out[i] = PendingCall{Call: call, Reason: reason}
	}
	return out
}

// observe runs the loop in a goroutine and yields its events from the
// caller's.
func observe(ctx context.Context, t Transcript, prompts openresponses.Items, cfg Config, terminate bool) iter.Seq[Event] {
	return func(yield func(Event) bool) {
		if err := cfg.validate(); err != nil {
			yield(&RunEnd{Reason: ReasonError, Err: err})
			return
		}
		// The context RunContext hands the tools: the caller's values,
		// cut by the caller's cancellation or a consumer that breaks
		// out, and not by the run ending.
		runCtx, runCancel := linkRunContext(ctx)
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		events := make(chan Event, EventBuffer)
		go func() {
			defer close(events)
			r := &runner{
				cfg:        cfg,
				transcript: append(Transcript(nil), t...),
				runCtx:     runCtx,
				reasoning:  reasoningFromContext(ctx).merged(nil),
				persons:    personsFromContext(ctx).merged(nil),
				quarantine: runQuarantine(ctx),
				// Every event is sent, cancelled or not: the consumer
				// below drains the channel until the run returns, so a
				// send never blocks for good, and the events an abort
				// leaves behind, the tool_end of a cut-off call and the
				// run_end, reach a consumer that is still there. The
				// loop notices the cancellation through the model, the
				// tools and its own checks.
				send: func(ev Event) error {
					events <- ev
					return nil
				},
			}
			r.run(ctx, prompts, nil, terminate)
		}()
		// After the consumer breaks out, the loop is drained so the
		// goroutine can wind down; nothing more is yielded.
		stopped := false
		for ev := range events {
			if stopped {
				continue
			}
			_, isEnd := ev.(*RunEnd)
			if !yield(ev) {
				stopped = true
				cancel()
				if !isEnd {
					// Breaking out before the end is an abort; breaking
					// out on it is not, and work the run started goes on.
					runCancel(context.Canceled)
				}
				continue
			}
			if isEnd {
				stopped = true
			}
		}
	}
}

type transcriptKey struct{}
type runIDKey struct{}
type turnKey struct{}
type runContextKey struct{}
type steeredKey struct{}
type triggerKey struct{}
type decidersKey struct{}
type reasonsKey struct{}
type originsKey struct{}
type failuresKey struct{}
type reservedKey struct{}

// ContextWithTrigger attaches a [Trigger] to ctx. A run started with
// that context, through [Run], [Continue] or an [Agent], carries it on
// its [RunStart], so a recorder can write what caused the run without
// the loop learning what a cron job or a channel is.
func ContextWithTrigger(ctx context.Context, t Trigger) context.Context {
	return context.WithValue(ctx, triggerKey{}, t)
}

// TriggerFromContext returns the trigger attached to ctx, or the zero
// Trigger.
func TriggerFromContext(ctx context.Context) Trigger {
	t, _ := ctx.Value(triggerKey{}).(Trigger)
	return t
}

// ContextWithReservedCallIDs attaches call IDs a call the model makes
// in a run started with ctx must not take, beside those the agent
// reserved with [WithReservedCallIDs] and those an outer context
// attached: the IDs a record holds that the run's transcript does not,
// such as a child session reopened under the call that made it, whose
// new agent knows none of the calls its earlier runs made. The session
// package's Recorder.ChildContext attaches them for a child run.
func ContextWithReservedCallIDs(ctx context.Context, ids ...string) context.Context {
	if len(ids) == 0 {
		return ctx
	}
	reserved := map[string]bool{}
	for id := range reservedFromContext(ctx) {
		reserved[id] = true
	}
	for _, id := range ids {
		reserved[id] = true
	}
	return context.WithValue(ctx, reservedKey{}, reserved)
}

// reservedFromContext returns the call IDs attached to ctx by
// [ContextWithReservedCallIDs], or nil.
func reservedFromContext(ctx context.Context) map[string]bool {
	reserved, _ := ctx.Value(reservedKey{}).(map[string]bool)
	return reserved
}

// ContextWithDeciders attaches who decided the answer to each pending
// call, by call ID, in the session format's terms ("human", "policy",
// "agent"), in place of any an outer context attached; an empty map
// clears them. [Agent.Resume] does it from the [Answer.By] of the answers
// it was given, so a subscriber writing the record of an output the
// caller supplied, which raises no tool_start to carry a decision, can
// say who wrote it. A host driving the low-level [Run] with the
// outputs as prompts attaches it itself. The loop reads nothing from
// it.
func ContextWithDeciders(ctx context.Context, by map[string]string) context.Context {
	if len(by) == 0 {
		if ctx.Value(decidersKey{}) == nil {
			return ctx
		}
		return context.WithValue(ctx, decidersKey{}, map[string]string(nil))
	}
	out := make(map[string]string, len(by))
	for k, v := range by {
		out[k] = v
	}
	return context.WithValue(ctx, decidersKey{}, out)
}

// DeciderFromContext returns who the caller named as the decider of the
// answer for callID, or "" when nobody was named.
func DeciderFromContext(ctx context.Context, callID string) string {
	by, _ := ctx.Value(decidersKey{}).(map[string]string)
	return by[callID]
}

// ContextWithReasons attaches why each pending call was answered as it
// was, by call ID, as [ContextWithDeciders] attaches who decided, in
// place of any an outer context attached; an empty map clears them.
// [Agent.Resume] does it from the [Answer.Reason] of the answers it was
// given as outputs, so a subscriber writing the record of an output
// for a call that may have run can say why the call was not run again.
// The loop reads nothing from it.
func ContextWithReasons(ctx context.Context, reasons map[string]string) context.Context {
	if len(reasons) == 0 {
		if ctx.Value(reasonsKey{}) == nil {
			return ctx
		}
		return context.WithValue(ctx, reasonsKey{}, map[string]string(nil))
	}
	out := make(map[string]string, len(reasons))
	for k, v := range reasons {
		out[k] = v
	}
	return context.WithValue(ctx, reasonsKey{}, out)
}

// ReasonFromContext returns the reason the caller gave for the answer
// to callID, or "" when none was given.
func ReasonFromContext(ctx context.Context, callID string) string {
	reasons, _ := ctx.Value(reasonsKey{}).(map[string]string)
	return reasons[callID]
}

// ContextWithOrigins attaches where the output answering each pending
// call was taken from, by call ID, as [ContextWithReasons] attaches
// why, in place of any an outer context attached; an empty map clears
// them. [Agent.Resume] does it from the [Answer.Origin] of the answers
// it was given as outputs, so a subscriber writing the record of an
// output a record held rather than one produced now can tie it to the
// entry it repeats. The loop reads nothing from it.
func ContextWithOrigins(ctx context.Context, origins map[string]string) context.Context {
	if len(origins) == 0 {
		if ctx.Value(originsKey{}) == nil {
			return ctx
		}
		return context.WithValue(ctx, originsKey{}, map[string]string(nil))
	}
	out := make(map[string]string, len(origins))
	for k, v := range origins {
		out[k] = v
	}
	return context.WithValue(ctx, originsKey{}, out)
}

// OriginFromContext returns where the caller said the output answering
// callID was taken from, or "" when it said nothing.
func OriginFromContext(ctx context.Context, callID string) string {
	origins, _ := ctx.Value(originsKey{}).(map[string]string)
	return origins[callID]
}

// ContextWithFailures attaches which outputs answering the pending
// calls report that the call failed, by call ID, as
// [ContextWithReasons] attaches why each was answered, in place of any
// an outer context attached; an empty map clears them. [Agent.Resume]
// does it from the [Answer.Failed] of the answers it was given as
// outputs, so a subscriber writing the record of such an output can
// mark it failed. The loop reads nothing from it.
func ContextWithFailures(ctx context.Context, failed map[string]bool) context.Context {
	if len(failed) == 0 {
		if ctx.Value(failuresKey{}) == nil {
			return ctx
		}
		return context.WithValue(ctx, failuresKey{}, map[string]bool(nil))
	}
	out := make(map[string]bool, len(failed))
	for k, v := range failed {
		out[k] = v
	}
	return context.WithValue(ctx, failuresKey{}, out)
}

// FailedFromContext reports whether the caller said the output
// answering callID reports that the call failed.
func FailedFromContext(ctx context.Context, callID string) bool {
	failed, _ := ctx.Value(failuresKey{}).(map[string]bool)
	return failed[callID]
}

// ContextWithTranscript attaches a transcript to ctx. The loop does this
// with its working transcript before running a turn's hooks and tools,
// so a tool that composes another agent can seed it from the
// conversation without the host threading anything through.
func ContextWithTranscript(ctx context.Context, t Transcript) context.Context {
	return context.WithValue(ctx, transcriptKey{}, t)
}

// TranscriptFromContext returns the transcript the loop attached to the
// context of a hook or a tool call: the working transcript as it stood
// when the batch started, the calls of the batch included, under the
// quarantine, as a request carries it: a quarantined item left out, a
// quarantined output with [QuarantinedOutput] in place of its own
// ([Quarantine]), so a tool that seeds another agent from it does not
// hand on what a guard kept from the model. The agent's transcript
// ([Agent.State]) keeps every item as it arrived. It is a snapshot; do
// not mutate it.
func TranscriptFromContext(ctx context.Context) (Transcript, bool) {
	t, ok := ctx.Value(transcriptKey{}).(Transcript)
	return t, ok
}

// ContextWithRunID attaches a run ID to ctx. The loop does this with
// its own for everything a run calls, the transform, the hooks, the
// model and the tools, so a tool that composes another agent, and
// whatever observes that child, can tell which run it was called from.
func ContextWithRunID(ctx context.Context, runID string) context.Context {
	return context.WithValue(ctx, runIDKey{}, runID)
}

// RunIDFromContext returns the ID of the run whose hook or tool call
// the context belongs to, or "" outside a loop.
func RunIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(runIDKey{}).(string)
	return id
}

// ContextWithTurn attaches a turn number to ctx. The loop does this
// with the turn in progress for everything the turn calls, its hooks,
// the transform, the model and the tools, beside the run ID.
func ContextWithTurn(ctx context.Context, turn int) context.Context {
	return context.WithValue(ctx, turnKey{}, turn)
}

// TurnFromContext returns the number of the turn whose hook, model
// call or tool call the context belongs to, as the turn's events carry
// it, or 0 outside a turn: before a run's first turn, in the batch of
// calls a resume approved, whose events carry turn 0, and outside a
// loop.
func TurnFromContext(ctx context.Context) int {
	turn, _ := ctx.Value(turnKey{}).(int)
	return turn
}

type requestKey struct{}

// ContextWithRequest attaches req, without its input, as the settings
// of the request a transform is called for. The loop attaches the
// request base it built for the turn, with the model name, the
// instructions and the definitions of the tools of the moment, before
// it calls the transform, so a transform that folds against a budget
// meant as a share of the model's context window counts what shares it
// (RFC 0001 The request, step 2; #279). The before-model-call hook runs
// after the transform and may still change them.
func ContextWithRequest(ctx context.Context, req openresponses.Request) context.Context {
	req.Input = nil
	return context.WithValue(ctx, requestKey{}, req)
}

// RequestFromContext returns the settings [ContextWithRequest] attached
// to ctx, and whether there were any. The request is a copy, each tool
// definition, the include list and the maps included, so a transform
// reads it and changes nothing the loop sends.
func RequestFromContext(ctx context.Context) (openresponses.Request, bool) {
	req, ok := ctx.Value(requestKey{}).(openresponses.Request)
	if !ok {
		return openresponses.Request{}, false
	}
	req.Tools = cloneTools(req.Tools)
	req.Include = slices.Clone(req.Include)
	req.Metadata = maps.Clone(req.Metadata)
	req.Extra = maps.Clone(req.Extra)
	return req, true
}

// cloneTools returns a copy of tools that shares nothing with it, each
// definition decoded again from its wire form.
func cloneTools(tools openresponses.Tools) openresponses.Tools {
	if tools == nil {
		return nil
	}
	data, err := json.Marshal(tools)
	var out openresponses.Tools
	if err != nil || json.Unmarshal(data, &out) != nil {
		// A definition that does not round-trip is shared, as given.
		return slices.Clone(tools)
	}
	return out
}

type foldRequestKey struct{}

// ContextWithFoldRequest marks ctx as the context of a transform call
// asked to fold whatever its budget. The loop marks the transform's
// context so when it rebuilds a request the server refused as longer
// than the model's context window: an attempt refused with
// openresponses.CodeContextLengthExceeded is not sent again unchanged
// (RFC 0001 Retry, #277). A host asks a transform of its own for a fold
// on the next request through that transform, as compact's FoldNext
// does.
func ContextWithFoldRequest(ctx context.Context) context.Context {
	return context.WithValue(ctx, foldRequestKey{}, true)
}

// FoldRequested reports whether ctx was marked by
// [ContextWithFoldRequest]: a transform that folds against a budget
// folds on this call whatever the estimate, as far as it can.
func FoldRequested(ctx context.Context) bool {
	v, _ := ctx.Value(foldRequestKey{}).(bool)
	return v
}

// RunContext returns the context of the run a tool call, a hook, the
// transform or the model call serves: the values of the context the
// run was started with, the run ID among them, cancelled when the run
// is aborted, through [Agent.Abort], [Agent.AbortCause] or the
// cancellation of the context given to Prompt, and not when the batch
// ends or the run ends by itself. It is what a tool derives background work from that must
// outlive its call and not the run's abort: a task that returns at
// once and reports later, a watcher, a detached child. Once the run
// has ended, Agent.Abort reaches the agent's next run and not this
// one, so work that must be stoppable after that keeps a cancel of its
// own. [Config.ToolRecorder] is on it, so a job that writes the handle
// of what it started with agenttool.WriteRecord reaches the record. The
// call it serves is not: a root run's context carries no call, and a
// child run's, one a tool started on the context of its own call as
// tools/agent does, carries the call that started the child. So a job
// names its call with agenttool.WithCall(rc, call), as tools/agent does
// for a detached child, and one in a child that does not is taken for
// the work of the parent's call. Where a record written after the run
// has ended is filed is the recorder's to say; a session recorder files
// it at the leaf of the session of the run the job came from, the
// child's when the child was given its session ID with
// session.Recorder.ChildContext and the recorder's own otherwise, and
// names the call when that session holds it. The transcript, the invoker, the tool
// elicitor and the steer signal of the call belong to its batch and
// are not on it; a job that needs one carries it from the call's
// context. It reports false outside a loop. Each run registers it with the context
// it was started with until that context ends or the run is aborted,
// so a host that prompts every run with one long-lived cancellable
// context keeps one small registration per finished run until then.
func RunContext(ctx context.Context) (context.Context, bool) {
	rc, ok := ctx.Value(runContextKey{}).(context.Context)
	return rc, ok
}

// Steered returns a channel that is closed when an item is steered into
// the run the tool serves, with [Agent.Steer] or [Agent.Queue], after
// its batch began or before it and not yet drained, so a tool that only
// waits, a sleep, a poll, a wait on another agent, selects on it and
// returns early with what it has; the steered item then joins the run
// after the batch, as ever. The loop does not cut the tool: hearing the
// steer is the tool's choice. It returns nil outside an agent's run,
// and a nil channel never closes.
func Steered(ctx context.Context) <-chan struct{} {
	ch, _ := ctx.Value(steeredKey{}).(<-chan struct{})
	return ch
}

// linkRunContext returns the context RunContext hands a run's tools:
// the values of ctx, cancelled with ctx's cause when ctx is, or by the
// cancel returned, and released from ctx once it is cancelled either
// way.
func linkRunContext(ctx context.Context) (context.Context, context.CancelCauseFunc) {
	runCtx, runCancel := context.WithCancelCause(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() { runCancel(context.Cause(ctx)) })
	context.AfterFunc(runCtx, func() { stop() })
	return runCtx, runCancel
}

func (c Config) validate() error {
	if c.Model == nil {
		return ErrNoModel
	}
	if c.ToolProvider == nil {
		if err := agenttool.Set(c.Tools).Validate(); err != nil {
			return fmt.Errorf("agentturn: %w", err)
		}
	}
	return nil
}

// BaseRequest returns the request every turn starts from: Config.Request
// with the loop-owned transport members set (store false, stream true,
// no previous_response_id), ModelName, Instructions, Reasoning and Text
// applied over it, RequestExtra merged over its Extra, and the tool
// definitions of the moment. Only Input is added by the loop; a
// recorder uses this to write the initial settings.
func (c Config) BaseRequest(ctx context.Context) openresponses.Request {
	return c.baseRequest(c.tools(ctx))
}

// baseRequest is BaseRequest over tools already resolved, so the loop
// consults ToolProvider once per turn.
func (c Config) baseRequest(tools agenttool.Set) openresponses.Request {
	store := false
	req := c.Request
	req.Input = nil
	req.Tools = tools.Definitions()
	req.Store = &store
	req.Stream = true
	req.StreamOptions = nil
	req.PreviousResponseID = ""
	if c.ModelName != "" {
		req.Model = c.ModelName
	}
	if c.Instructions != "" {
		req.Instructions = c.Instructions
	}
	if !c.Reasoning.IsZero() {
		req.Reasoning = c.Reasoning
	}
	if !c.Text.IsZero() {
		req.Text = c.Text
	}
	if len(c.Request.Metadata) > 0 {
		req.Metadata = make(map[string]string, len(c.Request.Metadata))
		for k, v := range c.Request.Metadata {
			req.Metadata[k] = v
		}
	}
	if len(c.Request.Extra) > 0 || len(c.RequestExtra) > 0 {
		req.Extra = make(map[string]any, len(c.Request.Extra)+len(c.RequestExtra))
		for k, v := range c.Request.Extra {
			req.Extra[k] = v
		}
		for k, v := range c.RequestExtra {
			req.Extra[k] = v
		}
	}
	if len(c.Request.Include) > 0 {
		req.Include = append([]openresponses.Include(nil), c.Request.Include...)
	}
	return req
}

// runner is one run of the loop. send delivers an event and returns an
// error to abort the run; steer and followUp drain the queues when set,
// each item with how it was queued and the trigger it was queued with.
type runner struct {
	// response is the run's last response, which a stop after it reads
	// whether the output limit cut.
	response *openresponses.Response
	// output is where the items the turn's response added start in the
	// transcript, as kept: an OutputGuard's replacement in place of the
	// message it replaced.
	output int
	// whole reports that the turn's response arrived complete: a failure
	// after it lost no call of it.
	whole      bool
	cfg        Config
	transcript Transcript
	send       func(Event) error
	steer      func() []TurnInput
	followUp   func() []TurnInput
	// parked drains the items event producers handed over (agenttool
	// RFC 0002, Part III), which the run takes at its first drain and
	// never mid-run: an event does not steer. nil for the low-level
	// loop.
	parked func() []TurnInput
	// last drains both queues for a run that would otherwise end and,
	// when they are empty, marks it past its last drain in the same
	// step; closing marks it so when the run decides to stop, and
	// reports whether anything is still queued. Both are nil for the
	// low-level loop, which has no queues to deliver into.
	last    func() []TurnInput
	closing func() bool
	// runID, when set before the run, is the ID the run takes, minted
	// where the run was started so the agent names it from then on.
	runID string
	// steered returns the channel a steer closes, for the batch about
	// to run; nil when nothing can steer the run.
	steered func() <-chan struct{}
	// runCtx is the context RunContext hands a tool: the run's values,
	// cancelled on abort and not when the run ends by itself.
	runCtx context.Context
	// tasks is the agent's tasks, put on every call's context, which
	// takes each task a call hands back; nil for the low-level loop and
	// an agent whose Config.Tasks is unset (experimental, agenttool RFC
	// 0002).
	tasks *agentTasks
	// agent is the agent whose event inboxes and consent the calls'
	// contexts carry, nil for the low-level loop and an agent with
	// neither Config.Events nor Config.Consent (agenttool RFC 0002).
	agent *Agent
	// inputsRecorded runs once the items a drain took are appended
	// (appendArrived): it saves the watched sources' cursors of the
	// events among them, so no cursor passes an event the transcript
	// does not hold; nil for the low-level loop.
	inputsRecorded func()
	// inputsDropped runs instead when the append failed: the cursors
	// taken with the items are not saved. nil for the low-level loop.
	inputsDropped func()
	// eventOrigins is where the event items of the transcript came from,
	// the agent's; the low-level loop makes its own on first use.
	eventOrigins *itemOrigins
	// resuming is set for a run Agent.Resume started, whose leading
	// outputs answer pending calls rather than carry what the trigger
	// sent.
	resuming bool

	// notes are the notes waiting on the outputs of the batch they
	// belong to, in the order they are appended. A note is appended
	// once every call of its batch has its output, so nothing comes
	// between a model's calls and their outputs: after the batch's
	// outputs when the batch completes, and otherwise, when a call is
	// deferred or the batch is cut, after the answers of the run that
	// completes it. A Resume's notes and those an earlier run left join
	// here before anything runs.
	notes []Note
	// reported is the waiting set the last notes_held reported, or the
	// one the run started with.
	reported []Note
	// resumeNotes are the notes of a Resume's output answers, each of
	// which joins notes once its own output is appended.
	resumeNotes []answerNote
	// noteMu guards roots and callNotes, which a nested call writes
	// from the goroutine of the tool that made it.
	noteMu sync.Mutex
	// roots maps a nested call to the call of the batch it was made
	// under, whatever depth it was made at.
	roots map[string]string
	// callNotes holds, by the batch's call, the notes said under it:
	// an accept's note on a nested call it made, and what the user
	// said answering a question its tool asked.
	callNotes map[string][]Note
	// noteKeys are the keys of callNotes in the order each first had a
	// note, so notes no batch call takes are held in the order said.
	noteKeys []string
	// batchCalls are the calls of this run's batches, which a note said
	// under a call is held with.
	batchCalls map[string]bool

	// hookMu serialises the tool hooks. A nested call runs on the
	// goroutine of the tool that made it, so without it two tools of
	// one batch would enter BeforeToolCall at once, and a nested
	// call's AfterToolCall would run beside the batch's. It is held
	// across the hook alone, never across an emit or a tool, so the
	// only way to block on it is to call Invoke from inside a hook.
	hookMu sync.Mutex

	// nestedMu guards recorded and nestedRan, which a nested call
	// reads and writes from the goroutine of the tool that made it.
	nestedMu sync.Mutex
	// recorded holds, by parent, the nested calls a record holds under
	// the calls a Resume approved, each consumed once an invocation
	// matches it.
	recorded map[string][]*recordedCall
	// nestedRan holds, by the batch call they were made under, the
	// nested calls this run made, for the pending list of a run that
	// leaves that call pending.
	nestedRan map[string][]NestedRecord

	turn  int
	added Transcript
	// ctx is the run's context, for the hooks the stream calls.
	ctx context.Context
	// mark is the length of the transcript after the previous turn's
	// response, so the next turn_start can name what was appended since.
	mark int
	// arrived is what joined the transcript since the previous turn's
	// response, each item with how it came, for the next turn's
	// BeforeTurn and turn_start; it opens with the items the transcript
	// already ended with when the run started that the model did not
	// produce, which the first turn answers.
	arrived []TurnInput
	// deferred holds the IDs of the calls a hook handed to the caller
	// during this run, so the run end can say why they are pending,
	// each with the arguments it was held with, which its decision may
	// have rewritten, and the decision that held it.
	deferred map[string]heldCall
	// callTools holds the tool each call of this run's batches resolved
	// to, so a pending call carries the tool a prompt asks about.
	callTools map[string]agenttool.Tool
	// undispatched holds the IDs of the calls whose tool_dispatch a
	// subscriber refused, so the run end can say their tools never ran.
	// It is written on the loop's goroutine as the batch is drained.
	undispatched map[string]bool
	// dispatched holds each call this run handed to its tool, with the
	// key and the arguments it was handed over with, so the run end can
	// say which calls may have run and how. It is written on the loop's
	// goroutine once a batch is drained.
	dispatched map[string]handOff
	// approved holds the IDs of the calls a Resume approved, so one cut
	// before its dispatch reads as never handed over rather than as
	// waiting for an answer it has had.
	approved map[string]bool
	// approvedWith are the arguments each approval of this run was given
	// for, where they are not the call's own: a call that ends the run
	// not handed to its tool is left pending with them.
	approvedWith map[string]json.RawMessage
	// prior is what the agent knew of the calls pending when the run
	// started, so a call this run did not dispatch keeps the reason and
	// the key an earlier run gave it.
	prior []PendingCall
	// reserved holds the call IDs the agent reserved, which a call the
	// model makes must not take. The agent does not change it while the
	// run is active. ctxReserved holds those the run's context names.
	reserved, ctxReserved map[string]bool
	// reasoning says which model produced the reasoning items of the
	// transcript it knows, so a request leaves another model's out.
	reasoning ReasoningModels
	// persons names the person's own messages of the transcript it
	// knows, which the transform reads from its context (#298).
	persons PersonMessages
	// quarantine holds the items every request leaves out or sends as
	// a placeholder: the agent's, shared, or the run's own for Run.
	quarantine *quarantine

	// held are the completed items of the attempt in flight that the
	// transcript does not have yet, because nothing has committed the
	// attempt: a reasoning item a model opens before its answer. They
	// are appended when the attempt commits and dropped when it ends
	// without committing.
	held []heldItem
	// callAt maps the output index of every function call the attempt
	// in flight opened or completed, the held ones included, to the
	// last call there and the call ID the loop decided for it: the
	// model's when it names no other call, one of the loop's own when
	// it is empty or taken. callItems maps the item ID of each such
	// call that has one to the same ID, and names the call when it has
	// one: a stream that opens a second call at the index of the first,
	// as Ollama's does, gives each its own. decided holds every ID
	// decided in the attempt, which a later call may not take.
	callAt    map[int]callSlot
	callItems map[string]string
	decided   map[string]bool
	// opened are the items of the attempt in flight in the order they
	// opened, each with its output index and, once it is done, the item
	// as completed, so the guard sees an earlier item as the loop
	// completed it, a replacement included.
	opened []openedItem
}

// callSlot is the last function call opened at an output index: the
// call ID decided for it and the item ID it carried, "" for none.
type callSlot struct{ id, itemID string }

// openedItem is an item of the attempt in flight: its output index,
// the item as completed once it is done, and, for a function call, the
// item ID the stream gave it and the call ID the model gave it, the
// last each event carried, by which renameCalls pairs the completed
// response's calls with the ones the transcript took.
type openedItem struct {
	index int
	done  openresponses.Item
	// itemID and modelCallID are the function call's as the model sent
	// them, "" for none; done carries the call ID the loop decided.
	itemID, modelCallID string
	// call says the item opened as a function call, and callID is the
	// call ID decided as it opened, which the call keeps when only the
	// terminal response completes it.
	call   bool
	callID string
	// fromResponse says done is a function call the terminal response
	// completed, which the stream opened and never completed or never
	// opened at all: the attempt appends it after renameCalls (#236).
	fromResponse bool
}

// heldItem is a completed item waiting for its attempt to commit.
type heldItem struct {
	item        openresponses.Item
	responseID  string
	modelCallID string
}

// emit delivers one event to the consumer. An Agent serialises them
// behind its own barrier, whichever goroutine raised them; the
// low-level loop's channel takes one send at a time.
func (r *runner) emit(ev Event) error { return r.send(ev) }

// beforeToolCall runs the hook for one call, one goroutine at a time.
func (r *runner) beforeToolCall(ctx context.Context, info ToolCallInfo) (*ToolDecision, error) {
	r.hookMu.Lock()
	defer r.hookMu.Unlock()
	return r.cfg.BeforeToolCall(context.WithValue(ctx, inHookKey{}, r), info)
}

// inHookKey carries the runner whose tool hook runs under a context.
type inHookKey struct{}

// afterToolCall runs the hook for one result, one goroutine at a time.
func (r *runner) afterToolCall(ctx context.Context, info ToolResultInfo) (*ToolOverride, error) {
	r.hookMu.Lock()
	defer r.hookMu.Unlock()
	return r.cfg.AfterToolCall(context.WithValue(ctx, inHookKey{}, r), info)
}

// errStop carries a run end reason out of a phase.
type errStop struct {
	reason Reason
	cause  StopCause
	err    error
	// withheld says OutputGuard withheld a message of the response in
	// flight, which is what stopped the run.
	withheld bool
	// incomplete and refusal are the details and the refusal text of
	// the response a content filter stop ended the run on.
	incomplete *openresponses.IncompleteDetails
	refusal    string
}

func (e *errStop) Error() string {
	if e.err != nil {
		return string(e.reason) + ": " + e.err.Error()
	}
	return string(e.reason)
}

// stop carries reason and err out of a phase.
func stop(reason Reason, err error) error { return &errStop{reason: reason, err: err} }

// stopped carries a stop with its cause out of a phase.
func stopped(cause StopCause, err error) error {
	return &errStop{reason: ReasonStopped, cause: cause, err: err}
}

// approval is a pending call the caller approved through Agent.Resume:
// it runs before the first model call of the run, with args in place of
// the call's own when set, note, when set, appended after the batch's
// outputs, by and reason saying who approved it and why, for the
// record, and key, when set, as the idempotency key in place of a new
// one. decide is set for a call nothing has decided, one that never
// started, whose approval BeforeToolCall still rules on.
type approval struct {
	call *openresponses.FunctionCall
	args json.RawMessage
	note string
	// held is the note of the decision that held the call, said when
	// the approval releases it.
	held   string
	by     string
	reason string
	key    string
	decide bool
	// nested are the nested calls the record holds under the call,
	// which its tool's invocations are matched against.
	nested []NestedRecord
}

// answerNoteItem is the message an answer's note reaches the model as,
// in the voice of whoever answered: a user message for a person, "human"
// or an answer that names nobody, and a developer message for anyone
// else, a policy or another model, whose words are not the user's.
func answerNoteItem(note, by string) openresponses.Item {
	if by == "" || by == "human" {
		return openresponses.UserText(note)
	}
	return openresponses.DeveloperText(note)
}

// saidUnder is the trigger the note of an answer by by, given while a run under
// run goes on, is said under: what a person says is theirs, so a fold keeps it
// ([PersonMessages]). It is run's when that is the person's, or the caller's of a
// served agent with an answer that names nobody. A person named on any other run
// is only known to be one. A policy's words, another model's, and those of nobody
// named on a run no person began are under none.
func saidUnder(by string, run Trigger) Trigger {
	switch by {
	case "":
		if run.Kind == TriggerHuman || run.Kind == TriggerA2A {
			return run
		}
	case agenttool.ByHuman:
		if run.Kind == TriggerHuman {
			return run
		}
		return Trigger{Kind: TriggerHuman}
	}
	return Trigger{}
}

// answerNote is the note on a Resume's output answer, for the call it
// answers.
type answerNote struct {
	callID string
	item   openresponses.Item
}

// holdNotesOf queues the notes of a call of a batch: the person's and
// the decision's, then those said under it while it ran. A call that
// never reached its tool keeps its notes too, until it runs or is
// refused: a person's words are never dropped. What is said about it
// again, by a hook that decides it again or an answer a host retries,
// is said once ([runner.hold]).
func (r *runner) holdNotesOf(p *callState) {
	for _, n := range p.notes {
		n.CallID = p.call.CallID
		r.hold(n)
	}
	p.notes = nil
	r.noteMu.Lock()
	said := r.callNotes[p.call.CallID]
	delete(r.callNotes, p.call.CallID)
	r.noteKeys = slices.DeleteFunc(r.noteKeys, func(id string) bool { return id == p.call.CallID })
	r.noteMu.Unlock()
	for _, n := range said {
		n.CallID = p.call.CallID
		r.hold(n)
	}
}

// hold adds n to the waiting set unless a note equal to it is already
// held for the same call: the same call, the same mode, and the same
// item, a message by its role and text.
func (r *runner) hold(n Note) {
	for _, h := range r.notes {
		if h.CallID == n.CallID && h.Mode == n.Mode && sameNoteItem(h.Item, n.Item) {
			return
		}
	}
	r.notes = append(r.notes, n)
}

// sameNoteItem reports whether two notes' items say the same thing.
func sameNoteItem(a, b openresponses.Item) bool {
	am, aok := a.(*openresponses.Message)
	bm, bok := b.(*openresponses.Message)
	if aok && bok {
		return am.Role == bm.Role && am.Text() == bm.Text()
	}
	ja, errA := json.Marshal(a)
	jb, errB := json.Marshal(b)
	return errA == nil && errB == nil && string(ja) == string(jb)
}

// flushNotes appends the notes waiting on a batch that is now complete,
// each taken off the waiting set once it is appended, so a failure
// leaves the rest waiting.
func (r *runner) flushNotes() error {
	for len(r.notes) > 0 {
		n := r.notes[0]
		if n.Item == nil {
			// Nothing to say; appendOne would append nothing.
			r.notes = r.notes[1:]
			continue
		}
		// A note is in the transcript once appendOne has put it
		// there, whatever a subscriber of its item_end then says.
		before := len(r.transcript)
		err := r.appendOne(n.Item, n.Mode, Trigger{}, n.Trigger)
		if len(r.transcript) > before {
			r.notes = r.notes[1:]
		}
		if err != nil {
			return err
		}
	}
	return r.notesHeld()
}

// notesHeld reports the waiting set when it differs from what was last
// reported, emptied included, as a whole: a recorder that keeps the last
// report holds exactly what waits.
func (r *runner) notesHeld() error {
	if slices.EqualFunc(r.notes, r.reported, sameNote) {
		return nil
	}
	if err := r.emit(&NotesHeld{RunID: r.runID, Notes: slices.Clone(r.notes)}); err != nil {
		return err
	}
	r.reported = slices.Clone(r.notes)
	return nil
}

// sameNote reports whether two held notes are the same note.
func sameNote(a, b Note) bool {
	return a.CallID == b.CallID && a.Mode == b.Mode && a.Item == b.Item
}

// liveNotes is notes without the ones that say nothing, a nil item.
func liveNotes(notes []Note) []Note {
	return slices.DeleteFunc(slices.Clone(notes), func(n Note) bool { return n.Item == nil })
}

// adopt records that the nested call id was made under the call
// parent, so a note said under it waits on the batch call at its root.
func (r *runner) adopt(id, parent string) {
	if parent == "" {
		return
	}
	r.noteMu.Lock()
	defer r.noteMu.Unlock()
	if root, ok := r.roots[parent]; ok {
		parent = root
	}
	if r.roots == nil {
		r.roots = map[string]string{}
	}
	r.roots[id] = parent
}

// batchCall marks id a call of one of the run's batches.
func (r *runner) batchCall(id string) {
	r.noteMu.Lock()
	defer r.noteMu.Unlock()
	if r.batchCalls == nil {
		r.batchCalls = map[string]bool{}
	}
	r.batchCalls[id] = true
}

// sayUnder queues a note said under a call, behind its batch call's
// output: under the first of ids that is a call of a batch or one
// nested under it, and when none is, under the first that names a call
// at all, which the batch then holds as a stray ([runner.holdStrays]).
func (r *runner) sayUnder(note Note, ids ...string) {
	r.noteMu.Lock()
	defer r.noteMu.Unlock()
	id := ""
	for _, c := range ids {
		if root, ok := r.roots[c]; ok {
			id = root
			break
		}
		if r.batchCalls[c] {
			id = c
			break
		}
	}
	if id == "" {
		for _, c := range ids {
			if c != "" {
				id = c
				break
			}
		}
	}
	if id == "" {
		// Said under no call at all: the batch holds it as a stray.
		id = "-"
	}
	if r.callNotes == nil {
		r.callNotes = map[string][]Note{}
	}
	if _, ok := r.callNotes[id]; !ok {
		r.noteKeys = append(r.noteKeys, id)
	}
	r.callNotes[id] = append(r.callNotes[id], note)
}

// holdStrays holds the notes said under a call no call of the batch
// took ([runner.holdNotesOf]): one keyed by a call the loop never ran
// and nothing tied to the batch, or said after its call's notes were
// taken. They wait with the batch, in the order said, under the call
// they were said about, so a note is never left where nothing reads it.
func (r *runner) holdStrays() {
	r.noteMu.Lock()
	keys := r.noteKeys
	stray := r.callNotes
	r.noteKeys, r.callNotes = nil, nil
	r.noteMu.Unlock()
	for _, id := range keys {
		callID := id
		if callID == "-" {
			callID = ""
		}
		for _, n := range stray[id] {
			n.CallID = callID
			r.hold(n)
		}
	}
}

// noteSinkKey carries the runner whose hooks and tools run under a
// context, for [Ask] to hold a person's note with the call it is about.
type noteSinkKey struct{}

// notedKey marks the context of a question whose note a run's
// noteElicitor has taken, so an elicitor it wraps, another run's,
// leaves it alone.
type notedKey struct{}

// noteElicitor wraps the elicitor a run's tools ask through so that what
// the answerer says answering a tool's own question reaches the model,
// after the outputs of the call's batch, in its voice ([answerNoteItem]):
// the tool may not pass it on. An answer naming a decider the session
// format does not know is refused, as agenttool RFC 0001 requires: the
// tool gets an error, the harness failing to ask, and the note is not
// said. A question [Ask] puts about a call
// carries its note on the decision instead. A run inside a tool, a
// child agent's, wraps the elicitor it finds on its context, its
// parent's, so the note goes to the run whose tool asked: the
// innermost run takes it, and the runs around it do not.
func (r *runner) noteElicitor(elicit agenttool.Elicitor) agenttool.Elicitor {
	return answerNoting(elicit, func(note Note, callID string) { r.sayUnder(note, callID) })
}

// answerNoting is [runner.noteElicitor] with say told of each note and the call
// it was said under, for a question asked with no run to hold it.
func answerNoting(elicit agenttool.Elicitor, say func(note Note, callID string)) agenttool.Elicitor {
	return func(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
		mine := ctx.Value(notedKey{}) == nil
		if mine {
			ctx = context.WithValue(ctx, notedKey{}, true)
		}
		ans, err := elicit(ctx, q)
		if err != nil {
			return ans, err
		}
		if err := knownDecider(ans.By); err != nil {
			// Refused, never read as anyone's: the tool meets the
			// harness failing to ask.
			return agenttool.Answer{}, err
		}
		if ans.Note == "" || !mine {
			return ans, err
		}
		if _, asked := AskedCallFrom(ctx); asked {
			return ans, err
		}
		if call, ok := agenttool.CallFrom(ctx); ok {
			// The answerer's words, in their voice: a person's as a
			// user message, a rule's or another model's as the
			// harness's.
			say(Note{Item: answerNoteItem(ans.Note, ans.By), Mode: InputTool, Trigger: saidUnder(ans.By, TriggerFromContext(ctx))}, call.ID)
		}
		return ans, err
	}
}

// knownDecider refuses a decider an answer names that the session
// format does not know; empty names nobody, the user.
func knownDecider(by string) error {
	switch by {
	case "", agenttool.ByHuman, agenttool.ByPolicy, agenttool.ByAgent:
		return nil
	}
	return fmt.Errorf("agentturn: the answer names an unknown decider %q: an answer is by human, policy or agent, or names nobody", by)
}

// saidBy is how a note given with an answer reads to the model, named
// for the decider that gave it, where it travels inside another
// message rather than as one of its own.
func saidBy(by, note string) string {
	switch by {
	case agenttool.ByPolicy:
		return "The policy said: " + note
	case agenttool.ByAgent:
		return "Another agent said: " + note
	}
	return "The user said: " + note
}

// lowerFirst lowers the first letter of s, an ASCII one, for a phrase
// that goes mid-sentence.
func lowerFirst(s string) string {
	if s == "" || s[0] < 'A' || s[0] > 'Z' {
		return s
	}
	return string(s[0]+'a'-'A') + s[1:]
}

// run drives the loop and returns the RunEnd. terminate says the caller
// asked the run to end once the answers are in, without a model call.
// A panic in a tool is recovered by agenttool's executor into a
// PanicError the model sees as an error output; a panic in a hook or a
// subscriber is not recovered and unwinds without a RunEnd.
func (r *runner) run(ctx context.Context, prompts openresponses.Items, approved []approval, terminate bool) *RunEnd {
	if r.runID == "" {
		r.runID = openresponses.NewID("run")
	}
	r.mark = len(r.transcript)
	r.arrived = continuedInputs(r.transcript)
	r.ctxReserved = reservedFromContext(ctx)
	// Set for all of them before any runs: a run that ends before it
	// reaches a call leaves it as approved too.
	for _, ap := range approved {
		if ap.args != nil {
			if r.approvedWith == nil {
				r.approvedWith = map[string]json.RawMessage{}
			}
			r.approvedWith[ap.call.CallID] = ap.args
		}
	}
	// Everything the run calls, transform, hooks, model and tools, can
	// tell which run it serves.
	ctx = ContextWithRunID(ctx, r.runID)
	r.runCtx = ContextWithRunID(r.runCtx, r.runID)
	if r.cfg.ToolRecorder != nil {
		// A record a background job writes goes where its call's would,
		// stamped with no consent: only a recorder bound to the call
		// stamps one.
		r.runCtx = agenttool.ContextWithRecorder(r.runCtx, r.recorder())
	} else if fn, ok := agenttool.RecorderFrom(r.runCtx); ok {
		// One the run's context carried stamps none: no record of the
		// harness's, no consent.
		r.runCtx = agenttool.ContextWithRecorder(r.runCtx, stampConsentFor(fn, "", ""))
	}
	ctx = context.WithValue(ctx, runContextKey{}, r.runCtx)
	r.ctx = ctx
	end := &RunEnd{RunID: r.runID, Reason: ReasonDone}
	err := r.loop(ctx, prompts, approved, terminate)
	var stop *errStop
	switch {
	case err == nil:
	case errors.As(err, &stop):
		end.Reason = stop.reason
		end.Cause = stop.cause
		end.Err = stop.err
		end.Withheld = stop.withheld
		end.Incomplete = stop.incomplete
		end.Refusal = stop.refusal
		if end.Reason == ReasonStopped && end.Cause != StopGuard && end.Incomplete == nil {
			// A stop after a response the output limit cut, the stop
			// hook's, the turn limit's or a terminating result's, says
			// so as StopMaxOutputTokens does (#314).
			end.Incomplete = cutDetails(r.response)
		}
	case ctx.Err() != nil:
		end.Reason = ReasonAborted
		end.Err = context.Cause(ctx)
		if !errors.Is(err, context.Cause(ctx)) {
			// A subscriber or a hook failed for a reason of its own
			// while the run was being aborted: the abort is the reason
			// the run ended, and the failure rides on it rather than
			// vanishing.
			end.Err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
			// And it is reported on its own, so a consumer that stops
			// reading at the reason still finds it.
			end.Failure = err
		}
	default:
		end.Reason = ReasonError
		end.Err = err
	}
	end.Items = r.added
	// Whatever ended the run, the calls without an output are the
	// caller's to answer: the deferred ones on input_required, and the
	// ones an abort or a failure cut off before their outputs were
	// appended.
	end.Pending = r.pending()
	if len(end.Pending) == 0 && len(r.notes) > 0 {
		// Owed after outputs already in, with nothing left to wait on.
		end.Notes = slices.Clone(r.notes)
	}
	// Nothing is drained from here on, whatever ended the run, so an
	// item steered during run_end waits for the next run, and the agent
	// says so.
	r.ending()
	// A subscriber that fails on run_end cannot change the outcome; the
	// run has already ended.
	end.Quarantined = r.quarantined()
	_ = r.emit(end)
	return end
}

// pending lists the calls of the transcript without an output, each
// with why: deferred by a hook in this run, cut off after or before
// its dispatch in this run, or as the agent knew it when the run
// started. A call an earlier run dispatched that this one did not
// dispatch again is still the ambiguous call it was, with its key.
func (r *runner) pending() []PendingCall {
	calls := unansweredCalls(r.transcript)
	if len(calls) == 0 {
		return nil
	}
	mine := make(map[*openresponses.FunctionCall]bool, len(r.added))
	for _, item := range r.added {
		if call, ok := item.(*openresponses.FunctionCall); ok {
			mine[call] = true
		}
	}
	prior := make(map[string]PendingCall, len(r.prior))
	for _, p := range r.prior {
		prior[p.Call.CallID] = p
	}
	out := make([]PendingCall, len(calls))
	for i, call := range calls {
		before, known := prior[call.CallID]
		h, dispatched := r.dispatched[call.CallID]
		held, deferred := r.deferred[call.CallID]
		p := PendingCall{Call: call, Reason: PendingUnknown, Tool: r.callTools[call.CallID]}
		switch {
		case deferred:
			// A decision that rewrote the call's arguments and held it
			// decided on those, and an approval runs them.
			p.Reason, p.Decision = PendingDeferred, held.decision
			if held.args != nil && !sameArgs(held.args, orEmpty(nil, call.Arguments)) {
				p.Args = held.args
			}
		case dispatched:
			p.Reason, p.IdempotencyKey = PendingAborted, h.key
			if !sameArgs(h.args, orEmpty(nil, call.Arguments)) {
				p.Args = h.args
			}
		case known && before.MayHaveRun():
			// It may have run before this run, which did not run it
			// again, so it is as ambiguous as it was. A call held
			// after its dispatch that this run approved has its hold
			// answered and is left as a cut leaves one; a resume that
			// failed before its batch leaves it held.
			p.Reason, p.Dispatched, p.IdempotencyKey, p.Args = before.Reason, before.Dispatched, before.IdempotencyKey, before.Args
			p.Ran, p.RanWhere, p.Decision, p.Question = before.Ran, before.RanWhere, before.Decision, before.Question
			if before.Reason == PendingDeferred && r.approved[call.CallID] {
				p.Reason, p.Dispatched, p.Decision = PendingAborted, false, nil
			}
		case r.undispatched[call.CallID] || mine[call] || r.approved[call.CallID]:
			p.Reason = PendingUndispatched
		case known:
			// As the agent knew it, the arguments a decision held it
			// with included: a resume that failed before its batch
			// decided nothing new.
			p.Reason, p.Dispatched, p.IdempotencyKey, p.Args = before.Reason, before.Dispatched, before.IdempotencyKey, before.Args
			p.Ran, p.RanWhere, p.Decision, p.Question = before.Ran, before.RanWhere, before.Decision, before.Question
		}
		if args, ok := r.approvedWith[call.CallID]; ok && p.Reason == PendingUndispatched {
			p.Args = nil
			if !sameArgs(args, orEmpty(nil, call.Arguments)) {
				p.Args = args
			}
		}
		if p.Tool == nil {
			p.Tool = before.Tool
		}
		p.Nested = r.nestedOf(call.CallID, before.Nested)
		out[i] = p
	}
	// The notes still waiting go with the calls they wait on.
	out[len(out)-1].Notes = slices.Clone(r.notes)
	return out
}

// source says what the run begins from: a resume when a prompt answers
// a call the transcript left unanswered or the caller approved one,
// an input otherwise.
func (r *runner) source(prompts openresponses.Items, approved []approval) Source {
	if len(approved) > 0 {
		return SourceResume
	}
	open := map[string]bool{}
	for _, call := range unansweredCalls(r.transcript) {
		open[call.CallID] = true
	}
	for _, item := range unhideAll(prompts) {
		if out, ok := item.(*openresponses.FunctionCallOutput); ok && open[out.CallID] {
			return SourceResume
		}
	}
	return SourceInput
}

func (r *runner) loop(ctx context.Context, prompts openresponses.Items, approved []approval, terminate bool) error {
	trigger := TriggerFromContext(ctx)
	if err := r.emit(&RunStart{RunID: r.runID, Source: r.source(prompts, approved), Trigger: trigger}); err != nil {
		return err
	}
	// The outputs a prompt opens with answer pending calls, and arrive
	// as a resume's whether Resume or Prompt brought them; what follows
	// them is what the run was prompted with, or on a Resume the notes
	// the caller supplied. On a Resume the decisions say who gave the
	// outputs, so the trigger rides only on the notes; a Prompt's item
	// events carry it on every item, as before.
	answers := 0
	for _, item := range unhideAll(prompts) {
		if _, ok := item.(*openresponses.FunctionCallOutput); !ok {
			break
		}
		answers++
	}
	onAnswers, rest, onRest := trigger, InputPrompt, trigger
	if r.resuming {
		onAnswers, rest, onRest = Trigger{}, InputResume, Trigger{}
	}
	// An answer's note is reported held before its output is appended,
	// so a record never holds the output without the note: a process
	// that dies between them keeps it. It stays held only if the output
	// went in: a Resume that failed before leaves it with its caller,
	// whose retry says it once, and one that failed after keeps it.
	r.reported = slices.Clone(r.notes)
	for _, item := range prompts[:answers] {
		out, _ := Unhide(item)
		id := out.(*openresponses.FunctionCallOutput).CallID
		held := slices.Clone(r.notes)
		for _, n := range r.resumeNotes {
			if n.callID == id {
				r.hold(Note{Item: n.item, Mode: InputResume, Trigger: trigger, CallID: id})
			}
		}
		if err := r.notesHeld(); err != nil {
			r.notes = held
			return err
		}
		// The output is in once appendOne has put it in the transcript,
		// whatever a subscriber of its item_end then says.
		before := len(r.transcript)
		err := r.appendWith(openresponses.Items{item}, InputResume, Trigger{}, onAnswers)
		if len(r.transcript) == before {
			r.notes = held
		}
		if err != nil {
			return err
		}
	}
	if len(approved) == 0 {
		// Every pending call is answered, so the notes waiting on
		// them, and a Resume's, follow the answers; with approved calls
		// they wait for that batch's outputs too.
		if err := r.flushNotes(); err != nil {
			return err
		}
	}
	if err := r.appendWith(prompts[answers:], rest, onRest, trigger); err != nil {
		return err
	}
	if len(approved) == 0 && !terminate {
		// What was steered in while the agent was idle joins the run
		// before its first model call, as it would have joined a run in
		// flight before its next one. A run that begins with approved
		// calls drains after their batch, and a refusal leaves the
		// queue for the run that follows it.
		if err := r.appendArrived(append(r.drain(r.steer), r.drain(r.parked)...)); err != nil {
			return err
		}
	}
	if len(approved) > 0 {
		results, pending, err := r.approvedBatch(ctx, approved)
		if err != nil {
			return err
		}
		if len(pending) > 0 {
			// BeforeToolCall deferred a call that never started, as it
			// would have in the run that made it.
			r.ending()
			return stop(ReasonInputRequired, nil)
		}
		if cause, ok := terminates(results); ok && !terminate {
			return stopped(cause, nil)
		}
		// What was steered in while the caller was deciding goes to the
		// model with the answers, as after any batch, and what event
		// producers handed over before the run with it.
		if err := r.appendArrived(append(r.drain(r.steer), r.drain(r.parked)...)); err != nil {
			return err
		}
	}
	if terminate {
		return stopped(StopRefused, nil)
	}
	for {
		if ctx.Err() != nil {
			return stop(ReasonAborted, context.Cause(ctx))
		}
		r.turn++
		// Everything the turn calls can tell which turn it serves.
		ctx := ContextWithTurn(ctx, r.turn)
		r.ctx = ctx
		if r.cfg.BeforeTurn != nil {
			items, err := r.cfg.BeforeTurn(r.attributed(ctx), TurnStartInfo{RunID: r.runID, Turn: r.turn, Transcript: r.transcript, Inputs: copyInputs(r.arrived)})
			if err != nil {
				if errors.Is(err, ErrGuard) {
					return stopped(StopGuard, err)
				}
				return fmt.Errorf("agentturn: before-turn hook: %w", err)
			}
			if err := r.appendItems(items, InputHook); err != nil {
				return err
			}
		}
		tools := r.cfg.tools(ctx)
		if r.cfg.ToolProvider != nil {
			// A provided list is checked as Config.Tools was before the
			// run, once per turn, since it may change between turns.
			if err := tools.Validate(); err != nil {
				return fmt.Errorf("agentturn: turn %d: tool provider: %w", r.turn, err)
			}
		}
		resp, err := r.modelTurn(ctx, tools)
		if err != nil {
			return err
		}
		r.response = resp
		calls := resp.FunctionCalls()
		if filtered(resp) {
			// The provider refused the response: the run stops before
			// the batch, past its last drain, so what was steered in
			// stays queued. Its calls never run; each is closed with
			// the fixed text, so the transcript holds no call without
			// an output and the next run may start (#314).
			r.ending()
			made := make(Transcript, 0, len(calls))
			for _, call := range calls {
				made = append(made, call)
			}
			if err := r.closeCalls(made, RefusedCallOutput); err != nil {
				return err
			}
			return &errStop{reason: ReasonStopped, cause: StopContentFilter, incomplete: cloneDetails(resp.IncompleteDetails), refusal: refusalText(r.transcript[r.output:])}
		}
		results, pending, err := r.toolBatch(ctx, tools, calls)
		if err != nil {
			return err
		}
		if err := r.emit(&TurnEnd{RunID: r.runID, Turn: r.turn, Response: resp, ToolResults: results}); err != nil {
			return err
		}
		// Every stop after the turn is decided before the queues are
		// drained, and marks the run past its last drain as it is
		// decided, so an item steered during the turn stays queued for
		// the run that follows rather than being appended to a run that
		// will not call the model again.
		if len(pending) > 0 {
			r.ending()
			return stop(ReasonInputRequired, nil)
		}
		if r.cfg.ShouldStopAfterTurn != nil {
			halt, err := r.cfg.ShouldStopAfterTurn(r.attributed(ctx), TurnInfo{RunID: r.runID, Turn: r.turn, Response: resp, ToolResults: results, Final: len(calls) == 0, Transcript: r.transcript})
			if err != nil {
				r.ending()
				if errors.Is(err, ErrGuard) {
					return stopped(StopGuard, err)
				}
				return fmt.Errorf("agentturn: should-stop-after-turn hook: %w", err)
			}
			if halt {
				r.ending()
				return stopped(StopHook, nil)
			}
		}
		if cause, ok := terminates(results); ok {
			r.ending()
			return stopped(cause, nil)
		}
		if r.cfg.MaxTurns > 0 && r.turn >= r.cfg.MaxTurns {
			// The budget is spent: a turn with calls stops, and so does a
			// final turn with anything queued, which the run can no
			// longer answer; a final turn with nothing queued is done.
			if waiting := r.ending(); len(calls) > 0 || waiting {
				return stopped(StopMaxTurns, nil)
			}
			return answered(resp)
		}
		var queued []TurnInput
		if len(calls) > 0 {
			queued = r.drain(r.steer)
		} else {
			queued = r.drainLast()
			if len(queued) == 0 {
				return answered(resp)
			}
		}
		if err := r.appendArrived(queued); err != nil {
			return err
		}
	}
}

func (r *runner) drain(q func() []TurnInput) []TurnInput {
	if q == nil {
		return nil
	}
	return q()
}

// ending marks the run past its last drain and reports whether an item
// is still queued; the low-level loop has no queues.
func (r *runner) ending() bool {
	if r.closing == nil {
		return false
	}
	return r.closing()
}

// drainLast drains the steered items and then the follow-ups for a run
// that would otherwise end.
func (r *runner) drainLast() []TurnInput {
	if r.last != nil {
		return r.last()
	}
	return append(r.drain(r.steer), r.drain(r.followUp)...)
}

// continuedInputs returns the items t ends with that the model did not
// produce, after its last output, each as [InputContinued]: the
// function call outputs, the user and developer messages and the
// namespaced custom items a run started on t answers before anything
// it appends. Any other item, an assistant message, a function call, a
// reasoning item, ends the tail.
func continuedInputs(t Transcript) []TurnInput {
	start := len(t)
	for start > 0 && !modelProduced(t[start-1]) {
		start--
	}
	if start == len(t) {
		return nil
	}
	out := make([]TurnInput, 0, len(t)-start)
	for _, item := range t[start:] {
		out = append(out, TurnInput{Item: item, Mode: InputContinued})
	}
	return out
}

// modelProduced reports whether item is one the model produces rather
// than one a caller, a tool or the loop appended for it to answer.
func modelProduced(item openresponses.Item) bool {
	switch v := item.(type) {
	case nil:
		return true
	case *openresponses.FunctionCallOutput:
		return false
	case *openresponses.Message:
		return v.Role == openresponses.RoleAssistant
	}
	return !strings.Contains(item.ItemType(), ":")
}

// terminates says whether a batch's results end the run, and how: every
// result set Terminate, or some did. A result's Terminate means the
// tool answered on the model's behalf; the loop stops either way, and
// the cause tells a host whether the whole batch agreed.
func terminates(results []agenttool.Result) (StopCause, bool) {
	some, all := false, len(results) > 0
	for _, res := range results {
		if res.Terminate {
			some = true
		} else {
			all = false
		}
	}
	switch {
	case all:
		return StopTerminate, true
	case some:
		return StopPartialTerminate, true
	}
	return "", false
}

// appendItems adds items the loop itself appends, a hook's items, a
// batch's outputs and notes, the outputs closing a withheld response,
// to the transcript with their item events, each arriving as mode with
// no trigger.
func (r *runner) appendItems(items openresponses.Items, mode InputMode) error {
	return r.appendWith(items, mode, Trigger{}, Trigger{})
}

// appendWith appends items as arriving by mode: trigger is what the
// next turn's inputs carry for each, and endTrigger what each item_end
// carries, the run's for an item the run was prompted with. An item the
// caller marked with [Hidden], [Copied] or [WithProvenance] is
// unwrapped here, so the transcript and the request hold the item
// itself and only its events carry the marks.
func (r *runner) appendWith(items openresponses.Items, mode InputMode, trigger, endTrigger Trigger) error {
	for _, item := range items {
		if err := r.appendOne(item, mode, trigger, endTrigger); err != nil {
			return err
		}
	}
	return nil
}

// appendArrived appends the items a drain took from the queues, each
// as it was queued: steered, followed up or delivered, with the trigger
// its Queued report carried, and then runs inputsRecorded. Their item_end carries no trigger, as
// before; the run's trigger names what started the run, not them.
func (r *runner) appendArrived(inputs []TurnInput) error {
	for _, in := range inputs {
		if err := r.appendOne(in.Item, in.Mode, in.Trigger, Trigger{}); err != nil {
			if r.inputsDropped != nil {
				r.inputsDropped()
			}
			return err
		}
	}
	if r.inputsRecorded != nil {
		r.inputsRecorded()
	}
	return nil
}

// copyInputs returns inputs for one reader, a hook or a subscriber: a
// list of its own, each provenance a copy, so a change one makes does
// not reach the next.
func copyInputs(inputs []TurnInput) []TurnInput {
	if inputs == nil {
		return nil
	}
	out := make([]TurnInput, len(inputs))
	for i, in := range inputs {
		in.Provenance = in.Provenance.clone()
		out[i] = in
	}
	return out
}

// appendOne appends one item the loop did not stream with its item
// events, and remembers how it arrived for the next turn's inputs.
func (r *runner) appendOne(item openresponses.Item, mode InputMode, trigger, endTrigger Trigger) error {
	if item == nil {
		return nil
	}
	prov := provenance(item)
	if prov != nil && !prov.Source.IsZero() {
		// The item's own source stands over the trigger it arrived
		// under, for it alone, as it does on its queued report.
		trigger = prov.Source
	}
	item, hidden, copied := marks(item)
	if err := r.emit(&ItemStart{RunID: r.runID, Turn: r.turn, Item: item, Hidden: hidden, Copied: copied, Provenance: prov}); err != nil {
		return err
	}
	if isEventItem(item) {
		if r.eventOrigins == nil {
			r.eventOrigins = &itemOrigins{}
		}
		r.eventOrigins.put(item, trigger)
	}
	r.transcript = append(r.transcript, item)
	r.added = append(r.added, item)
	r.arrived = append(r.arrived, TurnInput{Item: item, Mode: mode, Trigger: trigger, Provenance: prov.clone()})
	// The trigger the item's record names: the one it arrived under,
	// its own source over it, or, for a prompt a resume carries and a
	// note, the one its item_end carries.
	named := trigger
	if named.IsZero() {
		named = endTrigger
	}
	if r.persons == nil {
		r.persons = PersonMessages{}
	}
	r.persons.add(item, named, prov, hidden, copied)
	if err := r.emit(&ItemEnd{RunID: r.runID, Turn: r.turn, Item: item, Hidden: hidden, Copied: copied, Trigger: endTrigger, Provenance: prov.clone()}); err != nil {
		return err
	}
	return r.sayAfterLate(item)
}

// request builds the request for this turn from config and the
// filtered, transformed transcript, and returns beside it that list
// before the reasoning of other models was left out, from which a retry
// moved to another model rebuilds the input for that model, and the
// input the loop set, which the request still carries when the
// before-model-call hook kept it.
func (r *runner) request(ctx context.Context, tools agenttool.Set) (openresponses.Request, built, error) {
	return r.requestWith(ctx, tools, nil)
}

// requestWith is request with the transform given settings, when not
// nil, as the settings the request will carry in place of the
// configuration's: a retry's revision that moved the turn to another
// model is weighed as that model's request.
func (r *runner) requestWith(ctx context.Context, tools agenttool.Set, settings *openresponses.Request) (openresponses.Request, built, error) {
	return r.build(ctx, tools, settings, true)
}

// build is requestWith, building the request once more, when again is
// set, if the before-model-call hook quarantined an item the transform
// had folded into it, so the fold is made again without it.
func (r *runner) build(ctx context.Context, tools agenttool.Set, settings *openresponses.Request, again bool) (openresponses.Request, built, error) {
	outer := ctx
	// The transform and BeforeModelCall run under the attribution and
	// the quarantine too.
	ctx = r.attributed(ctx)
	// The settings come first, so the transform can weigh what the
	// request will carry beside the input (#279).
	req := r.cfg.baseRequest(tools)
	weighed := req
	if settings != nil {
		weighed = *settings
	}
	input := Transcript(append(openresponses.Items(nil), r.transcript...))
	if r.cfg.Transform != nil {
		var err error
		// The transform reads which items are the person's own
		// messages, which no hook or tool does (#298).
		tctx := context.WithValue(ContextWithRequest(ctx, weighed), personsKey{}, r.persons)
		tctx = context.WithValue(tctx, eventFramerKey{}, r)
		input, err = r.cfg.Transform(tctx, input)
		if err != nil {
			return openresponses.Request{}, built{}, fmt.Errorf("agentturn: transform: %w", err)
		}
	}
	b := built{filtered: r.cfg.filter()(input)}
	req.Input = r.inputFor(req.Model, b.filtered)
	b.input = req.Input
	if r.cfg.BeforeModelCall != nil {
		before, gen := req, r.quarantine.generation()
		if err := r.cfg.BeforeModelCall(ctx, &req); err != nil {
			// The call was never made; the request as built is the
			// record of what was refused, whether a policy stopped the
			// run or the hook failed.
			if eerr := r.emit(&ModelBlocked{RunID: r.runID, Turn: r.turn, Request: req, Err: err, Quarantined: r.quarantined()}); eerr != nil {
				return openresponses.Request{}, built{}, eerr
			}
			if errors.Is(err, ErrGuard) {
				return openresponses.Request{}, built{}, stopped(StopGuard, err)
			}
			return openresponses.Request{}, built{}, fmt.Errorf("agentturn: before-model-call hook: %w", err)
		}
		// A hook that moved the call to another model and kept the
		// loop's input is sent that input as built for the model.
		req = b.forModel(r, before, req)
		if r.quarantine.generation() != gen && again && r.cfg.Transform != nil && foldedAway(r.quarantine, r.transcript, input) {
			// The hook quarantined an item the transform had folded
			// into this request, a summary of it say: the request is
			// built again, so the fold is made without it (#281).
			return r.build(outer, tools, settings, false)
		}
		// The quarantine holds whatever input the hook returns: the
		// items it quarantined now, and quarantined items it put back,
		// as a hook that replaces the input with items from elsewhere
		// may. Applying it to the loop's own input changes nothing.
		own := sameSlice(req.Input, b.input)
		req.Input = r.quarantine.apply(req.Input)
		if own {
			b.input = req.Input
		}
	}
	// The input is final: the late outputs in it are offered with their
	// frames, at the positions they hold in what is sent.
	return r.presented(outer, r.offerLate(req, &b, tools)), b, nil
}

// presented runs the host's PresentRequest on req, the request about to
// be sent, and returns it. The hook may not change the input: a
// request whose input it changed is returned as it was given.
func (r *runner) presented(ctx context.Context, req openresponses.Request) openresponses.Request {
	if r.cfg.PresentRequest == nil {
		return req
	}
	asked := req.Input
	r.cfg.PresentRequest(r.attributed(ctx), &req)
	if !sameSlice(req.Input, asked) {
		req.Input = asked
	}
	return req
}

// offerLate returns req with, for every late output its input holds,
// the offer of what to send in its place when the adapter's provider
// takes no second output for a call: the frame ([Config.FrameLateResult]
// or [LateResultItem]) of the [LateResult] the item and the transcript
// give, at the item's position in req.Input
// ([openresponses.WithOffers]). The offers are made from the transcript
// each time a request is built and stored nowhere, and the frame is
// built from the item alone, so the same item is offered the same bytes
// on every request.
//
// The offers a hook set are the member as it stands when the request is
// built, after BeforeModelCall, before the loop adds its own: the first
// call for a built request takes them as the hook's, and the loop's are
// the entries it puts before them. The loop never tells its own entries
// from the hook's by comparing them. A request revised or built anew for
// a retry or a fold is offered again from the hook's offers of its
// build, each kept only if every position it names is in the new input
// and the loop's fresh offers do not take it, or, when the revision
// left the member in the form WithOffers wrote it, from the entries that
// follow the loop's own; a revision that returned a decoded copy, or
// cut the list, is read from the build's list. An entry whose positions
// exceed the new input, or overlap a position the loop offers, is
// dropped, and the loop's offers are made again.
func (r *runner) offerLate(req openresponses.Request, b *built, tools agenttool.Set) openresponses.Request {
	ours := r.frameOffers(req.Input, tools)
	var hook []openresponses.Presentation
	if !b.offerMade {
		// The member as BeforeModelCall left it.
		list, isList := req.Extra[openresponses.MemberOffers].([]openresponses.Presentation)
		if !isList {
			var err error
			if list, err = openresponses.RequestOffers(req); err != nil {
				// A member the loop cannot read is the hook's; the
				// adapter refuses it as it would any malformed member.
				return req
			}
		}
		b.hook, b.offerMade = list, true
		hook = list
	} else {
		hook = b.hook
		if list, ok := req.Extra[openresponses.MemberOffers].([]openresponses.Presentation); ok && len(list) >= b.own {
			hook = list[b.own:]
		}
		hook = slices.DeleteFunc(slices.Clone(hook), func(p openresponses.Presentation) bool {
			return slices.ContainsFunc(p.Of, func(pos int) bool { return pos >= len(req.Input) })
		})
	}
	merged := slices.Clone(ours)
	for _, p := range hook {
		if !slices.ContainsFunc(ours, func(o openresponses.Presentation) bool {
			return slices.ContainsFunc(p.Of, func(pos int) bool { return slices.Contains(o.Of, pos) })
		}) {
			merged = append(merged, p)
		}
	}
	b.own = len(ours)
	if len(merged) == 0 && req.Extra[openresponses.MemberOffers] == nil {
		return req
	}
	return openresponses.WithOffers(req, merged)
}

// frameOffers is the offer for each late output, event item and event
// gap item in input, by position: what the model is sent in its place.
func (r *runner) frameOffers(input openresponses.Items, tools agenttool.Set) []openresponses.Presentation {
	var offers []openresponses.Presentation
	for i, item := range input {
		if isEventItem(item) {
			offers = append(offers, openresponses.Presentation{Of: []int{i}, Items: openresponses.Items{r.frameOfEvent(item)}})
			continue
		}
		out, ok := item.(*openresponses.FunctionCallOutput)
		if !ok || out == nil {
			continue
		}
		l, ok := openresponses.ItemLate(out)
		if !ok {
			continue
		}
		tool := r.callName(out.CallID, input)
		late := r.tasks.lateResultOf(out, l, tool, toolNamed(tools, tool))
		offers = append(offers, openresponses.Presentation{Of: []int{i}, Items: openresponses.Items{frameLate(r.cfg, late)}})
	}
	return offers
}

// frameOfEvent is the frame of an event item or an event gap item: what
// the model reads in its place, built from the item and from where the
// agent remembers it came from. An item that does not decode is framed
// as an event of an unknown origin, never left without one.
func (r *runner) frameOfEvent(item openresponses.Item) openresponses.Item {
	origin, _ := r.eventOrigins.originOfItem(item)
	if occ, ok := agenttool.EventOf(item); ok {
		return frameEvent(r.cfg.FrameEvent, DeliveredEvent{Origin: origin, Event: occ, Trigger: origin.trigger(occ)})
	}
	gap, _ := agenttool.EventGapOf(item)
	return frameEvent(r.cfg.FrameEvent, DeliveredEvent{Origin: origin, Note: gapNote(origin, gap), Trigger: origin.trigger(agenttool.EventOccurrence{})})
}

// callName is the name of the function call with call id callID, the
// last one before its output in input, or else in the transcript.
func (r *runner) callName(callID string, input openresponses.Items) string {
	for _, items := range []openresponses.Items{input, openresponses.Items(r.transcript)} {
		for i := len(items) - 1; i >= 0; i-- {
			if c, ok := items[i].(*openresponses.FunctionCall); ok && c != nil && c.CallID == callID {
				return c.Name
			}
		}
	}
	return ""
}

// toolNamed is the tool of tools called name, nil when it has none.
func toolNamed(tools agenttool.Set, name string) agenttool.Tool {
	if name == "" {
		return nil
	}
	for _, t := range tools {
		if t.Name() == name {
			return t
		}
	}
	return nil
}

// foldedAway reports whether an item of transcript the quarantine holds
// is not among what the transform returned, sent: the transform folded
// it, or left it out, so what it returned may still carry its content.
func foldedAway(q *quarantine, transcript, sent Transcript) bool {
	kept := make(map[openresponses.Item]bool, len(sent))
	for _, item := range sent {
		if item != nil && reflect.TypeOf(item).Comparable() {
			kept[item] = true
		}
	}
	for _, item := range transcript {
		if item != nil && reflect.TypeOf(item).Comparable() && !kept[item] && q.has(item) {
			return true
		}
	}
	return false
}

// built is what request built a turn's input from: filtered, the
// transformed, filtered list, and input, the list the loop set as the
// request's input, for filtered's model.
type built struct {
	filtered Transcript
	input    openresponses.Items
	// hook is the offers a hook set on the request when it was built, and
	// own how many entries the loop put before them ([runner.offerLate]),
	// so a request revised is offered again from them; offerMade says the
	// request was offered once.
	hook      []openresponses.Presentation
	own       int
	offerMade bool
}

// forModel returns req with its input rebuilt for model when req still
// carries the input the loop built and names another model than the
// one it was built for, so a retry the policy moved to another model
// sends no reasoning another model produced (#286). A request whose
// input a hook or the revision replaced is the hook's, and is returned
// as it is.
func (b *built) forModel(r *runner, prev, req openresponses.Request) openresponses.Request {
	if req.Model == prev.Model || !sameSlice(req.Input, b.input) || !sameSlice(prev.Input, b.input) {
		return req
	}
	req.Input = r.inputFor(req.Model, b.filtered)
	b.input = req.Input
	return req
}

// inputFor is the input a request naming model carries, from the
// transformed, filtered list: without the reasoning another model
// produced, and under the quarantine (RFC 0001 The request, step 3).
func (r *runner) inputFor(model string, filtered Transcript) openresponses.Items {
	return r.quarantine.apply(r.reasoning.For(model, filtered))
}

// sameItems reports whether a and b hold the same items, in order: the
// very items, or items alike in every member, such as the placeholder
// the quarantine makes afresh for one output on every request, so a
// request rebuilt to the same content reads as unchanged.
func sameItems(a, b openresponses.Items) bool {
	return slices.EqualFunc(a, b, func(x, y openresponses.Item) bool {
		if x == nil || y == nil || reflect.TypeOf(x) != reflect.TypeOf(y) {
			return x == nil && y == nil
		}
		if reflect.TypeOf(x).Comparable() && x == y {
			return true
		}
		return reflect.DeepEqual(x, y)
	})
}

// sameSlice reports whether a and b are the same slice: one backing
// array, one length.
func sameSlice(a, b openresponses.Items) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// modelTurn sends the turn's request, retrying a transient failure
// under Config.Retry, emitting item events, and appends the completed
// items to the transcript.
func (r *runner) modelTurn(ctx context.Context, tools agenttool.Set) (*openresponses.Response, error) {
	req, b, err := r.request(ctx, tools)
	if err != nil {
		return nil, err
	}
	inputs := append(openresponses.Items(nil), r.transcript[min(r.mark, len(r.transcript)):]...)
	if err := r.emit(&TurnStart{RunID: r.runID, Turn: r.turn, Request: req, Inputs: inputs, Arrived: copyInputs(r.arrived), Quarantined: r.quarantined()}); err != nil {
		return nil, err
	}
	start := len(r.transcript)
	r.output = start
	// call numbers the calls made, as model_retry reports them; attempt
	// numbers the ones the retry policy counts, which a fold after a
	// context-length refusal is not (#277). revised says the policy's
	// revision made the request in flight.
	folded, revised := false, false
	for call, attempt := 1, 1; ; call++ {
		resp, committed, err := r.stream(ctx, req)
		// What the attempt kept is the model its request named, however
		// it ended: after a revision, not the configuration's (#286).
		r.attribute(req.Model, r.transcript[start:])
		if err == nil {
			// The next turn's inputs are what joins from here.
			r.mark, r.arrived = len(r.transcript), nil
			return resp, nil
		}
		var halt *errStop
		if errors.As(err, &halt) {
			// OutputGuard stopped the run: a policy, not a failure to
			// retry or wrap. The withheld response goes on record
			// with what the transcript took from it, and the calls it
			// made before the message are closed, so the transcript is
			// a valid input for the next run.
			if halt.withheld && resp != nil {
				resp.Output = openresponses.Items(r.transcript[start:]).Clone()
				if err := r.emit(&ResponseEnd{RunID: r.runID, Turn: r.turn, Response: resp, Withheld: true}); err != nil {
					return nil, err
				}
			}
			if err := r.closeCalls(r.transcript[start:], WithheldCallOutput); err != nil {
				return nil, err
			}
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, stop(ReasonAborted, context.Cause(ctx))
		}
		if errors.Is(err, ErrGuard) {
			// The model, or a wrapper around it, refused the call with
			// an error marked as a guard's: a policy stop, never retried,
			// and recorded as an output guard's is. A response the
			// attempt had committed to goes on record withheld, with
			// what the transcript took from it, and the calls it made
			// are closed, so the transcript is a valid input for the
			// next run. One refused before anything of the answer opened
			// left nothing in the transcript and has no response_end: a
			// recorder writes the refused call as it writes one
			// BeforeModelCall refused.
			halt := &errStop{reason: ReasonStopped, cause: StopGuard, err: err}
			if resp != nil && committed {
				resp.Output = openresponses.Items(r.transcript[start:]).Clone()
				if err := r.emit(&ResponseEnd{RunID: r.runID, Turn: r.turn, Response: resp, Withheld: true}); err != nil {
					return nil, err
				}
				halt.withheld = true
			} else {
				// Nothing of the answer is in the transcript: the call
				// is reported refused, with what the provider billed.
				blocked := &ModelBlocked{RunID: r.runID, Turn: r.turn, Request: req, Err: err, Quarantined: r.quarantined()}
				if resp != nil {
					blocked.Usage = resp.Usage
				}
				if err := r.emit(blocked); err != nil {
					return nil, err
				}
			}
			if err := r.closeCalls(r.transcript[start:], WithheldCallOutput); err != nil {
				return nil, err
			}
			return nil, halt
		}
		if !committed && !folded && r.cfg.Transform != nil && openresponses.IsContextLengthExceeded(err) {
			// The server refused the request as longer than the model's
			// window. It is never sent again unchanged: the request is
			// rebuilt once through the transform with a fold asked for,
			// and sent as a retry when the fold changed the input. The
			// fold is reported and recorded as any other, before the
			// attempt it shortened (#277).
			folded = true
			var settings *openresponses.Request
			if revised {
				// The revision's model and settings stay, and the
				// transform weighs them, not the configuration's.
				settings = &req
			}
			next, nb, rerr := r.requestWith(ContextWithFoldRequest(ctx), tools, settings)
			if rerr != nil {
				return nil, rerr
			}
			if revised {
				input := next.Input
				if sameSlice(next.Input, nb.input) {
					input = r.inputFor(req.Model, nb.filtered)
					nb.input = input
				}
				next = req
				next.Input = input
				// The input is the revision's own: the offers made for
				// it are the loop's to make again.
				next = r.presented(ctx, r.offerLate(next, &b, tools))
				nb.hook, nb.own, nb.offerMade = b.hook, b.own, true
			}
			if !sameItems(next.Input, req.Input) {
				if err := r.emit(&ModelRetry{RunID: r.runID, Turn: r.turn, Attempt: call, Err: err, Request: next, Quarantined: r.quarantined()}); err != nil {
					return nil, err
				}
				req, b = next, nb
				continue
			}
		}
		if committed || attempt >= r.cfg.Retry.MaxAttempts || !r.cfg.Retry.retryable(err) {
			failed := fmt.Errorf("agentturn: model: %w", err)
			if !r.whole {
				if nerr := r.noteCut(); nerr != nil {
					return nil, errors.Join(failed, nerr)
				}
			}
			return nil, failed
		}
		delay := r.cfg.Retry.backoff(attempt, err)
		if revise := r.cfg.Retry.Revise; revise != nil {
			// The policy may move the turn to another model or another
			// setting; the record follows the event.
			next := req
			if out := revise(attempt, &next, err); out != nil {
				next = *out
			}
			// The model a request names is the model its input is built
			// for: a move to another model rebuilds the loop's input.
			req, revised = r.presented(ctx, r.offerLate(b.forModel(r, req, next), &b, tools)), true
		}
		if err := r.emit(&ModelRetry{RunID: r.runID, Turn: r.turn, Attempt: call, Err: err, Delay: delay, Request: req, Quarantined: r.quarantined()}); err != nil {
			return nil, err
		}
		if err := sleep(ctx, delay); err != nil {
			return nil, stop(ReasonAborted, context.Cause(ctx))
		}
		attempt++
	}
}

// cutCallsNote is said to the model after the outputs of the calls of a
// response that was cut off. The session module says the same of one a
// dead process left, in its own copy: a test there holds the two alike.
const cutCallsNote = "The response that made these calls was cut off as it was being written. It may have asked for more calls than these; no such further call ran. Call again what is still needed."

// noteCut holds [cutCallsNote] behind the calls of the turn's response,
// which a failure cut off, and reports it at once, so that a recorder has
// it before the response's entry. It is said once, after the last call's
// output. An abort is not such a failure: the person ended the response,
// and is not asked to have it made again. A response cut after a message
// and before its first call left no call to say it behind, so nothing is
// said of one: that case is not covered.
func (r *runner) noteCut() error {
	calls := unansweredCalls(r.transcript[r.output:])
	if len(calls) == 0 {
		return nil
	}
	r.hold(Note{CallID: calls[len(calls)-1].CallID, Mode: InputTool, Item: openresponses.DeveloperText(cutCallsNote)})
	return r.notesHeld()
}

// closeCalls appends an output of the fixed text for each function
// call among items without one: [WithheldCallOutput] for the part of
// the transcript a withheld response added, [RefusedCallOutput] for the
// calls of a response the provider's content filter ended. Those calls
// were never dispatched; nothing else answers them.
func (r *runner) closeCalls(items Transcript, text string) error {
	var outputs openresponses.Items
	for _, call := range unansweredCalls(items) {
		outputs = append(outputs, openresponses.MarkError(&openresponses.FunctionCallOutput{CallID: call.CallID, Output: openresponses.FunctionCallOutputData{Text: text}}))
	}
	return r.appendItems(outputs, InputTool)
}

// answered ends a run whose last response, resp, made no calls and
// left nothing queued: done, or stopped with [StopMaxOutputTokens] and
// the response's details when the response was cut at its output limit
// or ended incomplete naming no reason, its text still the answer.
func answered(resp *openresponses.Response) error {
	details := cutDetails(resp)
	if details == nil {
		return nil
	}
	return &errStop{reason: ReasonStopped, cause: StopMaxOutputTokens, incomplete: details}
}

// cutDetails returns a copy of the incomplete_details of resp when the
// output limit cut it, reason max_output_tokens, or it ended incomplete
// naming no reason, which reads the same: with no details, or details
// whose reason is empty (#317), the copy names max_output_tokens, any
// extension members kept. It is nil otherwise.
func cutDetails(resp *openresponses.Response) *openresponses.IncompleteDetails {
	if resp == nil || resp.Status != openresponses.ResponseStatusIncomplete {
		return nil
	}
	d := resp.IncompleteDetails
	if d == nil {
		return &openresponses.IncompleteDetails{Reason: openresponses.IncompleteReasonMaxOutputTokens}
	}
	switch d.Reason {
	case openresponses.IncompleteReasonMaxOutputTokens:
		return cloneDetails(d)
	case "":
		c := cloneDetails(d)
		c.Reason = openresponses.IncompleteReasonMaxOutputTokens
		return c
	}
	return nil
}

// filtered reports whether the provider ended resp incomplete with
// content_filter.
func filtered(resp *openresponses.Response) bool {
	return resp != nil && resp.Status == openresponses.ResponseStatusIncomplete &&
		resp.IncompleteDetails != nil && resp.IncompleteDetails.Reason == openresponses.IncompleteReasonContentFilter
}

// cloneDetails copies d and its extension members, so the end does not
// share them with the response the transcript's subscribers hold.
func cloneDetails(d *openresponses.IncompleteDetails) *openresponses.IncompleteDetails {
	if d == nil {
		return nil
	}
	c := *d
	c.Extra = maps.Clone(d.Extra)
	return &c
}

// refusalText joins the refusal parts of the assistant messages among
// items, the transcript's items of a response, in order, a line each:
// what the transcript kept, so an OutputGuard's replacement stands in
// for the message it replaced, as it does for the answer.
func refusalText(items Transcript) string {
	var parts []string
	for _, item := range items {
		m, ok := item.(*openresponses.Message)
		if !ok || m.Role != openresponses.RoleAssistant {
			continue
		}
		for _, part := range m.Content {
			if p, ok := part.(*openresponses.Refusal); ok && p.Refusal != "" {
				parts = append(parts, p.Refusal)
			}
		}
	}
	return strings.Join(parts, "\n")
}

// sleep waits for d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stream runs one attempt at the request. committed reports that the
// attempt cannot be retried: a message or a function call opened, a
// subscriber failed, or the server answered with a terminal response.
// An item the attempt completed before it committed is held until the
// answer begins or the response arrives, and dropped when the attempt
// ends without one, so a failure between a reasoning summary and the
// first token leaves nothing behind and a response that arrives keeps
// everything it carried. The error is returned unwrapped so a retry
// policy sees the transport or wire error itself.
func (r *runner) stream(ctx context.Context, req openresponses.Request) (resp *openresponses.Response, committed bool, err error) {
	var acc openresponses.Accumulator
	var halt *errStop
	r.held, r.callAt, r.callItems, r.decided, r.opened = nil, nil, nil, nil, nil
	r.whole = false
	for ev, err := range openresponses.Events(ctx, r.cfg.Model, req) {
		if halt != nil {
			// OutputGuard withheld a message: the rest of the response
			// is read for its usage alone, and nothing of it reaches
			// the transcript or an event.
			if err != nil {
				break
			}
			acc.Add(ev)
			if final, ok := openresponses.TerminalResponse(ev); ok {
				resp = final
			}
			continue
		}
		if err != nil {
			return guardedResponse(&acc, err), committed, err
		}
		acc.Add(ev)
		commits, err := r.streamEvent(ev, &acc, committed)
		committed = committed || commits
		if stop := (*errStop)(nil); errors.As(err, &stop) && stop.withheld {
			halt = stop
			continue
		}
		if err != nil {
			var wire *wireError
			if errors.As(err, &wire) {
				// The server reported the failure as an event. Before
				// the answer opened it is a failed attempt like a cut
				// stream, and retried as one; after, it is final.
				return guardedResponse(&acc, wire.err), committed, wire.err
			}
			return nil, true, err
		}
		if final, ok := openresponses.TerminalResponse(ev); ok {
			resp = final
		}
	}
	if halt != nil {
		return withheldResponse(&acc, resp), true, halt
	}
	if resp == nil {
		return nil, committed, openresponses.ErrTruncatedStream
	}
	resp = r.renameCalls(resp)
	if resp.Status != openresponses.ResponseStatusFailed {
		// The response arrived, so what the attempt completed on the
		// way to it is the model's output and belongs in the
		// transcript, whether or not a message or a function call ever
		// opened: a reasoning item the model answered with alone, an
		// item cut short by the token limit, an item type this loop
		// does not know. Only an attempt that ended without its
		// response drops what it held.
		if err := r.flushHeld(); err != nil {
			return nil, true, err
		}
		// A function call only the response completed joins the
		// transcript now, under the ID it opened with, so the batch runs
		// no call the transcript does not hold (#236).
		if err := r.appendFromResponse(resp.ID); err != nil {
			return nil, true, err
		}
		r.whole = true
	} else if err := r.noteCut(); err != nil {
		// The provider ended the response as failed part way: held
		// before the response's entry, as for a stream that broke.
		return nil, true, err
	}
	if err := r.emit(&ResponseEnd{RunID: r.runID, Turn: r.turn, Response: resp}); err != nil {
		return nil, true, err
	}
	if resp.Status == openresponses.ResponseStatusFailed {
		if resp.Error != nil {
			return nil, true, resp.Error.Err(0)
		}
		return nil, true, errors.New("response failed")
	}
	return resp, true, nil
}

// guardedResponse is the response a model call failed with an error
// marked as a guard's had begun, withheld as an OutputGuard's is, or
// nil for any other error or for a stream that named no response.
func guardedResponse(acc *openresponses.Accumulator, err error) *openresponses.Response {
	if !errors.Is(err, ErrGuard) || acc.Response() == nil {
		return nil
	}
	return withheldResponse(acc, nil)
}

// withheldResponse is the response an OutputGuard withheld a message
// of: the terminal response when the stream sent one, the response as
// accumulated otherwise, incomplete with content_filter, with its usage
// and no output, which modelTurn fills with the items the transcript
// took from it. The withheld message is not on it.
func withheldResponse(acc *openresponses.Accumulator, final *openresponses.Response) *openresponses.Response {
	base := final
	if base == nil {
		base = acc.Response()
	}
	var out openresponses.Response
	if base != nil {
		out = *base
	}
	out.Status = openresponses.ResponseStatusIncomplete
	out.IncompleteDetails = &openresponses.IncompleteDetails{Reason: openresponses.IncompleteReasonContentFilter}
	out.Error = nil
	out.Output = nil
	return &out
}

// streamEvent turns one wire event, already added to acc, into the item
// events of the turn: item_start when an output item opens, item_end
// with the transcript append when it is done, item_update for the
// events in between. committed says whether the attempt has committed;
// while it has not, a completed item is held rather than appended, and
// the return reports whether this event commits the attempt, which a
// message or a function call opening does. An error event fails the
// attempt with the wire error, wrapped as a wireError so stream can
// tell it from a delivery failure and hand the policy the error
// itself.
func (r *runner) streamEvent(ev openresponses.StreamEvent, acc *openresponses.Accumulator, committed bool) (bool, error) {
	responseID := ""
	if cur := acc.Response(); cur != nil {
		responseID = cur.ID
	}
	switch e := ev.(type) {
	case *openresponses.OutputItemAddedEvent:
		item, _ := acc.ItemAt(e.OutputIndex)
		r.opened = append(r.opened, openedItem{index: e.OutputIndex})
		if call, ok := item.(*openresponses.FunctionCall); ok {
			// The call's ID is decided as it opens, so its item_start,
			// every item_update and its item_end carry the same one.
			r.decideCallID(call, e.OutputIndex)
			o := &r.opened[len(r.opened)-1]
			o.itemID, o.modelCallID = call.ID, call.CallID
			o.call, o.callID = true, r.callAt[e.OutputIndex].id
			item = r.withCallID(item, e.OutputIndex)
		}
		commits := !committed && commitsAttempt(item)
		if commits {
			// The answer has started: what the attempt produced on the
			// way to it belongs in the transcript, before it.
			if err := r.flushHeld(); err != nil {
				return true, err
			}
		}
		return commits, r.emit(&ItemStart{RunID: r.runID, Turn: r.turn, Item: snapshotItem(item), ResponseID: responseID})
	case *openresponses.OutputItemDoneEvent:
		item := e.Item
		modelCallID := ""
		if call, ok := item.(*openresponses.FunctionCall); ok {
			if id, opened := r.decidedCallID(call, e.OutputIndex); !opened {
				// A call first seen as it completes, on a stream that
				// sends no output_item.added for it.
				r.decideCallID(call, e.OutputIndex)
			} else if call.ID != "" && r.callAt[e.OutputIndex].itemID == "" {
				// Opened with no item ID and done with one: the ID
				// names it from here, in the response the turn acts on
				// among the rest.
				r.callAt[e.OutputIndex] = callSlot{id: id, itemID: call.ID}
				r.callItems[call.ID] = id
			}
			if item = r.withCallID(call, e.OutputIndex); item != openresponses.Item(call) {
				modelCallID = call.CallID
			}
		}
		self := r.openedAt(e.OutputIndex)
		if call, ok := e.Item.(*openresponses.FunctionCall); ok {
			// What the model called the call as it completed, which is
			// what the response it completes with carries.
			r.opened[self].modelCallID = call.CallID
			if call.ID != "" {
				r.opened[self].itemID = call.ID
			}
		}
		if m, ok := item.(*openresponses.Message); ok && r.cfg.OutputGuard != nil {
			// The guard sees the message before anything keeps it,
			// after the items that opened before it.
			var before openresponses.Items
			cur := acc.Response()
			for _, prior := range r.opened[:self] {
				switch {
				case prior.done != nil:
					before = append(before, prior.done)
				case cur != nil:
					if open, ok := acc.ItemAt(prior.index); ok {
						before = append(before, r.withCallID(open, prior.index))
					}
				}
			}
			replacement, err := r.cfg.OutputGuard(r.attributed(r.ctx), OutputInfo{RunID: r.runID, Turn: r.turn, ResponseID: responseID, Message: m, Output: before})
			if err != nil {
				if errors.Is(err, ErrGuard) {
					// A policy stop: the message is kept from the
					// transcript and the run ends with the turn.
					return true, &errStop{reason: ReasonStopped, cause: StopGuard, err: err, withheld: true}
				}
				return true, fmt.Errorf("agentturn: output guard: %w", err)
			}
			if replacement != nil {
				item = replacement
			}
		}
		r.opened[self].done = item
		if !committed {
			// Nothing commits the attempt yet, so the item waits: a
			// failure now is retried and leaves no trace.
			r.held = append(r.held, heldItem{item: item, responseID: responseID, modelCallID: modelCallID})
			return false, nil
		}
		r.transcript = append(r.transcript, item)
		r.added = append(r.added, item)
		return false, r.emit(&ItemEnd{RunID: r.runID, Turn: r.turn, Item: item, ResponseID: responseID, ModelCallID: modelCallID})
	case *openresponses.ErrorEvent:
		return false, &wireError{err: e.Err()}
	}
	if idx, ok := outputIndex(ev); ok {
		item, _ := acc.ItemAt(idx)
		return false, r.emit(&ItemUpdate{RunID: r.runID, Turn: r.turn, Item: snapshotItem(r.withCallID(item, idx)), Stream: ev, ResponseID: responseID})
	}
	return false, nil
}

// decideCallID decides the call ID of the function call at index of
// the attempt in flight, given the ID the model sent, and records it in
// callAt, decided and, when the call has an item ID, callItems: the
// model's, or one of the loop's own when the model gave none, or gave
// one a call in the transcript already has, one another
// call of the attempt took, held or not, or one the agent or the run's
// context reserved. A call ID names one call, since an output, a
// pending list and the session record name the call by it alone. The
// new ID is the model's, in the alphabet every provider takes, with a
// random suffix, so it names no call a fold took out of the transcript
// or another branch of the session holds either. A call is decided when
// it opens, so its item_start, item_update and item_end events, the
// transcript, the response the turn acts on and every later request
// carry one ID; a call the stream never opened is decided when it
// completes.
func (r *runner) decideCallID(call *openresponses.FunctionCall, index int) {
	if r.callAt == nil {
		r.callAt, r.callItems, r.decided = map[int]callSlot{}, map[string]string{}, map[string]bool{}
	}
	id := call.CallID
	if r.callIDTaken(id) {
		id = openresponses.NewID(callIDPrefix(id))
	}
	r.callAt[index] = callSlot{id: id, itemID: call.ID}
	r.decided[id] = true
	if call.ID != "" {
		r.callItems[call.ID] = id
	}
}

// decidedCallID returns the call ID decided for call: by its item ID
// when that names a call of the attempt, and otherwise by index, its
// output index, when the last call opened there carried no item ID or
// call carries none, which is the same call on a stream that sends the
// item ID on one of its events alone.
func (r *runner) decidedCallID(call *openresponses.FunctionCall, index int) (string, bool) {
	if id, ok := r.callItems[call.ID]; ok && call.ID != "" {
		return id, true
	}
	slot, ok := r.callAt[index]
	if !ok || (call.ID != "" && slot.itemID != "") {
		return "", false
	}
	return slot.id, true
}

// callIDTaken reports whether a call the model makes may not keep id.
// The calls the attempt held are in decided, not yet in the transcript.
func (r *runner) callIDTaken(id string) bool {
	if id == "" || r.reserved[id] || r.ctxReserved[id] || r.decided[id] {
		return true
	}
	for _, item := range r.transcript {
		if c, ok := item.(*openresponses.FunctionCall); ok && c.CallID == id {
			return true
		}
	}
	return false
}

// withCallID returns item, or a copy of it with the call ID decided
// for the function call at index when that is not the one it carries.
func (r *runner) withCallID(item openresponses.Item, index int) openresponses.Item {
	call, ok := item.(*openresponses.FunctionCall)
	if !ok {
		return item
	}
	id, ok := r.decidedCallID(call, index)
	if !ok || id == call.CallID {
		return item
	}
	renamed := *call
	renamed.CallID = id
	return &renamed
}

// snapshotItem returns item as it stands, sharing nothing the stream's
// accumulator changes as later events arrive: an event's members are the
// facts as of the event (#218). The accumulator appends to a part's text
// and a call's arguments and replaces parts by index, so the item, its
// content lists and their streamed parts are copied; strings are
// immutable and are shared, and so is a part's logprobs, which only
// grow, capped at their length. An item of another type is cloned
// through its wire form.
func snapshotItem(item openresponses.Item) openresponses.Item {
	switch v := item.(type) {
	case nil:
		return nil
	case *openresponses.Message:
		c := *v
		c.Content = snapshotContents(v.Content)
		return &c
	case *openresponses.FunctionCall:
		c := *v
		return &c
	case *openresponses.ReasoningItem:
		c := *v
		c.Summary = snapshotContents(v.Summary)
		c.Content = snapshotContents(v.Content)
		return &c
	}
	return openresponses.Items{item}.Clone()[0]
}

// snapshotContents copies a content list and the parts a stream writes
// into in place.
func snapshotContents(in openresponses.Contents) openresponses.Contents {
	if in == nil {
		return nil
	}
	out := make(openresponses.Contents, len(in))
	for i, part := range in {
		switch p := part.(type) {
		case *openresponses.OutputText:
			c := *p
			c.Annotations = slices.Clone(p.Annotations)
			c.Logprobs = p.Logprobs[:len(p.Logprobs):len(p.Logprobs)]
			out[i] = &c
		case *openresponses.Refusal:
			c := *p
			out[i] = &c
		case *openresponses.SummaryText:
			c := *p
			out[i] = &c
		case *openresponses.ReasoningText:
			c := *p
			out[i] = &c
		default:
			out[i] = part
		}
	}
	return out
}

// maxCallIDPrefix is the longest prefix callIDPrefix keeps, so the ID
// with openresponses.NewID's '_' and 24 hex digits is at most 64
// characters, which OpenAI and Anthropic both take.
const maxCallIDPrefix = 64 - 1 - 24

// callIDPrefix is the model's call ID with every character outside
// letters, digits, '_' and '-' replaced by '_', the alphabet every
// provider takes for a call ID, cut to maxCallIDPrefix, or "call" when
// it is empty. The ID the loop gives a call is sent to the provider in
// the next request, which may not be the one that made it. Two IDs
// that give one prefix still give two IDs, since the suffix is random.
func callIDPrefix(id string) string {
	if id == "" {
		return "call"
	}
	prefix := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			return r
		}
		return '_'
	}, id)
	return prefix[:min(len(prefix), maxCallIDPrefix)]
}

// openedAt returns the position in opened of the item that last opened
// at index, adding one for an item the stream never opened.
func (r *runner) openedAt(index int) int {
	for i := len(r.opened) - 1; i >= 0; i-- {
		if r.opened[i].index == index && r.opened[i].done == nil {
			return i
		}
	}
	r.opened = append(r.opened, openedItem{index: index})
	return len(r.opened) - 1
}

// renameCalls returns the response the turn acts on: resp with each of
// its function calls replaced by the one the transcript holds for it,
// which carries the call ID the loop decided and the arguments it
// completed with, so the calls the batch runs are the ones the
// transcript holds. The calls the attempt opened or completed are in
// the order they opened, which is the order the response lists them
// in, and each call of the response is paired with one of them: by item
// ID when both carry one, else by the call ID the model gave it among
// those not yet paired, else by order; never by its position in the
// response, which after a reused output index names another call. A
// call the stream opened and never completed is completed from the
// response it is paired with, under the ID decided as it opened, and a
// call the response lists that the stream never opened is decided now;
// both are marked fromResponse for the attempt to append before
// response_end (#236). A failed response completes nothing: the run
// ends with its error, and a call it alone lists keeps the ID decided
// at its output index, as before. When a completed call is left
// unpaired, which a terminal response built one item per output index
// leaves out when a later call took the index, the response's calls
// give way, as a group, to the transcript's calls in the order they
// opened, so every call the transcript holds is run and answered, in
// the transcript's order. Renaming by output index alone, as before
// #210, named the last call opened at an index for every call the
// response listed there, so a stream that opened every call at index 0
// with no item IDs ran one call twice, or each with the other's output.
// An item that is not a function call is left as the response gave it.
func (r *runner) renameCalls(resp *openresponses.Response) *openresponses.Response {
	complete := resp.Status != openresponses.ResponseStatusFailed
	// calls are positions in r.opened: every function call the attempt
	// completed, and, when the response completes calls, every one it
	// opened and never completed.
	var calls []int
	for i, o := range r.opened {
		_, done := o.done.(*openresponses.FunctionCall)
		if done || (complete && o.done == nil && o.call) {
			calls = append(calls, i)
		}
	}
	paired := make([]int, len(resp.Output))
	for i := range paired {
		paired[i] = -1
	}
	taken := make([]bool, len(calls))
	// pair pairs the call at index of the response with the first call
	// of the attempt not yet paired that match accepts, among the
	// completed ones when completed is set and among those never
	// completed otherwise.
	pair := func(index int, completed bool, match func(*openedItem) bool) {
		for j, at := range calls {
			if o := &r.opened[at]; !taken[j] && (o.done != nil) == completed && match(o) {
				paired[index], taken[j] = j, true
				return
			}
		}
	}
	// each runs pass over the response's calls not yet paired.
	each := func(pass func(index int, call *openresponses.FunctionCall)) {
		for index, item := range resp.Output {
			if call, ok := item.(*openresponses.FunctionCall); ok && paired[index] < 0 {
				pass(index, call)
			}
		}
	}
	// An item ID names one call, completed or not.
	each(func(index int, call *openresponses.FunctionCall) {
		if call.ID != "" {
			pair(index, true, func(c *openedItem) bool { return c.itemID == call.ID })
		}
		if call.ID != "" && paired[index] < 0 {
			pair(index, false, func(c *openedItem) bool { return c.itemID == call.ID })
		}
	})
	// A completed call is the one the response lists with its call ID
	// and its arguments. A call ID the model gave more than one call
	// names them in the order they opened, completed or not: a call
	// never completed has no arguments to match, and a completed one
	// whose arguments the response gives otherwise matches none, so
	// neither takes the other's place by sharing the ID (#236).
	each(func(index int, call *openresponses.FunctionCall) {
		pair(index, true, func(c *openedItem) bool {
			done := c.done.(*openresponses.FunctionCall)
			return c.modelCallID == call.CallID && done.Arguments == call.Arguments
		})
	})
	each(func(index int, call *openresponses.FunctionCall) {
		if call.CallID == "" {
			return
		}
		for j, at := range calls {
			if o := &r.opened[at]; !taken[j] && o.modelCallID == call.CallID {
				paired[index], taken[j] = j, true
				return
			}
		}
	})
	each(func(index int, _ *openresponses.FunctionCall) {
		pair(index, true, func(*openedItem) bool { return true })
	})
	each(func(index int, _ *openresponses.FunctionCall) {
		pair(index, false, func(*openedItem) bool { return true })
	})
	if complete {
		for index, item := range resp.Output {
			call, ok := item.(*openresponses.FunctionCall)
			if !ok {
				continue
			}
			if j := paired[index]; j >= 0 {
				if o := &r.opened[calls[j]]; o.done == nil {
					// Opened and never completed: the response completes
					// it, under the ID it opened with.
					o.done, o.fromResponse = completedCall(call, o.callID, o.itemID), true
					if o.modelCallID == "" {
						o.modelCallID = call.CallID
					}
				}
				continue
			}
			// The stream never opened it: decided as a call first seen
			// as it completes is.
			r.decideCallID(call, index)
			id := r.callAt[index].id
			r.opened = append(r.opened, openedItem{index: index, done: completedCall(call, id, ""), itemID: call.ID, modelCallID: call.CallID, call: true, callID: id, fromResponse: true})
			calls = append(calls, len(r.opened)-1)
			taken = append(taken, true)
			paired[index] = len(calls) - 1
		}
	}
	// A call the stream opened and the response does not list is not in
	// the transcript and is not run: its item_start has no item_end, as
	// for an item an attempt dropped.
	unpaired := false
	for j, at := range calls {
		if !taken[j] && r.opened[at].done != nil {
			unpaired = true
		}
	}
	// The transcript holds the calls the stream completed in the order
	// they opened and then the ones only the response completed, so a
	// response that lists one of the latter before one of the former is
	// out of the transcript's order. rank is a call's place there.
	rank := func(j int) int {
		if r.opened[calls[j]].fromResponse {
			return len(calls) + j
		}
		return j
	}
	last := -1
	for index := range resp.Output {
		if j := paired[index]; j >= 0 {
			if rank(j) < last {
				unpaired = true
			}
			last = rank(j)
		}
	}
	if unpaired {
		// A completed call the response does not list, because the
		// server built its terminal response one item per output index
		// and a later call took the index, is in the transcript all the
		// same and owed an output. Every call the response lists is
		// paired by now, so the listed calls, as a group, give way to
		// the transcript's calls in the order they opened, which is the
		// transcript's order, where the first of them stood; an item
		// that is not a call keeps its place. So do listed calls out of
		// the transcript's order, a call only the response completed
		// listed before one the stream completed.
		var held, late openresponses.Items
		for _, at := range calls {
			switch o := r.opened[at]; {
			case o.fromResponse:
				late = append(late, o.done)
			case o.done != nil:
				held = append(held, o.done)
			}
		}
		held = append(held, late...)
		copied := *resp
		copied.Output = make(openresponses.Items, 0, len(resp.Output)+len(held))
		placed := false
		for _, item := range resp.Output {
			if _, ok := item.(*openresponses.FunctionCall); !ok {
				copied.Output = append(copied.Output, item)
				continue
			}
			if !placed {
				copied.Output = append(copied.Output, held...)
				placed = true
			}
		}
		if !placed {
			copied.Output = append(copied.Output, held...)
		}
		return &copied
	}
	var out *openresponses.Response
	for index, item := range resp.Output {
		renamed := item
		if j := paired[index]; j >= 0 && r.opened[calls[j]].done != nil {
			renamed = r.opened[calls[j]].done
		} else {
			renamed = r.withCallID(item, index)
		}
		if renamed == item {
			continue
		}
		if out == nil {
			copied := *resp
			copied.Output = append(openresponses.Items(nil), resp.Output...)
			out = &copied
		}
		out.Output[index] = renamed
	}
	if out == nil {
		return resp
	}
	return out
}

// completedCall is call, as the terminal response lists it, under the
// call ID id, carrying itemID when it carries no item ID of its own.
func completedCall(call *openresponses.FunctionCall, id, itemID string) *openresponses.FunctionCall {
	c := *call
	c.CallID = id
	if c.ID == "" {
		c.ID = itemID
	}
	return &c
}

// appendFromResponse appends, in the order they opened, the function
// calls renameCalls completed from the terminal response, each with its
// item_end, which keeps the model's call ID beside the item when the
// loop gave it another.
func (r *runner) appendFromResponse(responseID string) error {
	for _, o := range r.opened {
		if !o.fromResponse {
			continue
		}
		modelCallID := ""
		if o.modelCallID != o.callID {
			modelCallID = o.modelCallID
		}
		r.transcript = append(r.transcript, o.done)
		r.added = append(r.added, o.done)
		if err := r.emit(&ItemEnd{RunID: r.runID, Turn: r.turn, Item: o.done, ResponseID: responseID, ModelCallID: modelCallID}); err != nil {
			return err
		}
	}
	return nil
}

// wireError carries an error event off the stream, so the attempt can
// tell a failure the server reported from one raised while an event
// was delivered, which commits the attempt.
type wireError struct{ err error }

func (e *wireError) Error() string { return e.err.Error() }
func (e *wireError) Unwrap() error { return e.err }

// commitsAttempt reports whether an item opening commits the attempt:
// the model has begun its answer, so a failure after it cannot be
// retried without sending part of the answer twice.
func commitsAttempt(item openresponses.Item) bool {
	switch item.(type) {
	case *openresponses.Message, *openresponses.FunctionCall:
		return true
	}
	return false
}

// flushHeld appends the items the attempt held, in order, with their
// item_end events.
func (r *runner) flushHeld() error {
	held := r.held
	r.held = nil
	for _, h := range held {
		r.transcript = append(r.transcript, h.item)
		r.added = append(r.added, h.item)
		if err := r.emit(&ItemEnd{RunID: r.runID, Turn: r.turn, Item: h.item, ResponseID: h.responseID, ModelCallID: h.modelCallID}); err != nil {
			return err
		}
	}
	return nil
}

// outputIndex returns the output index an item-scoped event refers to.
func outputIndex(ev openresponses.StreamEvent) (int, bool) {
	switch e := ev.(type) {
	case *openresponses.ContentPartAddedEvent:
		return e.OutputIndex, true
	case *openresponses.ContentPartDoneEvent:
		return e.OutputIndex, true
	case *openresponses.OutputTextDeltaEvent:
		return e.OutputIndex, true
	case *openresponses.OutputTextDoneEvent:
		return e.OutputIndex, true
	case *openresponses.RefusalDeltaEvent:
		return e.OutputIndex, true
	case *openresponses.RefusalDoneEvent:
		return e.OutputIndex, true
	case *openresponses.FunctionCallArgumentsDeltaEvent:
		return e.OutputIndex, true
	case *openresponses.FunctionCallArgumentsDoneEvent:
		return e.OutputIndex, true
	case *openresponses.ReasoningSummaryPartAddedEvent:
		return e.OutputIndex, true
	case *openresponses.ReasoningSummaryPartDoneEvent:
		return e.OutputIndex, true
	case *openresponses.ReasoningSummaryTextDeltaEvent:
		return e.OutputIndex, true
	case *openresponses.ReasoningSummaryTextDoneEvent:
		return e.OutputIndex, true
	case *openresponses.ReasoningDeltaEvent:
		return e.OutputIndex, true
	case *openresponses.ReasoningDoneEvent:
		return e.OutputIndex, true
	case *openresponses.OutputTextAnnotationAddedEvent:
		return e.OutputIndex, true
	}
	return 0, false
}

// callState is one call of a batch through preflight and execution.
type callState struct {
	call    *openresponses.FunctionCall
	tool    agenttool.Tool
	args    json.RawMessage
	result  agenttool.Result
	err     error
	blocked bool
	// settled is set when preflight produced the result and the call
	// does not execute.
	settled bool
	// deferred is set when the caller owns the call; no output is
	// appended.
	deferred bool
	// cut is set when an abort or a failure settled the call rather
	// than the tool, so no output is appended for it whatever its error
	// says.
	cut bool
	// ended is set once the call's tool_end has been delivered, so a
	// batch that ends early can give one to every call that lacks it.
	ended bool
	// terminate is the decision's hint, which rides on the result
	// whether the call is settled in preflight or runs.
	terminate bool
	// dispatchErr is the failure to deliver the call's tool_dispatch,
	// when a consumer refused it: the tool did not run, and the call
	// is cut rather than settled with the failure as its result.
	dispatchErr error
	// parent is the call whose tool made this one with Invoke, empty
	// for a call of the model's batch.
	parent string
	// turn is the turn the call belongs to, taken when the call was
	// prepared: a nested call is settled on the goroutine of the tool
	// that made it, which must not read the loop's own field.
	turn int
	// appended is set once the call's output is in the transcript.
	appended bool
	// note is text appended after the batch's outputs, from the
	// decision or the approval, as a developer or a user message.
	notes []Note
	// reason is the decision's reason for a blocked call.
	reason string
	// key is the idempotency key the tool receives, and dispatched is
	// set on the call's goroutine once its tool_dispatch was delivered,
	// read by the loop after the executor has drained.
	key        string
	dispatched bool
	// consent is the call's consent for its events to start runs, set
	// on the call's goroutine before its tool runs ([Config.Consent])
	// and read by the loop once the executor has handed back the
	// call's result (agenttool RFC 0002).
	consent string
	// personApproved says a person approved the call, held, through
	// Agent.Resume, set before the call is dispatched
	// ([ConsentCall.Approved]).
	personApproved bool
	// trust is what the flow its tool states gives the call's output,
	// set by finish for a call its tool ran, nil for one whose tool
	// states no flow or never ran.
	trust *Trust
	// after is the calls before this one that its dispatch waits for
	// the settling of: the one before it in its chain, or, around an
	// agenttool.Barrier, every call of the segment before it. done is
	// closed once the loop has settled this call's result, when a later
	// call waits for it.
	after []*callState
	done  chan struct{}
	// task is the task the tool's result handed back (agenttool RFC
	// 0002), kept apart from result so an after-call hook that replaces
	// the immediate result does not orphan the work.
	task agenttool.Task
	// handed is set when the agent took the task: its late result will
	// be delivered, so the call's output is marked interim.
	handed bool
	// inbox is the call's own event producer, kept open past the call
	// because the call handed back a task of another owner: set on the
	// call's goroutine by callTool, taken by [agentTasks.returned], which
	// binds it to the task (inboxBase is the context its events' runs
	// take), or ended by the batch when no task takes it.
	inbox     *producer
	inboxBase context.Context
}

// toolBatch runs the calls of a turn: preflight in order, execute,
// then append the outputs in the model's order. It returns the results
// in that order and the calls a hook deferred to the caller.
func (r *runner) toolBatch(ctx context.Context, tools agenttool.Set, calls []*openresponses.FunctionCall) ([]agenttool.Result, []*openresponses.FunctionCall, error) {
	if len(calls) == 0 {
		return nil, nil, nil
	}
	// Hooks and tools see the conversation that produced the calls.
	ctx = r.toolContext(ctx, tools)
	batch, err := r.preflightAll(ctx, tools, calls)
	if err != nil {
		return nil, nil, err
	}
	if err := r.execute(ctx, batch); err != nil {
		return nil, nil, err
	}
	return r.collect(batch)
}

// quarantined is a copy of the items the run's quarantine holds, nil
// when it holds none, for the events that carry it.
func (r *runner) quarantined() openresponses.Items {
	if r.quarantine == nil {
		return nil
	}
	if items := r.quarantine.list(); len(items) > 0 {
		return items
	}
	return nil
}

// attributed is ctx carrying the run's reasoning attribution as it
// stands, which the context of every hook and tool carries, so a run one
// of them starts over the run's items leaves out the reasoning another
// model produced (#242). It carries no person's messages: a run a hook
// or a tool starts is prompted with copies of the run's items, which
// are not the person's (#298).
func (r *runner) attributed(ctx context.Context) context.Context {
	return context.WithValue(ContextWithReasoningModels(withoutPersons(ctx), r.reasoning), quarantineKey{}, r.quarantine)
}

// toolContext is the context hooks and tools run under: ctx with a
// snapshot of the working transcript attached, the run's reasoning
// attribution, so a run a tool starts over the parent's items leaves
// out the reasoning another model produced as this run does (#242),
// and the invoker that runs another of the turn's tools through the
// loop.
func (r *runner) toolContext(ctx context.Context, tools agenttool.Set) context.Context {
	// A tool reads the conversation as a request carries it: what the
	// quarantine leaves out is not there (#281).
	ctx = ContextWithTranscript(ctx, Transcript(r.quarantine.apply(append(openresponses.Items(nil), r.transcript...))))
	ctx = context.WithValue(ctx, itemTriggersKey{}, r.eventOrigins)
	ctx = r.attributed(ctx)
	// [Ask] says a person's accept note through the run whose hook or
	// tool asked.
	ctx = context.WithValue(ctx, noteSinkKey{}, r)
	// runAsk is the run's elicitor, the one a nested call's deferral is
	// put to, whatever elicitor the invoking tool puts on its own
	// context: a tool does not answer for the policy that holds its
	// calls. nil when the run asks nobody.
	var runAsk agenttool.Elicitor
	if elicit := toolElicitor(r.cfg, ctx); elicit != nil {
		runAsk = r.noteElicitor(elicit)
	}
	if runAsk != nil {
		ctx = agenttool.ContextWithElicitor(ctx, runAsk)
	}
	if r.steered != nil {
		ctx = context.WithValue(ctx, steeredKey{}, r.steered())
	}
	// The harness's consent to tasks (agenttool RFC 0002), or its
	// absence: a Tasks inherited from a parent's call is removed, since
	// this loop would not wait on it.
	if r.tasks != nil {
		ctx = agenttool.ContextWithTasks(ctx, r.tasks)
	} else {
		ctx = agenttool.ContextWithTasks(ctx, nil)
	}
	// A call's inbox is its own, put on its context as it runs
	// (callTool): none is inherited from a parent's call, so no producer
	// is granted what its own call was not.
	ctx = agenttool.ContextWithEvents(ctx, nil)
	// The turn is taken here, on the loop's goroutine: a tool that
	// keeps its context past its batch and invokes from a goroutine of
	// its own must not read a turn the loop is writing.
	turn := r.turn
	return context.WithValue(ctx, invokerKey{}, invoker(func(ctx context.Context, name string, args json.RawMessage) (agenttool.Result, error) {
		return r.invoke(ctx, tools, turn, name, args, runAsk)
	}))
}

// recorder is [Config.ToolRecorder] stamping no consent on any started
// record, nil when it is unset: only the recorder bound to one call
// (callTool, the task's records) stamps that call's ([stampConsentFor]).
func (r *runner) recorder() agenttool.RecordFunc {
	if r.cfg.ToolRecorder == nil {
		return nil
	}
	return stampConsentFor(r.cfg.ToolRecorder, "", "")
}

// preflightAll runs preflight for every call in the model's order and
// checks for an abort before anything executes.
func (r *runner) preflightAll(ctx context.Context, tools agenttool.Set, calls []*openresponses.FunctionCall) ([]*callState, error) {
	batch := make([]*callState, len(calls))
	for i, call := range calls {
		p, err := r.preflight(ctx, tools, call, calls, i)
		batch[i] = p
		if err != nil {
			return nil, r.failBatch(ctx, batch, err)
		}
	}
	if ctx.Err() != nil {
		return nil, r.abortBatch(ctx, batch, context.Cause(ctx))
	}
	return batch, nil
}

// failBatch ends a batch a hook or a consumer failed inside, so the
// run ends with the failure and no tool_start is left without its
// tool_end: every call that has not ended gets one carrying the
// failure, the calls that finished before it have their outputs
// appended, and the rest are pending. The after-call hook does not
// run for the cut calls, since the run has already failed; a delivery
// that fails here is not reported over the failure that ended the run.
// It returns cause.
func (r *runner) failBatch(ctx context.Context, batch []*callState, cause error) error {
	for _, p := range batch {
		if p == nil || p.ended {
			continue
		}
		p.settled, p.cut = true, true
		p.err = cause
		p.result = agenttool.Result{}
		_ = r.finish(p)
	}
	_ = r.appendFinished(ctx, batch)
	return cause
}

// abortBatch ends a batch cut off before it executed: every call that
// had its tool_start and is not settled gets its tool_end with the
// context error, as a call cut off while running does, so the two are
// always paired, and the outputs of the calls preflight settled are
// appended. It returns the stop for the aborted run.
func (r *runner) abortBatch(ctx context.Context, batch []*callState, err error) error {
	var first error
	for _, p := range batch {
		if p == nil || p.ended {
			continue
		}
		p.settled, p.cut = true, true
		p.err = err
		if first != nil {
			// A hook or a consumer has already failed on this abort;
			// the rest are ended without the hook, so every call has
			// its tool_end and the failure is reported once.
			_ = r.finish(p)
			continue
		}
		if serr := r.settle(ctx, p); serr != nil {
			// The failure is reported once every call has its
			// tool_end, so a consumer that fails on one of them does
			// not leave the others without theirs; a hook that
			// failed before the call was ended leaves it to end here.
			first = serr
			if !p.ended {
				_ = r.finish(p)
			}
		}
	}
	if aerr := r.appendFinished(ctx, batch); aerr != nil && first == nil {
		first = aerr
	}
	if first != nil {
		return first
	}
	return stop(ReasonAborted, err)
}

// appendFinished appends, in the batch's order, the outputs of the
// calls that finished in a batch that was cut off: the ones settled
// with a result of their own rather than the context error. A call that
// ran to completion before the abort is then answered in the
// transcript, and only the calls the abort actually cut off are left
// pending. It is a no-op when nothing finished.
func (r *runner) appendFinished(ctx context.Context, batch []*callState) error {
	var outputs openresponses.Items
	for _, p := range batch {
		if p == nil || !p.settled || p.deferred || p.appended {
			continue
		}
		if p.cut {
			continue
		}
		if p.err != nil && ctx.Err() != nil && (errors.Is(p.err, ctx.Err()) || errors.Is(p.err, context.Cause(ctx))) {
			// The tool was cut off in flight: it returned the
			// cancellation, or the cause a host gave it.
			continue
		}
		p.appended = true
		outputs = append(outputs, p.output())
	}
	// The notes of every call of the batch wait with the batch, a cut
	// one's included: what was said about it still holds when the run
	// that answers it appends its output.
	for _, p := range batch {
		if p != nil {
			r.holdNotesOf(p)
		}
	}
	r.holdStrays()
	// Reported held before the outputs they follow are appended.
	if err := r.notesHeld(); err != nil {
		return err
	}
	if err := r.appendItems(outputs, InputTool); err != nil {
		return err
	}
	// The notes wait for the cut calls' outputs, which the run that
	// answers them appends; a batch every call of which finished is
	// complete.
	for _, p := range batch {
		if p == nil || !p.appended {
			return nil
		}
	}
	return r.flushNotes()
}

// execute runs the calls preflight did not settle and settles each as
// it finishes, in completion order.
func (r *runner) execute(ctx context.Context, batch []*callState) error {
	var jobs []agenttool.Job
	var jobIndex []int
	byID := make(map[string]*callState, len(batch))
	for i, p := range batch {
		if p.settled {
			continue
		}
		jobs = append(jobs, agenttool.Job{Tool: r.callTool(p), Call: agenttool.Call{ID: p.call.CallID, Args: p.args, IdempotencyKey: p.key}})
		jobIndex = append(jobIndex, i)
		byID[p.call.CallID] = p
	}
	exec := r.executor(func(job agenttool.Job) *callState { return byID[job.Call.ID] })
	// A call waits for the calls the executor runs it after: the one
	// before it in its chain, or, around a barrier, every call of the
	// segment before it. The same Executor value that runs the batch
	// below says which those are, so the two cannot disagree
	// (agenttool#66).
	for j, pre := range exec.Preceding(jobs) {
		for _, k := range pre {
			prev := batch[jobIndex[k]]
			if prev.done == nil {
				prev.done = make(chan struct{})
			}
			p := batch[jobIndex[j]]
			p.after = append(p.after, prev)
		}
	}
	// The batch has a context of its own, so a failure can stop the
	// tools, with the failure as the cause a tool reads, and the
	// executor still be drained: every result it holds is received,
	// as an abort receives them, before the batch is settled. Leaving
	// the range would cancel and wait too, but would lose the results
	// that arrive while it waits.
	bctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var failed error
	// hookFailed says the failure was the after-call hook's own, so a
	// result arriving during the drain has nowhere to be judged and is
	// cut; a consumer's failure leaves the hook standing, and such a
	// result goes through it as any other, since the hook is the point
	// past which nobody sees what a tool returned.
	hookFailed := false
	// step handles one event of the batch on the loop's goroutine.
	step := func(p *callState, ev agenttool.Event) {
		if failed != nil {
			if ev.Final && p.dispatchErr != nil {
				r.markUndispatched(p)
			}
			if !ev.Final || isCancellation(ev.Err, bctx) || hookFailed || p.dispatchErr != nil {
				// Cut, or nothing to end yet: failBatch ends what
				// has not ended once the drain is over.
				return
			}
			// A result of the call's own, before the cancellation
			// reached it: settled through the hook, and cut if the
			// hook refuses it too.
			p.result, p.err = ev.Result, ev.Err
			if ev.Err == nil {
				p.task = ev.Result.Task
			}
			p.settled = true
			if serr := r.settle(ctx, p); serr != nil && !p.ended {
				p.cut, p.err, p.result = true, serr, agenttool.Result{}
				_ = r.finish(p)
			}
			return
		}
		var err error
		if ev.Final {
			if p.dispatchErr != nil {
				// The consumer refused the call's dispatch, so the tool
				// did not run; that is the run's failure, not the
				// call's result, and the batch is drained and cut as
				// for any delivery failure.
				r.markUndispatched(p)
				failed = p.dispatchErr
				cancel(failed)
				return
			}
			p.result, p.err = ev.Result, ev.Err
			if ev.Err == nil {
				p.task = ev.Result.Task
			}
			p.settled = true
			err = r.settle(ctx, p)
			// settle ends the call before it delivers, so a call left
			// unended is one the hook refused.
			hookFailed = err != nil && !p.ended
		} else {
			err = r.emit(&ToolUpdate{RunID: r.runID, Turn: r.turn, CallID: p.call.CallID, Name: p.call.Name, Partial: ev.Result})
		}
		if err != nil {
			failed = err
			cancel(err)
		}
	}
	for ev := range exec.Execute(bctx, jobs) {
		p := batch[jobIndex[ev.Index]]
		step(p, ev)
		if ev.Final && p.done != nil {
			// Settled, or cut: the next call of its chain may be
			// dispatched.
			close(p.done)
		}
	}
	// The executor has drained, so every dispatch it made has been
	// delivered and its mark is safe to read here.
	for _, p := range batch {
		if p.dispatched {
			r.markDispatched(p)
		}
		if p.inbox != nil {
			// No task took the inbox the call kept for the task it
			// handed back: the call was cut, or its result refused.
			r.agent.endProducer(p.inbox)
			p.inbox = nil
		}
	}
	if failed != nil {
		// The tools have returned; the calls that did not finish are
		// ended with the failure, as an abort ends them.
		return r.failBatch(ctx, batch, failed)
	}
	if ctx.Err() != nil {
		if aerr := r.appendFinished(ctx, batch); aerr != nil {
			return aerr
		}
		return stop(ReasonAborted, context.Cause(ctx))
	}
	return nil
}

// markUndispatched remembers that p's tool_dispatch was refused, so its
// tool never ran.
func (r *runner) markUndispatched(p *callState) {
	if r.undispatched == nil {
		r.undispatched = map[string]bool{}
	}
	r.undispatched[p.call.CallID] = true
}

// handOff is how a call was handed to its tool.
type handOff struct {
	key  string
	args json.RawMessage
}

// markDispatched remembers that p was handed to its tool, with what
// key and what arguments.
func (r *runner) markDispatched(p *callState) {
	if r.dispatched == nil {
		r.dispatched = map[string]handOff{}
	}
	r.dispatched[p.call.CallID] = handOff{key: p.key, args: p.args}
}

// isCancellation reports whether err is the cancellation of ctx, or its
// cause: what a tool returns when it was cut off rather than a result
// of its own.
func isCancellation(err error, ctx context.Context) bool {
	if err == nil || ctx.Err() == nil {
		return false
	}
	return errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx))
}

// executor builds the batch executor: the configuration's mode, bound
// and recorder, and a start callback that raises tool_dispatch for the
// call a job belongs to, found by find. The callback runs on the job's
// goroutine; emit serialises it with the run's events. A consumer that
// fails on the event stops the job, which the executor completes with
// that error, so the tool does not run after a dispatch nobody could
// record.
//
// The executor starts a job once the loop has received the results of
// the jobs it runs after (agenttool's Executor.Preceding: the one
// before it in its chain, or every job of the segment before a
// barrier), before the loop has settled them, so the callback first
// waits for every one of those: AfterToolCall, and whatever a hook
// writes there, lands before the next call is dispatched.
// The loop's goroutine does the settling and waits on nothing of the
// job's, so the wait ends; a batch cut off meanwhile ends it with the
// cancellation, as for a job whose turn never came.
func (r *runner) executor(find func(agenttool.Job) *callState) agenttool.Executor {
	return agenttool.Executor{
		MaxParallel: r.cfg.MaxParallelTools,
		Sequential:  r.cfg.ToolExecution == ExecSequential,
		Recorder:    r.recorder(),
		OnStart: func(ctx context.Context, job agenttool.Job) error {
			p := find(job)
			if p == nil {
				return nil
			}
			for _, prev := range p.after {
				select {
				case <-prev.done:
				case <-ctx.Done():
				}
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			err := r.emit(&ToolDispatch{RunID: r.runID, Turn: p.turn, CallID: p.call.CallID, Name: p.call.Name, Parent: p.parent, IdempotencyKey: p.key})
			// Remembered on the call itself: the executor hands the
			// failure back as the job's error, and the loop reads
			// the state, not the error, to tell a refused dispatch
			// from a tool's own failure. The final event crosses a
			// channel, so the loop goroutine reads it after this.
			p.dispatchErr = err
			p.dispatched = err == nil
			return err
		},
	}
}

// collect reports the notes waiting on the batch as held, appends the
// outputs in the model's order, then, when no call of the batch was
// deferred, the notes: those a Resume brought, then those of each call
// in the model's order. A deferred
// call's output comes later, so the notes wait for it. It returns the
// results with the deferred calls.
func (r *runner) collect(batch []*callState) ([]agenttool.Result, []*openresponses.FunctionCall, error) {
	results := make([]agenttool.Result, len(batch))
	outputs := make(openresponses.Items, 0, len(batch))
	var deferred []*openresponses.FunctionCall
	for i, p := range batch {
		results[i] = p.result
		if !p.deferred {
			p.appended = true
			outputs = append(outputs, p.output())
		} else {
			deferred = append(deferred, p.call)
		}
		r.holdNotesOf(p)
	}
	r.holdStrays()
	// The notes are reported held before the outputs they follow are
	// appended, so a record never holds an output without them.
	if err := r.notesHeld(); err != nil {
		return nil, nil, err
	}
	if err := r.appendItems(outputs, InputTool); err != nil {
		return nil, nil, err
	}
	if len(deferred) > 0 {
		return results, deferred, nil
	}
	if err := r.flushNotes(); err != nil {
		return nil, nil, err
	}
	return results, deferred, nil
}

// approvedBatch runs the calls a caller approved on Resume as one
// batch, before the first turn: preflight without BeforeToolCall for a
// call the caller's approval decides, and with it for one that never
// started, which nothing has decided, then execute and collect as for
// any batch. The tool events carry Turn 0, the turn of a resume's
// batch, which runs before the run's first model call. It returns the
// results and the calls the hook deferred.
func (r *runner) approvedBatch(ctx context.Context, approved []approval) ([]agenttool.Result, []*openresponses.FunctionCall, error) {
	tools := r.cfg.tools(ctx)
	ctx = r.toolContext(ctx, tools)
	calls := make([]*openresponses.FunctionCall, len(approved))
	for i, ap := range approved {
		calls[i] = ap.call
	}
	batch := make([]*callState, len(approved))
	for i, ap := range approved {
		p := r.prepare(tools, r.turn, ap.call, ap.args)
		r.resolved(p)
		r.batchCall(ap.call.CallID)
		if r.approved == nil {
			r.approved = map[string]bool{}
		}
		r.approved[ap.call.CallID] = true
		p.personApproved = ap.by == "" || ap.by == "human"
		if ap.key != "" {
			p.key = ap.key
		}
		r.expect(ap.nested)
		if ap.note != "" {
			// The person's note comes first; a note the hook gives the
			// call below, or the one the decision that held it gave,
			// follows it.
			n := Note{Item: answerNoteItem(ap.note, ap.by), Mode: InputTool}
			if ap.by == "" || ap.by == agenttool.ByHuman {
				// Whoever resumed the run said it.
				n.Trigger = TriggerFromContext(ctx)
			}
			p.notes = append(p.notes, n)
		}
		if ap.held != "" {
			// The policy's note on the call it held is said now the
			// call is released, once, as its own.
			p.notes = append(p.notes, Note{Item: openresponses.DeveloperText(ap.held), Mode: InputTool})
		}
		decision := &ToolDecision{Args: ap.args, Note: ap.note, By: ap.by, Reason: ap.reason}
		if ap.decide && r.cfg.BeforeToolCall != nil {
			d, err := r.beforeToolCall(ctx, ToolCallInfo{RunID: r.runID, Turn: r.turn, Call: ap.call, Tool: p.tool, Args: p.args, Batch: calls, Index: i})
			if err != nil {
				return nil, nil, r.failBatch(ctx, batch, fmt.Errorf("agentturn: before-tool-call hook: %w", err))
			}
			if d != nil {
				r.decide(p, d)
				decision = d
			}
		}
		batch[i] = p
		if err := r.emit(&ToolStart{RunID: r.runID, Turn: r.turn, CallID: p.call.CallID, Name: p.call.Name, Args: p.args, Decision: decision}); err != nil {
			return nil, nil, r.failBatch(ctx, batch, err)
		}
		if p.deferred {
			p.settled, p.ended = true, true
			if err := r.emit(&ToolEnd{RunID: r.runID, Turn: r.turn, CallID: p.call.CallID, Name: p.call.Name, Deferred: true, Reason: decision.Reason}); err != nil {
				return nil, nil, r.failBatch(ctx, batch, err)
			}
			continue
		}
		if err := r.check(ctx, p); err != nil {
			return nil, nil, r.failBatch(ctx, batch, err)
		}
	}
	if ctx.Err() != nil {
		return nil, nil, r.abortBatch(ctx, batch, context.Cause(ctx))
	}
	if err := r.execute(ctx, batch); err != nil {
		return nil, nil, err
	}
	return r.collect(batch)
}

// preflight resolves the tool, checks the arguments and runs
// BeforeToolCall. It emits tool_start and, for a call that will not
// execute, tool_end. The state is returned beside an error once
// tool_start has been raised, so the batch can give the call its
// tool_end; before that there is nothing to end and the state is nil.
func (r *runner) preflight(ctx context.Context, tools agenttool.Set, call *openresponses.FunctionCall, batch []*openresponses.FunctionCall, index int) (*callState, error) {
	p := r.prepare(tools, r.turn, call, nil)
	r.resolved(p)
	r.batchCall(call.CallID)
	var decision *ToolDecision
	if r.cfg.BeforeToolCall != nil {
		var err error
		decision, err = r.beforeToolCall(ctx, ToolCallInfo{RunID: r.runID, Turn: r.turn, Call: call, Tool: p.tool, Args: p.args, Batch: batch, Index: index})
		if err != nil {
			return nil, fmt.Errorf("agentturn: before-tool-call hook: %w", err)
		}
		if decision != nil {
			r.decide(p, decision)
		}
	}
	if err := r.emit(&ToolStart{RunID: r.runID, Turn: r.turn, CallID: call.CallID, Name: call.Name, Args: p.args, Decision: decision}); err != nil {
		return p, err
	}
	if p.deferred {
		p.settled, p.ended = true, true
		return p, r.emit(&ToolEnd{RunID: r.runID, Turn: r.turn, CallID: call.CallID, Name: call.Name, Deferred: true, Reason: decision.Reason})
	}
	return p, r.check(ctx, p)
}

// decide applies BeforeToolCall's decision to a call: its arguments,
// its note for an allowed call, its terminate hint, and a Block or a
// Defer.
func (r *runner) decide(p *callState, decision *ToolDecision) {
	if decision.Args != nil {
		p.args = decision.Args
	}
	if decision.Note != "" && decision.Action == Allow {
		p.notes = append(p.notes, Note{Item: openresponses.DeveloperText(decision.Note), Mode: InputTool})
	}
	p.terminate = decision.Terminate
	switch decision.Action {
	case Block:
		reason := decision.Reason
		if reason == "" {
			reason = "call blocked"
		}
		p.blocked = true
		p.err = errors.New(reason)
		p.reason = reason
	case Defer:
		p.deferred = true
		if r.deferred == nil {
			r.deferred = map[string]heldCall{}
		}
		held := *decision
		r.deferred[p.call.CallID] = heldCall{args: p.args, decision: &held}
	}
}

// heldCall is a call a hook deferred in this run: the arguments it was
// held with and a copy of the decision that held it.
type heldCall struct {
	args     json.RawMessage
	decision *ToolDecision
}

// prepare starts the state of a call: the tool with its name, if any,
// its arguments, args when given and the call's own otherwise, an
// empty object standing in for none, and a new idempotency key: the
// run's ID and the call's. A run ID is random, so no other run's key
// shares it, and within the run a call ID names one call.
func (r *runner) prepare(tools agenttool.Set, turn int, call *openresponses.FunctionCall, args json.RawMessage) *callState {
	p := &callState{call: call, args: args, turn: turn, key: r.runID + "/" + call.CallID}
	if p.args == nil {
		p.args = json.RawMessage(call.Arguments)
	}
	if len(p.args) == 0 {
		p.args = json.RawMessage("{}")
	}
	p.tool, _ = tools.Lookup(call.Name)
	return p
}

// resolved remembers the tool a call of the model's resolved to, for
// the pending list. It runs on the loop's goroutine; a nested call,
// prepared on its tool's, is never pending.
func (r *runner) resolved(p *callState) {
	if p.tool == nil {
		return
	}
	if r.callTools == nil {
		r.callTools = map[string]agenttool.Tool{}
	}
	r.callTools[p.call.CallID] = p.tool
}

// check settles a call that will not execute: one a hook blocked, one
// no tool has the name of, or one whose arguments are not an object.
// It returns nil, with the call unsettled, when the call may run.
func (r *runner) check(ctx context.Context, p *callState) error {
	switch {
	case p.blocked:
	case p.tool == nil:
		p.err = fmt.Errorf("unknown tool %q", p.call.Name)
	case !validObject(p.args):
		p.err = errors.New("invalid arguments: expected a JSON object")
	}
	if p.err == nil {
		return nil
	}
	p.settled = true
	p.result = agenttool.ErrorResult(p.err)
	return r.settle(ctx, p)
}

// settle applies AfterToolCall, normalises an error into the output the
// model sees and emits tool_end.
func (r *runner) settle(ctx context.Context, p *callState) error {
	if r.cfg.AfterToolCall != nil && !p.blocked {
		override, err := r.afterToolCall(ctx, ToolResultInfo{RunID: r.runID, Turn: p.turn, Call: p.call, Tool: p.tool, Args: p.args, Result: p.result, Err: p.err})
		if err != nil {
			return fmt.Errorf("agentturn: after-tool-call hook: %w", err)
		}
		if override != nil {
			p.result, p.err = override.Result, override.Err
		}
	}
	if isCancellation(p.err, ctx) {
		// The tool returned the cancellation: it was cut off in flight,
		// and has no result of its own to append.
		p.cut = true
	}
	return r.finish(p)
}

// finish ends a call whose result and error are decided: the error
// becomes the output the model sees, the decision's hint is composed
// in, and tool_end is raised. Every call that ran or was cut ends
// here, so none is ended twice, and it runs no hook: settle runs the
// after-call hook and then this; a cut call comes here directly. A
// deferred call is the one exception, ended in preflight with an
// empty result, since nothing ran and nothing was decided about a
// result.
func (r *runner) finish(p *callState) error {
	if p.err != nil {
		terminate := p.result.Terminate
		details := p.result.Details
		p.result = agenttool.ErrorResult(p.err)
		p.result.Terminate = terminate
		p.result.Details = details
	}
	// The decision's hint composes with the tool's own, whether the
	// call ran or was settled in preflight, and an override does not
	// clear it: the policy asked the loop to stop after this batch.
	p.result.Terminate = p.result.Terminate || p.terminate
	// The event is raised whether or not every consumer takes it: a
	// delivery that fails is the consumer's failure, and the call is
	// not ended a second time for it.
	p.ended = true
	if p.dispatched {
		// The tool ran, so its output, an error it returned and what
		// the after-call hook made of either included, holds what the
		// tool read (agentsession RFC 0001, item, trust; #321). A hook
		// that replaced the output gets the tool's labels all the same:
		// a label only narrows what a reader may do with the text. A
		// call refused before its tool, or one no tool has the name of,
		// carries the refusal and none.
		p.trust = flowTrust(p.tool)
	}
	// A handle is never an output's or an event's: the output is the
	// immediate result, and the agent delivers the task's end as the
	// call's late result (agenttool RFC 0002, The harness's part).
	p.result.Task = nil
	if p.task != nil {
		if r.tasks != nil && p.parent == "" {
			rc := r.runCtx
			if r.cfg.ToolRecorder != nil {
				// The task's records are stamped with its call's consent,
				// bound to the call.
				rc = agenttool.ContextWithRecorder(rc, stampConsentFor(r.cfg.ToolRecorder, p.call.CallID, p.consent))
			}
			r.tasks.returned(rc, r.runID, p, r.cfg, r.ctx)
			// A call that was cut has no output in the transcript to
			// mark and is still pending, so it is not marked: its task
			// goes on, as it always did, and its end is delivered.
			p.handed = !p.cut
		} else {
			// A task this loop gave no consent for, a nested call's or
			// one of a tool that ignored its context: nothing would
			// wait on it.
			_ = p.task.Cancel(context.WithoutCancel(r.runCtx))
		}
	}
	return r.emit(&ToolEnd{RunID: r.runID, Turn: p.turn, CallID: p.call.CallID, Name: p.call.Name, Result: p.result, Err: p.err, Blocked: p.blocked, Reason: p.reason, Parent: p.parent, Withdrawn: p.dispatchErr != nil, Cut: p.cut, Trust: p.trust.clone(), Task: p.handedTask()})
}

// flowTrust is the trust the flow t states gives its output, nil when
// t states none: [agenttool.FlowOf]'s labels, an empty list for a tool
// that states it reads neither untrusted nor private content, which
// says the content was judged and found neither.
func flowTrust(t agenttool.Tool) *Trust {
	if t == nil {
		return nil
	}
	flow, ok := agenttool.FlowOf(t)
	if !ok {
		return nil
	}
	return &Trust{Reads: append([]agenttool.Label{}, flow.Reads...)}
}

// handedTask is the ID of the task the agent took for the call, empty
// when it took none.
func (p *callState) handedTask() string {
	if p.handed && p.task != nil {
		return p.task.ID()
	}
	return ""
}

// output is the call's output as the batch appends it, marked with the
// trust its tool's flow gives it, which its item events carry and a
// recorder writes on its entry.
func (p *callState) output() openresponses.Item {
	out := &openresponses.FunctionCallOutput{CallID: p.call.CallID, Output: p.result.Output}
	if p.handed && p.task != nil {
		// The call's work goes on as a task, and its end will be
		// delivered as the call's late output: this one is the interim
		// one (openresponses docs/extensions.md, section 9).
		out = openresponses.MarkInterim(out, p.task.ID())
	}
	if p.result.IsError {
		// The tool ran and its answer says it failed (MCP's isError).
		out = openresponses.MarkError(out)
	}
	if p.trust == nil {
		return out
	}
	// Marked as WithProvenance marks an item, with nothing to check:
	// FlowOf returns its labels non-empty and without repeats.
	return markedItem{item: out, prov: &Provenance{Trust: p.trust.clone()}}
}

func validObject(raw json.RawMessage) bool {
	var v map[string]json.RawMessage
	return json.Unmarshal(raw, &v) == nil && v != nil
}

type invokerKey struct{}

// invoker runs one nested call under the turn that attached it.
type invoker func(ctx context.Context, name string, args json.RawMessage) (agenttool.Result, error)

// ErrNoInvoker is returned by [Invoke] outside a tool call of a loop.
var ErrNoInvoker = errors.New("agentturn: no loop on the context to invoke a tool through")

// Invoke runs one of the turn's tools as if the model had asked for it
// under the call in flight: [Config.BeforeToolCall] decides, tool_start
// and tool_end are emitted with Parent naming the call that made it,
// [Config.AfterToolCall] may override the result, and a session
// recorder writes it. It is what a tool that lets its code reach the
// agent's other tools, a code-execution kernel over a loopback bridge,
// calls instead of holding an agenttool.Set of its own, where the
// policy, the events and the record would all be absent.
//
// The result is the one the model would have seen, with the error
// beside it: a tool that failed, a name no tool has, arguments that are
// not an object, or a call the hook refused, whose Reason is the error.
// A nested call cannot be handed to the caller, since it belongs to a
// tool that is running, so one the hook defers is put to the user
// through the run's agenttool.Elicitor, when it has one, with [Ask],
// never through one the tool put on ctx itself, which would let a tool
// approve a call its policy deferred; the decision hook sees the run's
// elicitor too:
// the question names the call, and the elicitor's context carries it
// as an [AskedCall], its ID, name, whole arguments and the deferral,
// for [AskedCallFrom]. An accept runs it and a decline refuses it, and
// tool_start carries that answer as the decision, by the decider the
// answer names, or "human" when it names none. Without
// an elicitor, or on a cancel or a failure to ask, the deferral
// refuses the call. Nothing is appended
// to the transcript, so a nested call costs no items and a Terminate
// on its result means nothing to the loop.
//
// The call it is made under comes from agenttool.CallFrom, which
// agenttool.New puts on every typed tool's context; a tool that
// implements the interface itself and wants the parent named passes
// agenttool.WithCall. Outside a loop, Invoke returns [ErrNoInvoker].
//
// A nested call gets an ID and an idempotency key of its own, unless
// it matches one the record holds under the call that made it, which
// [PendingCall.Nested] carries when that call runs again after a
// restart or a cancellation: under one parent, the k-th invocation of
// a tool with JSON-equal arguments matches the k-th recorded call of
// that tool with those arguments, in any order, and keeps its ID. A
// matched call that ended is given its recorded result without
// running, tool_start and tool_end marked Replayed; one handed to its
// tool that never ended runs again under its recorded key when
// agenttool's replay rule allows, and is otherwise given the outcome
// unknown as its error. An invocation with nothing left to match is a
// new call.
//
// Call it from a tool, with the context the tool was given, and not
// from a hook or a subscriber: BeforeToolCall and AfterToolCall take
// one call at a time, and a subscriber is called while the agent holds
// delivery, so either would wait for something it is itself holding.
func Invoke(ctx context.Context, name string, args json.RawMessage) (agenttool.Result, error) {
	fn, _ := ctx.Value(invokerKey{}).(invoker)
	if fn == nil {
		return agenttool.Result{}, ErrNoInvoker
	}
	return fn(ctx, name, args)
}

// invoke runs a nested call through the turn's hooks, events and
// executor. It never touches the transcript: the call is the work of
// the call that made it.
func (r *runner) invoke(ctx context.Context, tools agenttool.Set, turn int, name string, args json.RawMessage, runAsk agenttool.Elicitor) (agenttool.Result, error) {
	parent := ""
	if call, ok := agenttool.CallFrom(ctx); ok {
		parent = call.ID
	}
	// A nested call's result goes to the tool that made it, not to the
	// model, so no late result could be delivered for it: no consent.
	ctx = agenttool.ContextWithTasks(ctx, nil)
	// A nested call already on the record keeps its identity: the ID,
	// and for one handed to its tool the key of that hand-off.
	rec := r.match(parent, name, args)
	id := openresponses.NewID("call")
	if rec != nil {
		id = rec.CallID
	}
	call := &openresponses.FunctionCall{CallID: id, Name: name, Arguments: string(args)}
	r.adopt(call.CallID, parent)
	if rec != nil && rec.Ended {
		return r.replayNested(turn, call, parent, args, rec)
	}
	p := r.prepare(tools, turn, call, args)
	p.parent = parent
	if rec != nil && rec.Dispatched {
		p.key = rec.IdempotencyKey
	}
	defer r.ranNested(p, args)
	var decision *ToolDecision
	if r.cfg.BeforeToolCall != nil {
		var err error
		// The hook, and the question a deferral puts, see the run's
		// elicitor, not one the invoking tool installed: a tool must
		// not approve a call its policy deferred by answering itself.
		decideCtx := agenttool.ContextWithElicitor(ctx, runAsk)
		decision, err = r.beforeToolCall(decideCtx, ToolCallInfo{RunID: r.runID, Turn: turn, Call: call, Tool: p.tool, Args: p.args, Batch: []*openresponses.FunctionCall{call}, Index: 0, Parent: parent})
		if err != nil {
			return agenttool.Result{}, fmt.Errorf("agentturn: before-tool-call hook: %w", err)
		}
		if decision != nil {
			if decision.Args != nil {
				p.args = decision.Args
			}
			if decision.Action == Defer {
				// A nested call cannot be handed to the caller, so the
				// user is asked through the run's elicitor; without
				// one, or with no answer, the deferral stands and
				// refuses the call below.
				if d, ok := Ask(decideCtx, AskedCall{Parent: parent, CallID: call.CallID, Name: name, Args: p.args, Decision: decision}); ok {
					decision = d
				}
			}
			switch decision.Action {
			case Block, Defer:
				reason := decision.Reason
				if reason == "" {
					reason = "call blocked"
				}
				if decision.Action == Defer {
					reason = "a nested call cannot be deferred to the caller: " + reason
				}
				p.blocked = true
				p.err = errors.New(reason)
				p.reason = reason
			case Allow:
				// The note, an accept's among them, reaches the model
				// as a model call's does: after the outputs of the
				// batch the invoking call belongs to.
				if decision.Note != "" {
					r.sayUnder(Note{Item: openresponses.DeveloperText(decision.Note), Mode: InputTool}, parent)
				}
			}
		}
	}
	if rec != nil && rec.Dispatched && !p.blocked && p.tool != nil && validObject(p.args) {
		// It was handed to its tool and never ended, so it may have
		// run: it runs again under its recorded key only as agenttool's
		// replay rule allows, and is otherwise given the outcome
		// unknown without running.
		if _, err := runAgain(ctx, p.tool, call.CallID, p.args, p.key, orEmpty(rec.DispatchArgs, string(rec.Args)), rec.IdempotencyKey); err != nil {
			p.err = errOutcomeUnknown
		}
	}
	if err := r.emit(&ToolStart{RunID: r.runID, Turn: turn, CallID: call.CallID, Name: name, Args: p.args, Decision: decision, Parent: parent, Invoked: args}); err != nil {
		return agenttool.Result{}, r.endNested(p, err)
	}
	if err := r.check(ctx, p); err != nil {
		return agenttool.Result{}, r.endNested(p, err)
	}
	if p.settled {
		return p.result, p.err
	}
	job := agenttool.Job{Tool: p.tool, Call: agenttool.Call{ID: call.CallID, Args: p.args, IdempotencyKey: p.key}}
	results, errs := r.executor(func(agenttool.Job) *callState { return p }).Results(ctx, []agenttool.Job{job})
	if p.dispatchErr != nil {
		// The consumer refused the nested call's dispatch, so its tool
		// did not run; the tool that made it decides, as for any
		// failure of the loop's own around a nested call.
		return agenttool.Result{}, r.endNested(p, p.dispatchErr)
	}
	p.result, p.err = results[0], errs[0]
	p.settled = true
	if err := r.settle(ctx, p); err != nil {
		return agenttool.Result{}, r.endNested(p, err)
	}
	return p.result, p.err
}

// replayNested gives an invocation matched to a nested call that ended
// on the record the result it ended with, without a decision or a
// dispatch: tool_start and tool_end marked replayed.
func (r *runner) replayNested(turn int, call *openresponses.FunctionCall, parent string, args json.RawMessage, rec *NestedRecord) (agenttool.Result, error) {
	var err error
	if rec.Err != "" {
		err = errors.New(rec.Err)
	}
	ran := orEmpty(rec.DispatchArgs, string(rec.Args))
	if e := r.emit(&ToolStart{RunID: r.runID, Turn: turn, CallID: call.CallID, Name: call.Name, Args: ran, Parent: parent, Invoked: args, Replayed: true}); e != nil {
		return agenttool.Result{}, e
	}
	r.recordNested(parent, *rec)
	if e := r.emit(&ToolEnd{RunID: r.runID, Turn: turn, CallID: call.CallID, Name: call.Name, Result: rec.Result, Err: err, Blocked: rec.Blocked, Reason: rec.Reason, Parent: parent, Replayed: true}); e != nil {
		return agenttool.Result{}, e
	}
	return rec.Result, err
}

// recordedCall is a nested call on the record, and whether an
// invocation has matched it.
type recordedCall struct {
	NestedRecord
	taken bool
}

// expect adds the nested calls a record holds under an approved call
// to those its tool's invocations are matched against.
func (r *runner) expect(nested []NestedRecord) {
	if len(nested) == 0 {
		return
	}
	r.nestedMu.Lock()
	defer r.nestedMu.Unlock()
	if r.recorded == nil {
		r.recorded = map[string][]*recordedCall{}
	}
	for _, n := range nested {
		r.recorded[n.Parent] = append(r.recorded[n.Parent], &recordedCall{NestedRecord: n})
	}
}

// match takes the first nested call on the record under parent, of the
// tool name with arguments JSON-equal to args, that no invocation has
// matched yet, or returns nil when there is none: the k-th such
// invocation matches the k-th such record, whatever order they arrive
// in.
func (r *runner) match(parent, name string, args json.RawMessage) *NestedRecord {
	if parent == "" {
		return nil
	}
	r.nestedMu.Lock()
	defer r.nestedMu.Unlock()
	for _, c := range r.recorded[parent] {
		if !c.taken && c.Name == name && sameArgs(orEmpty(c.Args, ""), orEmpty(args, "")) {
			c.taken = true
			rec := c.NestedRecord
			return &rec
		}
	}
	return nil
}

// ranNested keeps what this run did of the nested call p, invoked with
// args, under the batch call it was made under.
func (r *runner) ranNested(p *callState, args json.RawMessage) {
	if !p.ended {
		return
	}
	rec := NestedRecord{CallID: p.call.CallID, Parent: p.parent, Name: p.call.Name, Args: args}
	if p.dispatched {
		rec.Dispatched, rec.IdempotencyKey = true, p.key
		if !sameArgs(p.args, orEmpty(args, "")) {
			rec.DispatchArgs = p.args
		}
	}
	if !p.cut {
		rec.Ended, rec.Result, rec.Blocked, rec.Reason = true, p.result, p.blocked, p.reason
		if p.err != nil {
			rec.Err = p.err.Error()
		}
	}
	r.recordNested(p.parent, rec)
}

// recordNested keeps rec, a nested call made under parent, under the
// batch call parent was made under.
func (r *runner) recordNested(parent string, rec NestedRecord) {
	r.noteMu.Lock()
	root, ok := r.roots[parent]
	r.noteMu.Unlock()
	if !ok {
		root = parent
	}
	r.nestedMu.Lock()
	defer r.nestedMu.Unlock()
	if r.nestedRan == nil {
		r.nestedRan = map[string][]NestedRecord{}
	}
	r.nestedRan[root] = append(r.nestedRan[root], rec)
}

// nestedOf is what the pending list says of the nested calls under the
// call callID: those it was seeded with, each brought up to date by
// what this run did of it, then those this run made new.
func (r *runner) nestedOf(callID string, seeded []NestedRecord) []NestedRecord {
	r.nestedMu.Lock()
	ran := r.nestedRan[callID]
	r.nestedMu.Unlock()
	if len(ran) == 0 {
		return seeded
	}
	out := slices.Clone(seeded)
	for _, n := range ran {
		i := slices.IndexFunc(out, func(o NestedRecord) bool { return o.CallID == n.CallID })
		switch {
		case i < 0:
			out = append(out, n)
		case n.Dispatched || n.Ended:
			// A hand-off of this run is the last; one it did not make
			// leaves the earlier's key standing.
			if !n.Dispatched {
				n.Dispatched, n.IdempotencyKey, n.DispatchArgs = out[i].Dispatched, out[i].IdempotencyKey, out[i].DispatchArgs
			}
			out[i] = n
		}
	}
	return out
}

// endNested gives a nested call whose loop-side handling failed, a
// hook or a consumer, the tool_end its tool_start promised, carrying
// the failure, and returns the failure to the invoking tool. The run
// goes on: the failure is the tool's to answer.
func (r *runner) endNested(p *callState, cause error) error {
	if !p.ended {
		p.settled, p.cut = true, true
		p.err = cause
		p.result = agenttool.Result{}
		_ = r.finish(p)
	}
	return cause
}
