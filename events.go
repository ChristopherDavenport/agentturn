package agentturn

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// Event is one step of a run. Concrete types are [RunStart], [TurnStart],
// [ModelRetry], [ModelBlocked], [ItemStart], [ItemUpdate], [ItemEnd],
// [ResponseEnd], [ToolStart], [ToolDispatch], [ToolUpdate], [ToolEnd],
// [TurnEnd] and [RunEnd], [Queued], [QueueDropped] and
// [QuarantineAdded], which belong to no run, and
// [Question] and [QuestionClosed], which a running call raises. Decoded
// values are pointers, so switch on *ItemUpdate and so on.
type Event interface {
	EventType() string
}

// Event type names.
const (
	EventRunStart     = "run_start"
	EventTurnStart    = "turn_start"
	EventModelRetry   = "model_retry"
	EventModelBlocked = "model_blocked"
	EventResponseEnd  = "response_end"
	EventItemStart    = "item_start"
	EventItemUpdate   = "item_update"
	EventItemEnd      = "item_end"
	EventToolStart    = "tool_start"
	EventToolDispatch = "tool_dispatch"
	EventToolUpdate   = "tool_update"
	EventToolEnd      = "tool_end"
	EventTurnEnd      = "turn_end"
	EventRunEnd       = "run_end"
	EventQueued       = "queued"
	// EventQueueDropped names [QueueDropped].
	EventQueueDropped = "queue_dropped"
	EventNotesHeld    = "notes_held"
	// EventQuarantineAdded names [QuarantineAdded].
	EventQuarantineAdded = "quarantine_added"
)

// Reason says why a run ended.
type Reason string

// Run end reasons.
const (
	// ReasonDone means the model produced a final answer with no tool
	// calls and no queued follow-ups.
	ReasonDone Reason = "done"
	// ReasonStopped means the loop chose not to call the model again:
	// ShouldStopAfterTurn, a terminating tool result, MaxTurns or a
	// refusal on Resume. RunEnd.Cause says which.
	ReasonStopped Reason = "stopped"
	// ReasonInputRequired means BeforeToolCall deferred one or more
	// calls to the caller; RunEnd.Pending lists them and the run
	// continues once their outputs are appended (see Agent.Resume).
	ReasonInputRequired Reason = "input_required"
	// ReasonAborted means the context was cancelled. RunEnd.Err is
	// context.Cause, the reason [Agent.AbortCause] or the host's own
	// context gave, and context.Canceled when there was none. A tool
	// batch cut off by the abort leaves its calls on RunEnd.Pending.
	ReasonAborted Reason = "aborted"
	// ReasonError means the model, a hook or a subscriber failed;
	// RunEnd.Err says which.
	ReasonError Reason = "error"
)

// Source says what a run began from, in the terms the session format
// records: an input, or the answers to calls an earlier run left
// pending.
type Source string

// Run sources.
const (
	// SourceInput is a run that begins with new input, or with nothing:
	// Prompt, Continue, and the low-level Run and Continue.
	SourceInput Source = "input"
	// SourceResume is a run that begins by answering a call that was
	// pending when it started: Resume, and a Prompt that opens with the
	// outputs of the pending calls.
	SourceResume Source = "resume"
)

// Trigger names what caused a run, in the caller's own terms: a cron
// job, a channel message, a user's turn. The loop learns nothing from
// it; it carries the value from [ContextWithTrigger] to [RunStart] so a
// recorder can write it. Kind is the category and Ref the instance; a
// recorder joins them as "kind:ref" when both are set, and writes the
// three apart as well. Source names the layer that took the input, a
// gateway or a scheduler, and is not part of the joined string.
//
// Extra holds the caller's richer facts about the firing, such as when
// it was due or which attempt it is, each a JSON value under a name of
// the caller's. A session recorder writes them as members of the
// trigger object beside kind, ref and source, which is where the
// format puts them, wherever it writes the trigger: on the run start,
// on a queued input's entry and as the source of the item that drains
// it, so a firing queued behind a busy run keeps its slot. The loop
// reads nothing from Extra, but it refuses, with [ErrTriggerExtra], a
// trigger whose Extra names kind, ref or source, the members the
// format defines beside it, or holds a value that does not encode as
// JSON, where the trigger enters: a run started with it and an item
// queued with it are refused at the call, whether or not a recorder is
// attached, rather than failing a later run.
type Trigger struct {
	Kind   string
	Ref    string
	Source string
	Extra  map[string]any
}

// ErrTriggerExtra is returned for a [Trigger] whose Extra cannot be
// written beside kind, ref and source: it names one of the three, or a
// value does not encode as JSON. [Agent.Prompt], [Agent.Continue],
// [Agent.Resume], [Agent.Queue] and [Agent.Deliver] refuse such a
// trigger on their context before anything happens, and [Run] and
// [Continue] end with it before any other event.
var ErrTriggerExtra = errors.New("agentturn: trigger extra cannot be written")

// Validate returns [ErrTriggerExtra], naming the member, when Extra
// cannot be written beside kind, ref and source, and nil otherwise.
func (t Trigger) Validate() error {
	for name, v := range t.Extra {
		switch name {
		case "kind", "ref", "source":
			return fmt.Errorf("%w: %q is a member of the trigger", ErrTriggerExtra, name)
		}
		if _, err := json.Marshal(v); err != nil {
			return fmt.Errorf("%w: %q: %w", ErrTriggerExtra, name, err)
		}
	}
	return nil
}

// IsZero reports whether the trigger names nothing.
func (t Trigger) IsZero() bool {
	return t.Kind == "" && t.Ref == "" && t.Source == "" && len(t.Extra) == 0
}

// TriggerHuman is the kind of a [Trigger] saying a person sent the
// input: agentsession RFC 0001 0.21's one defined kind, under which a
// user message is read as the person's words. A host starts a run or
// queues an input under it for what the person typed, and never for a
// message it composed, which carries a kind of the host's own. The loop
// reads nothing from it; a session recorder does not write it on the
// source of an item the host marked as composed from instruction
// layers, copied or hidden, which keeps the trigger's other members, and
// [WithProvenance] refuses it as the source of a message composed from
// layers (#303).
const TriggerHuman = "human"

// TriggerA2A is the kind of a [Trigger] saying the agent's caller sent the
// input over A2A, as front/a2a puts it on what it makes of the caller's
// messages. It is what the record says of them: another agent's words, or
// a program's, and never a person's. A fold keeps them as it does a
// person's ([PersonMessages]), since the caller is whom the agent works
// for. A host puts it on nothing it composes.
const TriggerA2A = "a2a"

// TriggerCallee is the kind of a [Trigger] naming the call whose
// callee's late result an input carries: a detached call's, whose
// output said the callee was working, its answer delivered turns
// later. Ref is the call's ID, and the Extra member "task", when
// present, the callee's task. A session recorder writes an item
// delivered or queued under it with from_link naming that call's peer
// link (RFC 0001 Composition, as a peer). [CalleeTrigger] builds one.
const TriggerCallee = "callee"

// CalleeTrigger returns the [TriggerCallee] trigger for the late result
// of the call callID, from its callee's task when task is not empty. A
// host delivers a detached call's result under it:
//
//	a.Deliver(agentturn.ContextWithTrigger(ctx, agentturn.CalleeTrigger(callID, task)), item)
func CalleeTrigger(callID, task string) Trigger {
	t := Trigger{Kind: TriggerCallee, Ref: callID}
	if task != "" {
		t.Extra = map[string]any{"task": task}
	}
	return t
}

// String returns "kind:ref", or whichever of the two is set.
func (t Trigger) String() string {
	switch {
	case t.Kind != "" && t.Ref != "":
		return t.Kind + ":" + t.Ref
	case t.Kind != "":
		return t.Kind
	}
	return t.Ref
}

// RunStart opens a run. Source says whether the run answers pending
// calls or begins from input; Trigger is what the caller attached to the
// context with [ContextWithTrigger], zero when nothing was.
type RunStart struct {
	RunID   string
	Source  Source
	Trigger Trigger
}

// EventType returns "run_start".
func (*RunStart) EventType() string { return EventRunStart }

// TurnStart opens a turn and carries the exact request sent to the
// model. Inputs are the items appended to the transcript since the
// previous turn's response, or since the run started for the first
// turn: the tool outputs, the steered and queued messages, the items
// BeforeTurn added. They are what this turn's response answers, so a
// front that routes replies to the message that caused them reads them
// here rather than counting item events between turns. Arrived is the
// same items with how each came, as [TurnStartInfo.Inputs] gives them
// to BeforeTurn, plus the items that hook appended, as [InputHook],
// and, on a run's first turn, the [InputContinued] items the
// transcript already ended with when the run started, which Inputs
// does not include: Inputs keeps its definition, so a consumer that
// counted on it is unchanged, and a consumer that needs what a
// Continue answers reads Arrived.
type TurnStart struct {
	RunID   string
	Turn    int
	Request openresponses.Request
	Inputs  openresponses.Items
	Arrived []TurnInput
	// Quarantined is the run's quarantine as the request was built
	// under it: the items it holds, in no order, each named as
	// [Quarantine] named it (RFC 0001 The request, step 3). The request
	// leaves each out, or sends an output as [QuarantinedOutput], but a
	// subscriber reading the request alone cannot always tell a
	// quarantine from another difference, a hook's addition or a
	// transcript its record does not hold, so a recorder records the
	// quarantine in force from here whatever else the input holds (RFC
	// 0001 The record). It is a copy: what is quarantined later is in a
	// later event's.
	Quarantined openresponses.Items
}

// EventType returns "turn_start".
func (*TurnStart) EventType() string { return EventTurnStart }

// ModelRetry reports that a model call failed and will be attempted
// again after Delay, under [Config.Retry]. It follows the turn_start
// of the turn; the failed attempt never began an answer, and anything
// it completed on the way was dropped with it.
type ModelRetry struct {
	RunID string
	Turn  int
	// Attempt is the number of the attempt that failed, from 1, counting
	// every call the turn made; the next attempt is Attempt+1. A fold
	// after a context-length refusal is one of them, though the retry
	// policy does not count it: [Retry.Revise] and [Retry.Backoff] are
	// given the policy's own count.
	Attempt int
	Err     error
	Delay   time.Duration
	// Request is what the next attempt will send: the turn's request,
	// or what [Retry.Revise] made of it. A recorder settles on it as it
	// does on turn_start, so a fallback to another model reaches the
	// path as a config delta.
	Request openresponses.Request
	// Quarantined is the run's quarantine as the next attempt's request
	// is built under it, as [TurnStart.Quarantined] is.
	Quarantined openresponses.Items
}

// EventType returns "model_retry".
func (*ModelRetry) EventType() string { return EventModelRetry }

// ModelBlocked reports that [Config.BeforeModelCall] refused the turn's
// request, so no call was made: Request is the request as built when
// the hook ran and Err is the hook's error. It is the last event before
// the run ends, in place of the turn_start the call would have had, so
// a recorder can write the call that was refused as distinct from one
// that was made and failed. The run ends with ReasonError, or with
// ReasonStopped and StopGuard when Err wraps [ErrGuard].
//
// It also reports a call the model, or a wrapper around it, refused
// with an error marked as a guard's before the attempt committed to an
// answer: then it follows the turn's turn_start, in place of the
// response_end, Request is the request sent, and Usage is what the
// provider reported for the call, nil when it reported none, so a call
// that may have been billed is counted. The run ends with
// ReasonStopped and StopGuard.
type ModelBlocked struct {
	RunID   string
	Turn    int
	Request openresponses.Request
	Err     error
	// Usage is what the provider reported for a call the model's guard
	// refused, nil otherwise.
	Usage *openresponses.Usage
	// Quarantined is the run's quarantine as the refused request was
	// built under it, as [TurnStart.Quarantined] is: a hook that
	// quarantines and then refuses leaves no later request to carry it.
	Quarantined openresponses.Items
}

// EventType returns "model_blocked".
func (*ModelBlocked) EventType() string { return EventModelBlocked }

// QuarantineAdded reports items [Agent.Quarantine] quarantined while no
// run of the agent was active, or after its run's end was delivered,
// which no event of a run carries. Items are the ones the call added,
// Quarantined a copy of the conversation's quarantine after it, as
// [TurnStart.Quarantined] is. It belongs to no run and is delivered
// through the barrier at once: from a subscriber, right after the
// event being delivered. A recorder records the quarantine from here
// (RFC 0001 The record), so a resume before the agent runs again does
// not send the items.
type QuarantineAdded struct {
	Items       openresponses.Items
	Quarantined openresponses.Items
}

// EventType returns "quarantine_added".
func (*QuarantineAdded) EventType() string { return EventQuarantineAdded }

// ItemStart announces an item entering the transcript: a prompt or
// queued message, an assistant item as the stream opens it, or a
// function call output. For an assistant item the Item is the live
// accumulated value and fills in as updates arrive. A function call the
// loop gave an ID of its own (see [ItemEnd]) is the exception: its Item
// is a copy carrying that ID, taken as the call opened, not the live
// accumulator, so it does not fill in; each of its ItemUpdate events
// carries a fresh copy with the same ID, and its ItemEnd the completed
// call.
//
// An item the model completes before its attempt commits, a reasoning
// summary before the first token, is announced here and reaches the
// transcript when the answer begins or the response arrives (see
// [Retry]). An attempt that ends without its response drops what it
// held, so a front that renders from item_start drops what it was
// rendering when a [ModelRetry], or a run_end with an error or an
// abort, follows with no item_end for it.
type ItemStart struct {
	RunID string
	Turn  int
	Item  openresponses.Item
	// ResponseID is the ID of the response streaming the item, and empty
	// for an item the loop appended itself. It is empty too while the
	// stream has not named its response, one that sends no
	// response.created or response.in_progress before its items.
	ResponseID string
	// Hidden is set for an item the caller marked with [Hidden]: it is
	// in the model's context and a renderer should not show it. The
	// Item is the item itself, unwrapped.
	Hidden bool
	// Copied is set for an item the caller marked with [Copied]: taken
	// from another conversation, not produced in this one.
	Copied bool
	// Provenance is what the caller marked the item with through
	// [WithProvenance], nil for none: where text the person did not
	// write came from and whether it is trusted. A tool's output
	// carries the trust its tool's flow gives it ([ToolEnd.Trust]).
	Provenance *Provenance
}

// EventType returns "item_start".
func (*ItemStart) EventType() string { return EventItemStart }

// ItemUpdate carries one wire event for an assistant item. Stream is the
// openresponses event verbatim, so a front switches on the same concrete
// types it would use against a remote server. Item is the accumulated
// item so far.
//
// The Item of an ItemStart and an ItemUpdate is a snapshot: the item as
// accumulated at that event, which later events of the stream do not
// change, so a subscriber that keeps the event draws what it said.
type ItemUpdate struct {
	RunID  string
	Turn   int
	Item   openresponses.Item
	Stream openresponses.StreamEvent
	// ResponseID is the ID of the response streaming the item, and
	// empty while the stream has not named its response.
	ResponseID string
}

// EventType returns "item_update".
func (*ItemUpdate) EventType() string { return EventItemUpdate }

// ItemEnd carries a completed item. For an assistant item it is emitted
// only after output_item.done; partial items never arrive here. The item
// is in the transcript when this event is delivered. A function call
// the model gave no call ID, or one another call already has, carries
// an ID of the loop's own, the model's with a random suffix, here as on
// its ItemStart and every ItemUpdate, and ModelCallID keeps the
// model's: a call ID names one call.
type ItemEnd struct {
	RunID string
	Turn  int
	Item  openresponses.Item
	// ResponseID is the ID of the response that produced the item, and
	// empty for an item the loop appended itself. It is empty too for a
	// model's item that completed before the stream named its response,
	// one that sends no response.created or response.in_progress: the
	// response's ID arrives on its ResponseEnd. The session recorder
	// holds such an item while the model call is in flight and writes
	// it, in order, with the response's ID once the response ends.
	ResponseID string
	// Hidden is set for an item the caller marked with [Hidden]: it is
	// in the model's context and a renderer should not show it. A
	// session recorder writes its entry with visible false.
	Hidden bool
	// Copied is set for an item the caller marked with [Copied]: taken
	// from another conversation, as a child prompted with its parent's
	// is. A session recorder writes its entry with copied_from, and no
	// decision for a call so marked or for its output.
	Copied bool
	// Provenance is what the caller marked the item with through
	// [WithProvenance], nil for none: where text the person did not
	// write came from and whether it is trusted. A tool's output
	// carries the trust its tool's flow gives it ([ToolEnd.Trust]). A
	// session recorder writes its layers as instructions_part, its
	// trust as trust and its source as the item's source, over
	// Trigger.
	Provenance *Provenance
	// Trigger, for an item the run was prompted with, is the run's
	// [Trigger], so a recorder can write how the input arrived; it is
	// zero for every other item, a queued input included, whose own
	// trigger rode on its [Queued] report, and an output [Agent.Resume]
	// appends for a pending call, whose decision says who gave it. It
	// says how the input arrived, not who wrote the item: the loop
	// carries it unread, so an item composed from layers, copied or
	// hidden that a run a person started was prompted with carries the
	// kind [TriggerHuman] here, which a session recorder clears in the
	// record (#303). The record is the truth; a live view tells such an
	// item by its Provenance, Copied and Hidden, never by this kind.
	Trigger Trigger
	// ModelCallID is the call ID the model gave a function call the
	// loop gave an ID of its own, because the model's named a call in
	// the transcript or one the agent reserved. It is empty for every
	// other item, and for a call the model gave no ID.
	ModelCallID string
}

// EventType returns "item_end".
func (*ItemEnd) EventType() string { return EventItemEnd }

// ResponseEnd carries the folded response of a turn, usage included, as
// soon as the stream ends and before any tool of the turn runs. Its
// output items have all been delivered with item_end. A response that
// failed is delivered here too, before the run ends with the error, so
// a recorder can write it, and so is one a [Config.OutputGuard]
// withheld a message of, with Withheld set. The response's function
// calls the stream completed are the items the transcript holds, the
// same values item_end delivered, so a consumer that edits one edits
// the transcript: treat every item an event carries as read-only, as
// the transcript is. A call the response lists that the stream never
// completed is a copy carrying the ID the loop decided for it.
type ResponseEnd struct {
	RunID    string
	Turn     int
	Response *openresponses.Response
	// Withheld says OutputGuard withheld a message of the response,
	// which stops the run with [StopGuard]. Response is then the
	// loop's account of it, not the server's: incomplete with
	// content_filter, no error, the response ID and usage the stream
	// gave, the usage of the whole response when its terminal event
	// arrived, since the loop reads the rest of the stream for it, and
	// as output the items the transcript took from it, without the
	// withheld message or anything after it. No turn_end follows; the
	// outputs closing its calls and the run_end do. A server's own
	// content_filter response is not withheld: it is carried as it
	// arrived, and stops the run with [StopContentFilter].
	Withheld bool
}

// EventType returns "response_end".
func (*ResponseEnd) EventType() string { return EventResponseEnd }

// ToolStart announces a tool call after preflight, in the model's order.
// Turn is the turn whose response made the call, and 0 for a call
// approved through Agent.Resume, whose batch runs before the run's
// first model call; its tool_dispatch, tool_update and tool_end carry
// 0 too.
// Args are the arguments the tool receives, which a decision may have
// rewritten; the function_call item in the transcript keeps the model's.
// Decision is what BeforeToolCall returned for the call, nil when there
// was no hook or it returned nil; for a call approved through
// Agent.Resume it carries the caller's arguments, when they gave any,
// and nothing else.
type ToolStart struct {
	RunID    string
	Turn     int
	CallID   string
	Name     string
	Args     json.RawMessage
	Decision *ToolDecision
	// Parent is the ID of the call whose tool made this one with
	// [Invoke], and empty for a call the model made. A nested call has
	// no function_call item in the transcript: it is the work of the
	// call that made it.
	Parent string
	// Invoked are the arguments a nested call was invoked with, before
	// a decision rewrote them into Args, so a recorder can match the
	// call when its parent runs again; nil for a call the model made.
	Invoked json.RawMessage
	// Replayed says a nested call matched one on the record that had
	// ended: no decision is made, nothing is dispatched, and its
	// tool_end carries the recorded result ([PendingCall.Nested]).
	Replayed bool
}

// EventType returns "tool_start".
func (*ToolStart) EventType() string { return EventToolStart }

// ToolDispatch reports that a call has been handed to its tool: it has
// taken a slot in the batch's bound and its turn in its chain, and the
// tool is about to run. tool_start says the call was decided; this
// says it started, which for a batch wider than the bound or serial
// by a tool's request is later, and for a call cut off in between
// never. It is where a session recorder writes the dispatch entry, so
// a call cut off before it reads as never started and one cut off
// after as possibly run. It is raised on the call's own goroutine,
// serialised with the run's events, and a subscriber that fails on it
// stops the call: it ends with that error and the tool does not run,
// so a dispatch that could not be made durable is never followed by a
// side effect the record cannot see. That is a failure, not a way to
// refuse a call, which is [Config.BeforeToolCall]'s, since a subscriber
// observes: for a call the model made the run ends with [ReasonError],
// and for a nested call the failure is returned to the invoking tool
// from [Invoke], which decides what follows. The call is
// then pending as [PendingUndispatched], or still as [PendingAborted]
// when an earlier run dispatched it, and its tool_end is
// [ToolEnd.Withdrawn], so a recorder called before the subscriber that
// failed, which has written the dispatch, writes that the hand-off was
// withdrawn. Parent is set for a nested call.
//
// IdempotencyKey is the key the tool receives on agenttool.Call: the
// loop mints one for every call it dispatches and keeps it when the
// call runs again, from the pending call or the [Answer] that approved
// it. A recorder writes it with the dispatch, so a host resuming after
// a restart can hand a keyed tool the key of the dispatch it repeats.
type ToolDispatch struct {
	RunID          string
	Turn           int
	CallID         string
	Name           string
	Parent         string
	IdempotencyKey string
}

// EventType returns "tool_dispatch".
func (*ToolDispatch) EventType() string { return EventToolDispatch }

// ToolUpdate carries progress from a running tool.
type ToolUpdate struct {
	RunID   string
	Turn    int
	CallID  string
	Name    string
	Partial agenttool.Result
}

// EventType returns "tool_update".
func (*ToolUpdate) EventType() string { return EventToolUpdate }

// ToolEnd carries a finished call, in completion order. Err is set when
// the tool failed, the arguments were invalid or no tool had the name;
// Blocked is set when BeforeToolCall refused the call. In both cases
// Result holds the error output the model sees. Deferred is set when
// BeforeToolCall handed the call to the caller: nothing ran, Result is
// empty and no output is appended. A call cancelled by an abort ends
// with the context error as Err; its output is not appended either, and
// the call is listed on RunEnd.Pending.
type ToolEnd struct {
	RunID    string
	Turn     int
	CallID   string
	Name     string
	Result   agenttool.Result
	Err      error
	Blocked  bool
	Deferred bool
	// Reason is the decision's reason for a blocked or a deferred call:
	// the rule that refused it, or the one that raised the question a
	// front now asks the user. Empty otherwise.
	Reason string
	// Parent is the ID of the call whose tool made this one with
	// [Invoke], and empty for a call the model made.
	Parent string
	// Withdrawn says the call's tool_dispatch was raised and a
	// subscriber failed on it, so the tool never ran: the hand-off was
	// withdrawn. A recorder that wrote the dispatch before that
	// subscriber failed writes so, and the call reads as never started
	// rather than as one that may have run.
	Withdrawn bool
	// Cut says the call was cut off, by a cancellation or by a failure
	// of the run, before it had a result of its own: Err is the
	// cancellation or the failure, its output is not appended, and the
	// call is left pending. A call that settled with a result of its own
	// is not cut, and the batch appends its output with the others: a
	// recorder that sees such a call settle while other calls of the
	// batch still run keeps its result, so a process that dies before
	// the batch's outputs are appended does not run it again.
	Cut bool
	// Replayed says the result is the one a record held for a nested
	// call that had ended, given again without running its tool.
	Replayed bool
	// Trust is what the flow the call's tool states gives its output
	// ([agenttool.FlowOf]): its labels, an empty Reads for a tool that
	// states it reads neither untrusted nor private content, nil for a
	// tool that states no flow, a call its tool never ran and a
	// replayed one. The output's item events carry the same as their
	// [Provenance.Trust], and a recorder writes it as agentsession RFC
	// 0001's trust on the call's result entry, which carries the trust
	// of the output's entry (#321).
	Trust *Trust
	// Task is the ID of the task the call handed back and the agent
	// took, empty for any other call. The call's output in its turn is
	// marked interim with it ([openresponses.MarkInterim]), and the
	// task's end follows as the call's late output: a recorder that
	// writes the result before the output writes it so marked, since an
	// output after a result holds the result's item member for member.
	Task string
}

// EventType returns "tool_end".
func (*ToolEnd) EventType() string { return EventToolEnd }

// TurnEnd closes a turn with the folded response, usage included, and
// the tool results in the model's order. The response is the one
// [ResponseEnd] carried, its items shared with the transcript.
type TurnEnd struct {
	RunID       string
	Turn        int
	Response    *openresponses.Response
	ToolResults []agenttool.Result
}

// EventType returns "turn_end".
func (*TurnEnd) EventType() string { return EventTurnEnd }

// StopCause says what ended a run with ReasonStopped.
type StopCause string

// Stop causes.
const (
	// StopMaxTurns: Config.MaxTurns was reached with tools still being
	// called or items still queued, which the next run takes.
	StopMaxTurns StopCause = "max_turns"
	// StopHook: ShouldStopAfterTurn returned true.
	StopHook StopCause = "hook"
	// StopGuard: ShouldStopAfterTurn, BeforeTurn, BeforeModelCall or
	// OutputGuard returned an error wrapping [ErrGuard]; the error is on
	// RunEnd.Err. Stopped before the model call, the turn has no
	// turn_start; from BeforeModelCall, the request it refused is on a
	// model_blocked. From OutputGuard, the message it ruled on is not
	// appended and has no item_end, though its deltas went out as
	// item_update; the turn's response_end has Withheld set and no
	// turn_end follows, and RunEnd.Withheld is set. A function call the
	// withheld response added to the transcript before the message is
	// answered with a [WithheldCallOutput] output, with its item_end
	// and no tool events, before the run ends, so RunEnd.Pending is
	// empty and the next prompt goes ahead. A call is added once a
	// message or a call of the response has opened with
	// output_item.added; on a stream that sends output_item.done alone
	// the calls before the message are still held when the guard
	// rules, and are dropped with it, in no item_end and not in the
	// transcript.
	StopGuard StopCause = "guard"
	// StopTerminate: every result of the batch set Terminate, so the
	// tools answered on the model's behalf.
	StopTerminate StopCause = "terminate"
	// StopPartialTerminate: some results of the batch set Terminate and
	// others did not. The run ends so the host can act on the call that
	// asked to end it; the other calls ran and their outputs are in the
	// transcript.
	StopPartialTerminate StopCause = "partial_terminate"
	// StopRefused: an answer built with [Refuse] ended the run instead
	// of calling the model.
	StopRefused StopCause = "refused"
	// StopContentFilter: the model's response ended incomplete with
	// reason content_filter, the provider's refusal. Its function calls
	// are never dispatched: each is answered with a [RefusedCallOutput]
	// output, with its item_end and no tool events, before the run ends,
	// so RunEnd.Pending is empty and the next prompt goes ahead. No
	// turn_end follows the response_end, and the items steered in during
	// the turn stay queued. RunEnd.Incomplete carries the response's
	// incomplete_details as the provider gave them and RunEnd.Refusal
	// its refusal text; the end is no answer. It is not [StopRefused],
	// which is a refusal on resume, nor [StopGuard]: nothing is
	// withheld and no error is set.
	StopContentFilter StopCause = "content_filter"
	// StopMaxOutputTokens: the model's last response, which made no
	// calls and would have ended the run done, ended incomplete at its
	// output limit (max_output_tokens), or incomplete naming no reason.
	// Its text is still the answer, and Answer returns it; the cause
	// and RunEnd.Incomplete, the response's incomplete_details, are how
	// a caller tells that the answer was cut short. A response cut with
	// calls is not this stop: its calls run and the run goes on.
	StopMaxOutputTokens StopCause = "max_output_tokens"
)

// RunEnd closes a run. Exactly one is emitted per run and nothing
// follows it. Items are the items the run appended to the transcript.
// A run refused before it started ([ErrNoPrompt], [ErrCannotContinue],
// [ErrNoModel]) is one RunEnd with ReasonError, an empty RunID and no
// other event.
type RunEnd struct {
	RunID  string
	Items  Transcript
	Reason Reason
	// Cause says what stopped the run when Reason is ReasonStopped, and
	// is empty otherwise.
	Cause StopCause
	// Err is set when Reason is ReasonError; to context.Cause of the
	// run's context when Reason is ReasonAborted, which is the cause
	// [Agent.AbortCause] or the host's own context carried and
	// context.Canceled when there was none, wrapping the failure of a
	// subscriber or a hook when one failed for a reason of its own
	// while the run was being aborted; and to the guard's error when
	// Reason is ReasonStopped with Cause StopGuard. The failure also
	// rides on its own, as Failure.
	Err error
	// Failure is the failure of a subscriber or a hook that failed for
	// a reason of its own while the run was being aborted, the one Err
	// wraps beside the cause, and nil otherwise. A front renders the
	// reason; a host that keeps a record checks Failure, since a
	// non-nil one means the record of the run may be short.
	Failure error
	// Pending lists the function calls in the transcript with no
	// function_call_output, in transcript order, each with why: the
	// calls a deferred decision handed to the caller when Reason is
	// ReasonInputRequired, and the calls an abort or a failure cut off
	// before their outputs were appended. It is empty for ReasonDone
	// and ReasonStopped. The transcript is a valid input again once
	// each has an output, which Agent.Resume appends.
	Pending []PendingCall
	// Notes are the notes the run owed after outputs it had appended,
	// with no call left pending to wait on, and could not append: a
	// subscriber failed on one. The next run appends them first, before
	// anything it brings; an [Agent] carries them ([State.Notes]), and a
	// caller of [Run] puts their items before its next prompts. A
	// recorder writes them, as the last [NotesHeld] it kept or from this
	// end, and a host restoring the session seeds them with [WithNotes]
	// or [Agent.SetNotes], with their Mode, Trigger and CallID. With
	// calls pending the notes are on [PendingCall.Notes] instead.
	Notes []Note
	// Quarantined is the run's quarantine as the run ended, as
	// [TurnStart.Quarantined] is: what a tool of the last batch, a hook
	// after the last request or [Agent.Quarantine] during the run
	// quarantined reaches no request of this run, so a recorder records
	// it from here (RFC 0001 The record). What the host quarantines
	// after the run ends reaches the next run's first turn_start.
	Quarantined openresponses.Items
	// Withheld says the run ended because [Config.OutputGuard]
	// withheld a message, or the model call failed with an error
	// wrapping [ErrGuard] after its response began, with Reason
	// ReasonStopped and Cause StopGuard: the model's last word was kept from the transcript,
	// so whatever message Items end with was said before it and is no
	// answer, and Answer reports none.
	Withheld bool
	// Incomplete is the incomplete_details of the response that ended
	// the run with Cause [StopContentFilter] or [StopMaxOutputTokens],
	// or of a response the output limit cut that another stop followed,
	// the stop hook's, the turn limit's or a terminating result's, as
	// the provider gave them, members this package does not define, such
	// as an adapter's anthropic.refusal_category, included in Extra. It
	// is nil for every other end, a guard's stop included.
	Incomplete *openresponses.IncompleteDetails
	// Refusal is the text of the refusal parts of that response's
	// assistant messages as the transcript kept them, in order, joined
	// by newlines: an OutputGuard's replacement stands in for the
	// message it replaced, as it does for Answer. It is empty when the
	// provider sent none, the guard replaced it with none, or the run
	// ended otherwise.
	Refusal string
}

// EventType returns "run_end".
func (*RunEnd) EventType() string { return EventRunEnd }

// Answer returns the run's answer: the text of the assistant message
// that ends Items, and whether there is one with text. Extension items
// after it, whose types are namespaced as [DefaultFilter] tells them,
// do not count: an adapter may write one once the text is complete. A
// run whose last other item is anything else did not answer, whatever
// it said along the way: text before a call is a preamble, and a guard
// that refuses the next turn leaves the preamble last among the
// messages but not last among the items. A message that OutputGuard
// replaced is the replacement, and an empty one is no answer. A run
// whose message OutputGuard withheld (Withheld) did not answer either,
// though a message the same response spoke before it may end Items, and
// nor did one the provider's content filter stopped
// ([StopContentFilter]), whatever text its refused message holds.
func (e *RunEnd) Answer() (string, bool) {
	if e.Withheld || e.Cause == StopContentFilter {
		return "", false
	}
	last := len(e.Items) - 1
	for last >= 0 && (e.Items[last] == nil || strings.Contains(e.Items[last].ItemType(), ":")) {
		last--
	}
	if last < 0 {
		return "", false
	}
	m, ok := e.Items[last].(*openresponses.Message)
	if !ok || m.Role != openresponses.RoleAssistant {
		return "", false
	}
	text := m.Text()
	return text, text != ""
}

// PendingReason says why a call has no output.
type PendingReason string

// Pending reasons.
const (
	// PendingDeferred: BeforeToolCall handed the call to the caller and
	// nothing has answered it. The tool did not run.
	PendingDeferred PendingReason = "deferred"
	// PendingAborted: the run was aborted or failed after the call was
	// handed to its tool, in this run or an earlier one. The tool may
	// have run to completion, so its side effect may have happened, and
	// the call is ambiguous: [Agent.Resume] runs it again only as
	// agenttool's replay rule allows.
	PendingAborted PendingReason = "aborted"
	// PendingUndispatched: the loop did not hand the call to its tool,
	// so the tool did not run: a subscriber refused its tool_dispatch,
	// or the run was aborted or failed before the call's turn. A
	// recorder registered before a subscriber that refused has already
	// written the dispatch; see [ToolDispatch]. Nothing has decided to
	// run it, so an approval of it through [Agent.Resume] is put to
	// BeforeToolCall as the call would be in a run, with
	// [PendingCall.Args]: an approval given before the run ended did not
	// run it, and what it was given for is what is put to the hook.
	PendingUndispatched PendingReason = "undispatched"
	// PendingUnknown: the call was found without an output in a
	// transcript the agent was seeded with, so the loop cannot say
	// whether it ran. A session recorded with dispatch entries can, and
	// [WithPending] seeds the agent with what it says.
	PendingUnknown PendingReason = "unknown"
	// PendingAnswered: a record says the call was answered without
	// being run again, and stopped before the answer's output: a crash
	// between the two. It is owed its output and nothing else, so
	// [Agent.Resume] answers it only with an output and refuses an
	// approval with [ErrCallAnswered]. Only [WithPending] and
	// [Agent.SetPending] give it; a live run never leaves one.
	PendingAnswered PendingReason = "answered"
	// PendingRejected: a record says a decision refused the call before
	// it reached its tool, and stopped before the refusal's output: a
	// crash between the two. The tool did not run, and the call is owed
	// that refusal as its output and nothing else, so [Agent.Resume]
	// answers it only with an output and refuses an approval with
	// [ErrCallAnswered]. Only [WithPending] and [Agent.SetPending] give
	// it; a live run never leaves one.
	PendingRejected PendingReason = "rejected"
	// PendingReturned: a record says the call's tool returned, a
	// result, before its output joined the transcript: a crash while
	// the rest of its batch ran. Its outcome is known and is in Ran, so
	// it is owed that output, or another the caller writes in its
	// place, and nothing else: [Agent.Resume] refuses an approval of it
	// with [ErrCallAnswered], and it is never run again. Only
	// [WithPending] and [Agent.SetPending] give it; a live run never
	// leaves one.
	PendingReturned PendingReason = "returned"
)

// PendingCall is a function call with no output and the reason it has
// none.
type PendingCall struct {
	Call   *openresponses.FunctionCall
	Reason PendingReason
	// Tool is the tool the call resolved to in the run that made it, so
	// a prompt can show what it asks about, its annotations and where
	// it runs; nil for a call no tool has the name of and for a call the
	// run did not make, one found in a seeded transcript.
	Tool agenttool.Tool
	// Dispatched, for a deferred call, says it was handed to its tool
	// before it was held: a record holds a hold after the call's
	// dispatch, so the call may have run and waits on someone to say
	// whether it runs again. Its approval is held to the replay rule as
	// an aborted call's is, with IdempotencyKey and Args. The loop's
	// own BeforeToolCall defers a call before it is handed over, so
	// only [WithPending] and [Agent.SetPending] set it.
	Dispatched bool
	// IdempotencyKey is the key the call carried the last time it was
	// handed to its tool, for a call that may have run, and empty
	// otherwise: the key of the dispatch an approval repeats. An
	// approval of the call through [Agent.Resume] runs it with this
	// key unless the answer carries its own.
	IdempotencyKey string
	// Args are the arguments the call runs with when it is approved:
	// for a call that may have run, those its last hand-off gave the
	// tool, and for a deferred one, those the decision that held it
	// rewrote them to, so an approval runs what was decided on. For a
	// call approved that ended its run not handed to its tool they are
	// the ones approved, the approver's own or the hold's. They are nil
	// when they are the call's own, or nobody decided on others: a
	// hook's rewrite of a call nobody was asked about is not kept, and
	// the hook makes it again. An approval runs the call with them
	// unless the answer carries its own.
	Args json.RawMessage
	// Ran is the output the call has where it ran, when a record shows
	// it dispatched and completed off the path the agent continues, on
	// a branch a rebase left or in the session this one forks, or shows
	// its tool returned before its output joined the path, a call
	// pending as [PendingReturned]. The loop never sets it;
	// agentturn/session's Pending does, from the record, and its
	// ReplayAnswers answers the call with it rather than running the
	// call again, as a host answering the call itself should. nil for
	// every other call.
	Ran *openresponses.FunctionCallOutput
	// RanWhere says where the call ran, for a call with Ran: the reason
	// an answer giving that output carries.
	RanWhere string
	// Refused is the reason the call was refused, for a call pending as
	// [PendingRejected]: what a reject decision said before the output
	// that carries it was written. The loop never sets it;
	// agentturn/session's Pending does, from the record, and the output
	// such a call is owed is this text, as ReplayAnswers gives it.
	Refused string
	// Decision is the BeforeToolCall decision that deferred the call,
	// for a call pending as [PendingDeferred]: its Reason is the rule
	// that raised the question, which a front shows the person it asks,
	// and By who held it. It travels with the run's end, so a front
	// that has only the [RunEnd] can say why the call waits. The loop
	// sets it for a call a hook deferred in a run and keeps it while
	// the call stays deferred; agentturn/session's Pending sets it from
	// the record's hold decision. It is nil for every other call, and
	// for a deferred call held before the agent was built, unless a
	// record says why.
	Decision *ToolDecision
	// Question is the question a person was asked under the call and
	// had not answered when its run was cut: a tool's own question, or
	// one [Ask] put about a nested call. It tells a front, and a host
	// answering the call, that the call was waiting on a person, and
	// what it asked, where the reason alone says only that the call may
	// have run. The loop never sets it; agentturn/session's Pending
	// does, from the record. nil for every other call.
	Question *OpenQuestion
	// Notes are the notes waiting on the outputs of the pending calls:
	// what a decision or a person said about a call of their batch,
	// held because a call of it was deferred or cut before its output,
	// so that nothing comes between the calls and their outputs. A call
	// that never reached its tool keeps its notes until it runs or is
	// refused, and they follow the outputs then: a person's words are
	// never dropped. A note said again about the same call, by a hook
	// that decides it again or an answer a host retries, is held once
	// ([Note.CallID]). The loop puts them on the last pending call,
	// since the calls pending at once are of one batch, and the run that
	// answers the calls appends them after the outputs, before anything
	// else it brings, each as it arrived the first time. An [Agent]
	// carries them itself; a caller of [Run] passes their items back
	// after the outputs it answers with, and a recorder keeps them, so
	// an agent seeded with the pending calls ([WithPending]) appends
	// them as the one that held them would have.
	Notes []Note
	// Nested are the nested calls a record holds under the call, its
	// tool's and theirs, in the order the record first names each: what
	// the call's tool did through [Invoke] the last times it ran. When
	// the call runs again its tool's invocations are matched against
	// them, so a nested call already on the record keeps its ID and its
	// key, and one that ended returns its recorded result without
	// running; see [NestedRecord]. agentturn/session's Pending sets it
	// from the record; the loop carries it onto the pending list of a
	// run that leaves the call pending, with the nested calls that run
	// made under it.
	Nested []NestedRecord
}

// NestedRecord is what a record holds of one nested call, a call a
// tool made through [Invoke], for matching the invocations of the
// tool's next run against it. Under one parent, the k-th invocation of
// a tool with JSON-equal arguments matches the k-th record of that
// tool with those arguments, whatever order the invocations arrive in.
type NestedRecord struct {
	// CallID is the nested call's ID and Parent the call whose tool
	// made it.
	CallID string
	Parent string
	Name   string
	// Args are the arguments the tool invoked it with, before a
	// decision rewrote them: what an invocation is matched on.
	Args json.RawMessage
	// Dispatched says it was handed to its tool, a hand-off no consumer
	// withdrew, so it may have run. IdempotencyKey is the key of its
	// last hand-off and DispatchArgs the arguments it ran with, nil when
	// they are Args.
	Dispatched     bool
	IdempotencyKey string
	DispatchArgs   json.RawMessage
	// Ended says it settled with a result of its own, or a refusal, and
	// was not cut off: Result and Err are what the invoking tool was
	// given, and a matched invocation is given them again. A call that
	// was cut off has not ended.
	Ended  bool
	Result agenttool.Result
	Err    string
	// Blocked says a decision refused the call, and Reason is that
	// refusal's reason, which a replayed tool_end carries again.
	Blocked bool
	Reason  string
}

// RecordedDetails is a Details value as a record kept it: the namespace
// and the JSON of an agenttool.Recordable, given back on the result of
// a nested call replayed from a record, so a recorder reading it, or
// agenttool.RecordOf, gets the record it was. The Go value it was made
// from does not survive the record.
type RecordedDetails struct {
	NS   string
	Data json.RawMessage
}

// RecordNS returns the namespace the record was kept under.
func (d RecordedDetails) RecordNS() string { return d.NS }

// MarshalJSON returns the record's JSON as kept.
func (d RecordedDetails) MarshalJSON() ([]byte, error) {
	if len(d.Data) == 0 {
		return []byte("null"), nil
	}
	return d.Data, nil
}

// Note is a note waiting on the outputs of its batch: the item and how
// it arrived, so it is appended as it would have been had nothing
// waited.
type Note struct {
	Item openresponses.Item
	// Mode is how it arrives: [InputTool] for a note on a call of a
	// batch, a decision's, an approval's or one said under the call
	// while it ran, and [InputResume] for a person's note on a Resume's
	// output answer.
	Mode InputMode
	// Trigger is what its item_end carries, and what says that it is a
	// person's words ([PersonMessages]): the trigger of the Resume that
	// brought it, or, for one said while the run went on, the run's when
	// that is the person's or a caller's, and [TriggerHuman] when the answer
	// names a person on another run. A note on a call of a batch that a
	// policy or another model said, a decision's among them, has none.
	Trigger Trigger
	// CallID is the call the note was said about, for a nested call or a
	// tool's question the batch call it was made under. A note equal to
	// one already held for the same call, the same mode and the same
	// message, is not held again, so a hook that decides a call again or
	// a host that retries an answer says it once.
	CallID string
}

// NotesHeld reports the notes now waiting on outputs, the whole set,
// each time it changes from what was last reported or what the run
// started with. A note is reported held before the first output or item
// it waits on is appended: before a Resume's output answer that carries
// it, and before the outputs of the batch whose call it is about, a
// hook's, an approval's, a released call's and one said under a call
// alike, and so is the loop's own note about the calls of a response
// that failed part way, as soon as it fails. It is reported gone, the set
// shrunk or emptied, only after its own item is appended. So a recorder
// that keeps the last report holds every note from before its outputs
// until after its item, and a process that dies anywhere between loses
// nothing a person said. The run's end
// carries the same set, on [PendingCall.Notes] while calls wait and on
// [RunEnd.Notes] when none does.
type NotesHeld struct {
	RunID string
	Notes []Note
}

// EventType returns "notes_held".
func (*NotesHeld) EventType() string { return EventNotesHeld }

// OpenQuestion is a question a record shows asked under a call and
// never answered: the run was cut while a person decided.
type OpenQuestion struct {
	// ID is the ID of the record's entry that asked it.
	ID string
	// Message is the question as it was put.
	Message string
	// Call is the call the question is about, for one [Ask] put about a
	// nested call or a front put about a model's call: its ID, name and
	// the call whose tool made it, as far as the record names them. It
	// is nil for a tool's own question, which is about the pending call.
	Call *AskedCall
}

// Reason says that the question was open and what it asked, for the
// reason of an answer given the call it was asked under, such as a
// replay's: `a question was open: "<message>"`, followed by
// ` about call <id> (<name>)` when it was about another call.
func (q *OpenQuestion) Reason() string {
	reason := fmt.Sprintf("a question was open: %q", q.Message)
	if q.Call != nil && q.Call.CallID != "" {
		reason += " about call " + q.Call.CallID
		if q.Call.Name != "" {
			reason += " (" + q.Call.Name + ")"
		}
	}
	return reason
}

// MayHaveRun reports whether the call may have run and an approval of
// it is held to agenttool's replay rule: it is pending as
// [PendingAborted] or [PendingUnknown], or deferred after it was
// dispatched. A call pending as [PendingAnswered] or [PendingReturned]
// may have run too, or did, but it is owed an output and no approval,
// as one pending as [PendingRejected] is.
func (p PendingCall) MayHaveRun() bool {
	return p.Reason == PendingAborted || p.Reason == PendingUnknown || p.Reason == PendingDeferred && p.Dispatched
}

// PendingCalls returns the calls of pending, in order.
func PendingCalls(pending []PendingCall) []*openresponses.FunctionCall {
	if len(pending) == 0 {
		return nil
	}
	out := make([]*openresponses.FunctionCall, len(pending))
	for i, p := range pending {
		out[i] = p.Call
	}
	return out
}

// QueueMode says which queue an item was accepted into.
type QueueMode string

// Queue modes.
const (
	// QueueSteer is [Agent.Steer]: the item joins the run after the
	// current tool batch, before the next model call.
	QueueSteer QueueMode = "steer"
	// QueueFollowUp is [Agent.FollowUp]: the item joins the run when it
	// would otherwise end.
	QueueFollowUp QueueMode = "follow_up"
)

// Queued reports an item [Agent.Steer] or [Agent.FollowUp] accepted
// into a queue, before any run appends it, so a host writing what it
// accepted can tell an item it was given from one a run produced. It
// belongs to no run: it is delivered under the delivery barrier after
// the accept, by a run in flight without waiting for its next event
// (#302), by an agent idle with calls pending at once, and by one idle
// with nothing pending at the next run's start, which is why it is not
// the accept itself and a subscriber's error cannot refuse the item. A
// subscriber's error on a report made between the run's events ends the
// run at its next event, and on one made while calls were pending, the
// next run at its first, which has a run_end and no run_start. The agent
// does not report the item it failed on again, but the session package's
// recorder writes an input whose write failed with its next queued write.
// The error held for the next run is forgotten with the pending calls, or
// when the subscriber that returned it unsubscribes.
//
// While the agent waits idle on calls the event comes under the values of
// the last run's context, not the accept's, and under a background
// context before the first run. A subscriber does not start a run from it
// ([Agent.Subscribe]).
//
// RunID names the run that was in flight when the item was accepted,
// from the moment it was started, and is empty when the agent was idle
// or the run in flight was past its last drain, after its final
// turn_end or once it had decided to stop, so the item waits for the
// next run. A run named here may still stop before it drains the item,
// which then waits as well.
type Queued struct {
	RunID string
	Item  openresponses.Item
	// Mode is the queue the item joined. An item handed in with
	// [Agent.Deliver] joins the steer queue and is reported with
	// QueueSteer; the turn that drains it tells it apart as
	// [InputDeliver] in [TurnStartInfo.Inputs] and [TurnStart.Arrived],
	// since how an item arrived is a fact about the turn, and the queue
	// it waited in a fact about the agent.
	Mode QueueMode
	// Input says how the item arrived: [InputSteer] or [InputFollowUp]
	// for an item queued, and [InputDeliver] for one delivered, which
	// must reach the model and for which [Agent.Deliver] starts a run
	// when none takes it. A recorder writes it on the queued entry, so
	// an input owed after a restart is handed back the way it arrived.
	Input InputMode
	// Hidden is set for an item the caller marked with [Hidden].
	Hidden bool
	// Copied is set for an item the caller marked with [Copied], taken
	// from another conversation: a session recorder writes its queued
	// entry with the trust the copy carries and without the kind
	// [TriggerHuman], as it writes the item that drains it.
	Copied bool
	// Trigger is what brought the item in, from the context given to
	// [Agent.Queue], zero for [Agent.Steer] and [Agent.FollowUp]: the
	// run start names what started the run, and an input that joins it
	// has a provenance of its own. It is the Source of the item's
	// [Provenance] when that names one. Like [ItemEnd.Trigger] it says
	// how the input arrived, not who wrote it: a composed, copied or
	// hidden item queued under the kind [TriggerHuman] carries that kind
	// here, and a session recorder writes its queued entry without it
	// (#303).
	Trigger Trigger
	// Provenance is what the caller marked the item with through
	// [WithProvenance], nil for none. The item's own events carry it
	// again when a run appends it.
	Provenance *Provenance
}

// EventType returns "queued".
func (*Queued) EventType() string { return EventQueued }

// QueueDropped reports the items [Agent.DropQueued] took out of the
// queues before any run appended them, so a view that lists what is
// queued, from the [Queued] reports, clears them, and a front can hand
// a person's input back to them. Items are as they were queued, marks
// included, steered and delivered items first, then follow-ups. An item
// whose Queued report had not been delivered yet is among them and is
// never reported as queued. It belongs to no run and is delivered
// through the barrier at once, as [QuarantineAdded] is: from a
// subscriber, right after the event being delivered.
type QueueDropped struct {
	Items openresponses.Items
}

// EventType returns "queue_dropped".
func (*QueueDropped) EventType() string { return EventQueueDropped }

var (
	_ Event = (*Queued)(nil)
	_ Event = (*QueueDropped)(nil)
	_ Event = (*RunStart)(nil)
	_ Event = (*TurnStart)(nil)
	_ Event = (*ModelRetry)(nil)
	_ Event = (*ModelBlocked)(nil)
	_ Event = (*ItemStart)(nil)
	_ Event = (*ItemUpdate)(nil)
	_ Event = (*ItemEnd)(nil)
	_ Event = (*ResponseEnd)(nil)
	_ Event = (*ToolStart)(nil)
	_ Event = (*ToolUpdate)(nil)
	_ Event = (*ToolEnd)(nil)
	_ Event = (*TurnEnd)(nil)
	_ Event = (*RunEnd)(nil)
)
