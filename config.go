package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// Model is anything that can stream an Open Responses response.
type Model = openresponses.Streamer

// Transcript is the conversation as the model sees it, plus app-only
// items that the [Config.Filter] removes before each call.
type Transcript = openresponses.Items

// ExecutionMode selects how a batch of tool calls runs.
type ExecutionMode int

const (
	// ExecParallel runs the calls of a batch concurrently, bounded by
	// [Config.MaxParallelTools], unless a tool in the batch is
	// agenttool.Sequential. A call of an agenttool.Barrier tool runs
	// alone in its place: after every call before it has been settled,
	// AfterToolCall included, and before any call after it is
	// dispatched; the calls between two barriers run concurrently.
	ExecParallel ExecutionMode = iota
	// ExecSequential runs every batch one call at a time in the model's
	// order.
	ExecSequential
)

// Config describes an agent. The zero value is not usable: Model is
// required.
type Config struct {
	// Name is how the agent names itself when composed: the tool name in
	// tools/agent, the server name in front/mcp, the agent card in
	// front/a2a.
	Name string
	// Description is one paragraph about the agent, used the same way.
	Description string

	// Model streams responses. Required.
	//
	// The request carries every item the filter keeps, an item under a
	// provider's slug such as anthropic.redacted_thinking included, for
	// whichever model is configured: leaving out another provider's is
	// the adapter's (openresponses docs/extensions.md section 1.6). The
	// provider adapters do so, by the issuer each record is stamped
	// with. An openresponses.ClientAdapter forwards every item unless it
	// was built with openresponses.WithIssuer (and
	// WithAcceptedIssuers), so a host whose model is a provider's own
	// Open Responses API, OpenAI's or a router's, builds it with
	// WithIssuer naming it, or a conversation that moves to it from
	// Claude or Gemini is refused (#285).
	Model Model
	// ModelName is the model field of every request.
	ModelName string
	// Instructions is the instructions field of every request.
	Instructions string

	// Tools the model may call. The loop reads it at the start of each
	// turn.
	Tools []agenttool.Tool
	// ToolProvider, when set, supplies the tools for each turn in place
	// of Tools, so a source whose tool list changes, such as a remote
	// MCP server, is picked up on the next turn. It is called once per
	// turn, before the model call, and the same list serves the turn's
	// tool batch, so a call resolves against the tools the model was
	// offered. It is called as well wherever else the tools are
	// resolved: for the batch a resume approved, for each approval a
	// resume holds to the replay rule, and by [Config.BaseRequest].
	//
	// A provider that returns a snapshot offers a change one turn late
	// when the change is still in flight as the turn starts: a tool
	// whose result announces a new tool returns before the refresh that
	// fetches it has completed. A provider that must offer the change
	// on the very next call waits for it here, bounded by ctx, as
	// mcpclient's Await does:
	//
	//	cfg.ToolProvider = func(ctx context.Context) []agenttool.Tool {
	//		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	//		defer cancel()
	//		_ = remote.Await(ctx)
	//		return remote.Tools()
	//	}
	//
	// The loop never closes what a provider returns: io.Closer on a
	// tool is the host's, and a provider is called at least once per
	// turn. A provider that builds tools owning anything, a pty, a
	// container client or a pool, is responsible for releasing them,
	// and should build them once per session and return the same values
	// on every call rather than a new set each time, closing them when
	// the session ends:
	//
	//	var built []agenttool.Tool
	//	cfg.ToolProvider = func(ctx context.Context) []agenttool.Tool {
	//		if built == nil {
	//			built = tools.Builtins(ws)
	//		}
	//		return built
	//	}
	//	// … and when the session ends:
	//	_ = agenttool.Set(built).Close()
	ToolProvider func(ctx context.Context) []agenttool.Tool

	// Reasoning is the reasoning field of every request: effort and
	// summary. The zero value leaves the request's own.
	Reasoning openresponses.ReasoningConfig
	// Text is the text field of every request: output format and
	// verbosity. The zero value leaves the request's own.
	Text openresponses.TextConfig

	// Request is the base of every request the loop sends: tool_choice,
	// parallel_tool_calls, max_output_tokens, temperature, truncation,
	// include, safety_identifier, prompt_cache_key, service_tier and
	// every other member are copied from it. The loop owns input, tools,
	// store, stream and previous_response_id, and ModelName,
	// Instructions, Reasoning and Text take precedence over the same
	// members here when set. The loop adds nothing else: the run and
	// turn IDs are on every event, not on the request, so the settings
	// the model sees change only when this config does.
	Request openresponses.Request

	// BeforeTurn runs at the start of each turn, before the request is
	// built, and returns items the loop appends to the transcript with
	// their item events, as it appends a queued message: the time, a
	// reminder due, the state of the environment, whatever the model
	// needs this turn. The items are then facts about the transcript, so
	// a recorded session rebuilds the request they were part of, which
	// injection through Transform cannot give. nil or no items appends
	// nothing. A guard on the request itself belongs in BeforeModelCall.
	// An error wrapping [ErrGuard] is how a policy, a cost limit or a
	// deadline, stops the run before the turn's model call: the run ends
	// with ReasonStopped, StopGuard and the error on RunEnd.Err, and the
	// turn has no turn_start. Any other error ends it with ReasonError.
	//
	// It is one field and several layers want it. Assigning it twice
	// keeps the second assignment and loses the first with no error and
	// no sign, so a product with more than one layer joins them with
	// [ChainBeforeTurn], which appends what each returns in order.
	BeforeTurn func(context.Context, TurnStartInfo) (openresponses.Items, error)

	// BeforeModelCall runs on the fully built request of each turn, just
	// before it is sent and before turn_start reports it. It may change
	// anything. A change to Input that the session format's omit can
	// describe, items left out in order, outputs or images sent as a
	// placeholder, is written as one by a session recorder and the call
	// keeps its request hash, an item edited in place included; any other
	// change to Input costs the call its hash. A change to a setting is
	// recorded as a config delta. A hook that
	// refuses the call ends the run with ReasonError after a
	// [ModelBlocked] event carrying the request as built; an error that
	// wraps [ErrGuard] is a policy stopping the run before the call,
	// which raises the same ModelBlocked and ends the run with
	// ReasonStopped and StopGuard. A guard that
	// calls a model is on the critical path of every first token, since
	// the request is not final until the hook returns.
	//
	// This is the most contested field in the package: a memory that
	// re-renders its block into the instructions and a guard that
	// inspects what is about to be sent both want it, and assigning it
	// twice keeps the second assignment silently. Join them with
	// [ChainBeforeModelCall], in the order they must run: a hook that
	// edits the request before one that inspects it.
	BeforeModelCall func(context.Context, *openresponses.Request) error

	// PresentRequest runs last on each request the loop builds, after
	// BeforeModelCall, the quarantine and the loop's own offers for late
	// outputs ([Config.FrameLateResult]), and again on a request the loop
	// revises or builds anew for a retry or a fold, so the request it
	// sees is the one the model call will send. It lets a session
	// recorder hand back what the adapter sent in place of items on
	// earlier requests ([openresponses.WithPresentations]), so an item
	// presented once is sent the same way on every later request: it
	// reads req.Input, whose positions the presentations name, and sets
	// request members. It MUST NOT change Input, and cannot fail the
	// call. agentturn/session's Recorder.PresentRequest is the one a host
	// that records sets. Join more than one with [ChainPresentRequest].
	PresentRequest func(context.Context, *openresponses.Request)

	// OutputGuard runs on each assistant message as the stream completes
	// it, after output_item.done and before the message is appended to
	// the transcript and delivered as item_end, and may replace it with
	// another message, a placeholder for one that must not reach the
	// user, the transcript or the record. nil keeps the message. The
	// deltas of the original have already been delivered as item_update,
	// so a front that must not show withheld text renders on item_end.
	// Function calls, reasoning and every other output item never reach
	// it, so a replay still has what it needs. A message the model
	// speaks before a function call reaches it too, with nothing yet
	// saying a call follows; see [OutputInfo]. An error wrapping
	// [ErrGuard] withholds the message and ends the run as a policy
	// stop: the message is not appended and has no item_end, the loop
	// reads the rest of the response for its usage and raises a
	// [ResponseEnd] with Withheld set, and the run ends with
	// ReasonStopped, StopGuard, RunEnd.Withheld and the error on
	// RunEnd.Err. A function call the same response added to the
	// transcript before the message, which the loop does once a
	// message or a call of the response has opened with
	// output_item.added, is never dispatched, and
	// the loop appends an output with the fixed text
	// [WithheldCallOutput] for it before the run ends, so the
	// transcript holds no call without an output and the next prompt
	// goes ahead. On a stream that sends output_item.done alone, the
	// calls before the message are still held and are dropped with
	// it. The guard's error is never that output's
	// text. Any other error fails the run with ReasonError. A guard that keeps
	// or replaces the message and then wants the run to end returns an
	// error wrapping [ErrGuard] from ShouldStopAfterTurn, which sees the
	// turn with TurnInfo.Final set.
	// Several guards are joined with [ChainOutputGuard], each seeing
	// what the one before it left.
	OutputGuard func(context.Context, OutputInfo) (*openresponses.Message, error)

	// Retry is the policy for transient model failures. The zero value
	// retries nothing; see [Retry].
	Retry Retry

	// ToolExecution selects parallel (default) or sequential batches.
	ToolExecution ExecutionMode
	// MaxParallelTools bounds a parallel batch; zero means
	// agenttool.DefaultMaxParallel.
	MaxParallelTools int
	// Tasks, when set, is the agent's consent to tasks (agenttool RFC
	// 0002): the agent puts an agenttool.Tasks on each call's context,
	// so a tool that uses agenttool.RunAsTask answers at once and goes
	// on as a task. The call's output is that immediate result; the
	// agent waits on the task, off the run, delivers its end as the call's
	// late result, an input naming the call, as [Agent.Accept] delivers
	// ([InputDeliver]), and writes its ended record: at once, or, for a
	// task of another owner whose tool resumes tasks, once the late result
	// is on the record, when every subscriber has taken its [Queued] report
	// or [Config.RedeliverLate] has returned. A result that never gets
	// there, dropped or refused, leaves the task open on the record, to be
	// found again by a resume. The late result is the call's late
	// output ([LateOutput]), a function_call_output naming the call
	// whose output is what the task returned, unframed, marked late
	// ([openresponses.MarkLate]) with how the task ended. The call's own
	// output, in its turn, is marked interim ([openresponses.MarkInterim])
	// with the task. A late output joins the run in flight, or starts
	// one when the agent is idle. What the model reads in the late
	// output's place, for a provider that takes one output per call, is
	// the frame ([FrameLateResult]), offered with each request that
	// carries the item ([openresponses.WithOffers]).
	// [Agent.Tasks] lists the tasks still running, [Agent.CloseTasks]
	// ends them, and [Agent.ResumeTask] finds one again after a
	// restart. A nested call is given no Tasks, since its result goes to
	// the tool that made it, and the low-level [Run], which has nowhere
	// to deliver a late result, gives none whatever this says. A task a
	// call hands back without the consent is cancelled.
	//
	// Experimental: it follows the RFC's draft and changes with it.
	Tasks bool
	// KeepTasksOnAbort keeps the tasks of an aborted run running. By
	// default an abort, a call to [Agent.Abort] or the run's context
	// cancelled while the run is going, cancels the tasks the run's
	// calls handed back, with the reason [CancelReasonAborted]: a person
	// who stops a run means what it set going too. Their ends are queued
	// for the next run and start none, which would undo the abort. The
	// RFC lets a harness keep them where the user asked for that, and
	// the host then says so. The run's context cancelled after the run
	// ended, a host tearing down, is no abort.
	//
	// Experimental: agenttool RFC 0002, The harness's part, step 5.
	KeepTasksOnAbort bool
	// AskTaskQuestions, when set with [Config.Tasks], has the agent ask
	// what a held task waits on: a task that implements
	// agenttool.TaskAnswerer and lists agenttool.TaskState.Questions
	// after its call returned. A task of the agent's own lists none: its
	// work asks the elicitor of its call directly.
	//
	// These are the host's questions, a remote server's task's and a
	// permission another agent's task asks: the model is never told of
	// them and answers none.
	//
	// Who is asked: [Config.ToolElicitor] when set; otherwise the
	// elicitor of the run that made the call, which may end with that run
	// or its request, after which nobody is asked. A host that wants a
	// held task's questions answered sets ToolElicitor, which is also the
	// only way after a resume. The call is on the elicitor's context for
	// agenttool.CallFrom, so a session recorder's elicitor files the
	// question under it, and [TaskQuestionFrom] tells the elicitor the
	// question is a task's.
	//
	// A task's questions are asked one at a time in the order of their
	// keys, and each key once. A key the task stops listing is forgotten,
	// so one listed again is a new question; a task's State must
	// therefore not go back to listing an answered key from an older
	// read, or the key is asked again. An answer, an accept, a decline or
	// a cancel, goes to the task's Answer. An elicitor's error is no
	// answer: it means nobody is there, and the question waits, so a host
	// must not turn "nobody there" into a cancel. A question that asks
	// for a permission ([PermissionTask]) has the call on the elicitor's
	// context ([AskedCallFrom]). The question is asked
	// again after 2 seconds and then twice as long each time to a minute.
	// After five failures in a row for a task it is asked again only once
	// the task's status or questions change, once more every ten minutes,
	// or when the host calls [Agent.RetryTaskQuestions], which it does
	// when somebody who can answer arrives; [Config.OnWatchError] is told
	// of the stop. An answer the task refuses is sent again three times,
	// then given up and told to it too. The open question's context is
	// cancelled when the task no longer lists the question, which is then
	// not answered. What the user says with an answer
	// ([agenttool.Answer.Note]) is held until the task has taken the
	// answer and follows the task's late result, as a note said under the
	// call; where the task never took an answer the model is told that
	// instead. That is a task's request for information, an MCP server's;
	// a note on a permission goes with the approval itself, and an answer
	// an [AnswerDropper] drops is told to [Config.OnWatchError] alone. A task with no late result, one no longer followed or
	// ended by [Agent.CloseTasks], takes its notes with it.
	//
	// A task's asking ends only when the task ends, when it is cancelled
	// or when the agent's tasks are closed, so a host that sets this must
	// call [Agent.CloseTasks]. With no elicitor nothing is asked. Unset,
	// the questions are left to the host, through [Agent.Tasks].
	//
	// Experimental: agenttool RFC 0002.
	AskTaskQuestions bool
	// TaskQuestionPoll is how often a task that does not implement
	// agenttool.TaskNotifier is read for questions under
	// [Config.AskTaskQuestions]. Zero means one second.
	//
	// Experimental: agenttool RFC 0002.
	TaskQuestionPoll time.Duration
	// FrameLateResult, when set, makes the frame of a late output: the
	// item offered to the adapter in the late output's place
	// ([openresponses.WithOffers]), which an adapter whose provider takes
	// no second output for a call sends instead of it, from the
	// [LateResult] with Item nil. [LateResultItem] is the default, which
	// the hook may wrap. The late output itself is delivered as it is
	// ([LateOutput]), under the call's callee trigger, untrusted with the
	// call's own flow labels, whatever the hook says (agenttool RFC
	// 0002, Part III).
	//
	// The loop builds the frame each time it builds a request that
	// carries the late output, from the transcript, so the hook is
	// called again for it on every such request, and must return the same
	// item for the same LateResult: a provider's cache of the prefix
	// holds only if it does. The LateResult is made from the item and the
	// transcript; its doc says which members the agent keeps in memory
	// and leaves zero after a resume. Provenance and other marks on the
	// returned item are dropped, since an offer is a plain item. An error
	// or a nil item offers the default.
	//
	// Experimental: agenttool RFC 0002, Part III.
	FrameLateResult func(LateResult) (openresponses.Item, error)
	// RedeliverLate, when set, is what queues a late result for the next
	// run without starting one, an aborted run's task's or a task a
	// resume found lost, in place of [Agent.Redeliver]: a host that
	// records the session writes the input before the agent holds it,
	// as the RFC requires of a delivery. agentturn/session's
	// Recorder.Redeliver is one. The agent takes a nil error to mean the
	// input is written, and then writes the ended record of a task whose
	// tool resumes tasks; an error leaves that task open on the record.
	//
	// Experimental: agenttool RFC 0002, Part III, The record.
	RedeliverLate func(ctx context.Context, a *Agent, items ...openresponses.Item) error
	// Consent, when set, decides each call's consent for the events of
	// the tasks it starts to start runs (agenttool RFC 0002, Part III,
	// Who may start runs): the agent calls it once the call is allowed
	// and before its tool runs, with the call's context and a
	// [ConsentCall], and keeps the answer itself. The hook decides from
	// the policy's verdict on the call: agenttool.ConsentPerson for a
	// call a person approved, which ConsentCall.Approved alone says,
	// agenttool.ConsentRule for one a rule of the user's own allowed,
	// and "" for none: a project's rule, a default, a permission mode
	// that allows every call. An answer agenttool.ValidConsent refuses
	// is none.
	//
	// The consent is the harness's to say, never a tool's: the recorder
	// the agent installs over [Config.ToolRecorder] stamps it on every
	// started agenttool.Background record filed for the call, replacing
	// whatever the tool wrote, and the call's tasks' inboxes open with
	// it. A call's own inbox never starts a run, whatever its consent.
	// With no ToolRecorder no record carries a consent, so the hook is
	// not called and every call has none; without the hook every call
	// has none.
	//
	// Experimental: agenttool RFC 0002.
	Consent func(ctx context.Context, c ConsentCall) string
	// Events, when set, puts an event inbox on every call's context
	// (agenttool.ContextWithEvents), bound to the call's tool and the
	// call, and one bound to the task as well on the work of each task
	// the call starts, so a tool can say that something happened without
	// a call waiting for it (agenttool RFC 0002, Part II, Emitting from
	// a tool). The agent stamps each event's origin, deduplicates by
	// event ID and bounds what waits per producer ([EventBound]), and
	// delivers each event as untrusted input under a trigger of kind
	// [TriggerToolEvent]: an item of type agenttool:event holding the
	// occurrence whole, and, where events were dropped or lost, an
	// agenttool:event_gap item before it. What the model is sent in their
	// place is their frame, [Config.FrameEvent], offered with each
	// request that carries them. An event never
	// steers: it joins a run in flight as a follow-up, and with no run
	// going it waits for the next run's first turn, or starts that run
	// itself when the producer's consent is not empty ([Config.Consent]).
	// A call's inbox ends with the call, unless the call hands back a
	// task of another owner (a remote server's, which emits further
	// results after the call returned): the inbox then goes on as the
	// task's, bound to its ID, with the consent the call's records
	// carry, so such an event may start a run as a local task's does, and
	// ends when the task is forgotten. Events emitted before the call
	// returned stay the call's.
	// A nested call ([Invoke]) and the low-level [Run] get no inbox.
	// [Agent.Watch] runs watched sources whether or not it is set.
	//
	// Experimental: agenttool RFC 0002.
	Events bool
	// EventDataBytes is the most bytes of an event's data the agent takes
	// ([EventDataBytesDefault], 256 KiB, when zero; none when negative):
	// an event with more is refused with an [*EventTooLargeError], which
	// names the size and the bound, and nothing is queued or recorded for
	// it, so the emitter learns and may send less. A watched source's
	// event is refused the same, told to [Config.OnWatchError] and said to
	// the model as a gap, since the source would send it again. It is the
	// size the record holds; what the model reads is cut by the event's
	// frame at [EventPayloadBytes], and the count of events by
	// [EventBound].
	//
	// Experimental: agenttool RFC 0002, Part II.
	EventDataBytes int
	// FrameEvent, when set, makes the frame of an event, or of a note
	// that events were lost: the item offered to the adapter in the place
	// of the event item or the event gap item
	// ([openresponses.WithOffers]), from the [DeliveredEvent]. The event
	// is delivered whole as agenttool's event item, under the event's
	// trigger and untrusted, whatever the hook says; the hook shapes
	// what the model reads of it, and its payload cut. [EventItem] is the
	// default frame, which the hook may wrap. The hook is called each time
	// a request carrying the item is built, from the item and from where
	// the agent knows it came from ([Agent.EventOrigin]; zero for an item
	// whose source no record gave it), and must return the same
	// item for the same event, or a provider's cache of the prefix does
	// not hold. A note's DeliveredEvent has no Event and its text as Note.
	// Marks on the returned item are dropped, since an offer is a plain
	// item. An error or a nil item offers the default.
	//
	// Experimental: agenttool RFC 0002, Part II.
	FrameEvent func(DeliveredEvent) (openresponses.Item, error)
	// ToolRecorder, when set, is agenttool.Executor.Recorder for every
	// batch: installed on each call's context, and on [RunContext] for
	// the work a call leaves running, so a tool that writes a record
	// with agenttool.WriteRecord, while it runs or from a job it
	// started, reaches the host without the host threading a context
	// through Prompt. A session
	// recorder offers one as session.Recorder.RecordFunc. nil leaves a
	// recorder already on the run's context in place and installs
	// nothing else, so under nil a tool's WriteRecord is a no-op.
	ToolRecorder agenttool.RecordFunc
	// OnWatchError, when set, is given an error of a watched source
	// ([Agent.Watch]) that no call returns: the ended record of a watch
	// that ended on its own, or whose Unwatch or CloseEvents stopped
	// waiting, failing to write, and a cursor failing to save. id is the
	// source's. It is also told of a task's question the agent gave up
	// answering ([Config.AskTaskQuestions]), with the task's id, and of
	// a task found again after it was cancelled that did not take the
	// cancel ([Agent.ResumeTask]).
	//
	// Experimental: agenttool RFC 0002.
	OnWatchError func(id string, err error)
	// ToolElicitor, when set, is installed on the context of every tool
	// call with agenttool.ContextWithElicitor, so a question a tool asks
	// the user mid-call, an MCP server's elicitation through mcpclient
	// among them, reaches the host with the call on its context. A
	// session recorder wraps one with session.Recorder.Elicitor so the
	// question and the answer are written under the call. The loop asks
	// it too, with [Ask], about a nested call the hook defers, with the
	// call on its context for [AskedCallFrom]. What the user says with
	// an answer to a tool's own question ([agenttool.Answer.Note])
	// reaches the model too, whatever the tool does with it: as "The
	// user said: <note>", a developer message after the outputs of the
	// batch the asking call belongs to, as a decision's Note does.
	// nil leaves an
	// elicitor already on the run's context in place, and a tool with
	// none asks nobody: an agent run from inside a tool served by
	// agenttool's mcpserver, whose call context carries the elicitor
	// that asks the MCP client, then puts its tools' questions to that
	// client.
	ToolElicitor agenttool.Elicitor
	// MaxTurns stops a run after this many turns with ReasonStopped and
	// StopMaxTurns when its last turn called tools or anything is
	// queued, which stays queued for the next run; a last turn that
	// called none with nothing queued ends the run done. Zero means no
	// limit.
	MaxTurns int

	// Filter drops app-only items before each model call and returns
	// the conversation the model sees. nil means [DefaultFilter]. A
	// filter of the host's own must keep the items of type
	// agenttool:event and agenttool:event_gap, which [VisibleFilter] and
	// [DefaultFilter] keep: one that drops them keeps every event from the
	// model, which never reads one, and the session recorder writes them
	// as app-only entries, outside the context the path builds.
	Filter func(Transcript) Transcript
	// Transform runs before each model call on the whole transcript and
	// may return a shorter or otherwise edited one for that call only:
	// prune, compact, inject context. It receives a copy of the slice
	// and must not mutate the items. The working transcript is not
	// replaced. A one-shot change to the history, as when another agent
	// takes over the conversation and should see less of it, belongs in
	// [Agent.SetTranscript] between runs: a transform that drops items
	// does so on every call, the receiver's own tool outputs included.
	// Its context carries the settings the request will carry
	// ([RequestFromContext]) and the person's own messages among the
	// transcript ([PersonMessagesFromContext]), which a transform that
	// folds keeps verbatim (#298).
	Transform func(context.Context, Transcript) (Transcript, error)

	// BeforeToolCall runs once per call, in the model's order, before any
	// call of the batch executes. A nil decision allows the call.
	// Several policies are joined with [ChainBeforeToolCall], which
	// folds their decisions deny over ask over allow; assigning the
	// field twice keeps only the second policy.
	//
	// One call at a time reaches it, a nested call made with [Invoke]
	// from a tool's own goroutine included, so a policy may keep state
	// without a lock of its own. Calling Invoke from inside the hook
	// waits for the hook to return, which it cannot do.
	BeforeToolCall func(context.Context, ToolCallInfo) (*ToolDecision, error)
	// BeforeRelease runs before calls that waited on an answer are let
	// run, with the answers as given, and returns the answers to go on
	// with, so what BeforeToolCall decides by may have changed while the
	// calls waited and what holds now applies. nil runs an approved call
	// as it was decided. It decides all the answers at once: a call of a
	// Sequential batch runs as decided before the ones ahead of it ran.
	//
	// [Agent.Resume] calls it with end the calls the agent has pending,
	// each with its tool, under the ID of the run that left them, empty
	// for calls the agent was seeded with. An answer it changes to an
	// output is what the model reads, and that call does not run.
	//
	// The answers may lack one for a call held beside another
	// ([ToolDecision.Held]): a front, and an agent's tool, leaves those to
	// the hook, so one given to an agent that either resumes must answer
	// every held call. A call it returns no answer for fails the Resume with
	// [ErrNotPending], and nothing runs. settled, when not nil, is called
	// once the resumed run is over, with its end, or nil when it did not
	// start. An error is Resume's, under [ErrNotReleased], and leaves the
	// calls pending.
	//
	// [Ask] calls it for a call of the run that was accepted when asked,
	// with end that call alone, its Arguments those asked about, under the
	// running run's ID; settled is not called, since the run goes on. An
	// error refuses the call, and the model does not read its text, so a hook
	// logs what its host should see. It is then one of the hooks one goroutine at
	// a time reaches, as BeforeToolCall is; a Resume calls it while no run
	// goes.
	BeforeRelease func(ctx context.Context, end *RunEnd, answers []Answer) (released []Answer, settled func(next *RunEnd), err error)
	// AfterToolCall runs when a call completes and may replace its
	// result. A nil override keeps the result. An override replaces the
	// result before tool_end is delivered and before the output is
	// appended, so no subscriber and no recorder sees what the tool
	// returned: bytes cut here exist nowhere afterwards. A cap on tool
	// output therefore belongs in the tool, the only place the whole
	// output exists, which can cut the middle so both ends survive and
	// leave the full bytes where the model can read them, naming that
	// place in the text it returns; a Transform, which shapes one call
	// and never replaces the transcript, is the other placement that
	// keeps the record whole. This hook is for a policy on the result
	// the model sees, not for saving space. One result at a time
	// reaches it, whichever goroutine finished the call, as for
	// BeforeToolCall.
	//
	// The next call of the call's chain, every later call of a serial
	// batch or the next call naming the same agenttool.Resource, is not
	// dispatched until the hook has returned, so state the hook changes
	// or captures, a checkpoint or a recorded move of the workspace,
	// falls between the two. A call in another chain may run alongside
	// it.
	//
	// Two layers that each want this field are joined with
	// [ChainAfterToolCall], which runs them in the order given, each
	// seeing the result as the ones before it left it.
	AfterToolCall func(context.Context, ToolResultInfo) (*ToolOverride, error)
	// ShouldStopAfterTurn ends the run after a turn even when the model
	// requested tools: true ends it with ReasonStopped and StopHook. An
	// error wrapping [ErrGuard] ends it with ReasonStopped, StopGuard
	// and the error on RunEnd.Err, so a policy that stops a run is told
	// apart from a failure; any other error ends it with ReasonError.
	//
	// A guard chain and a token budget both want this field. Join them
	// with [ChainShouldStopAfterTurn], which stops at the first hook
	// that stops the run, so the error on RunEnd.Err is that hook's and
	// says which one fired.
	ShouldStopAfterTurn func(context.Context, TurnInfo) (bool, error)

	// RequestExtra is passed through as Request.Extra on every call.
	RequestExtra map[string]any
}

// Retry says when a failed model call is attempted again. A retry
// happens inside the turn: the same request is sent again after a
// delay, a [ModelRetry] event tells subscribers, and the turn_start
// and response_end of the turn are delivered once.
//
// Only an attempt that has not committed is retried. An attempt
// commits when the model begins its answer, which is a message or a
// function call item opening, or when the server answers with a failed
// response; after that a failure is final, because the transcript or a
// recorder may already hold part of the answer. An error event the
// server sends before the answer opens is a failed attempt like a cut
// stream, and is retried as one. An item the model
// completed before that point, the reasoning summary a reasoning model
// writes before its first token, is held rather than appended: it
// reaches subscribers as item_start and item_update, so a front renders
// thinking live, and it is appended with its item_end when the answer
// begins or when the response arrives. Only an attempt that ends
// without its response, a transport failure, a cut stream or a failed
// response, drops what it held. A 503 between the reasoning summary
// and the first token is therefore retried and leaves nothing in the
// transcript or the record, where before it was final and left a
// transcript ending in a reasoning item that no server accepts as
// input before a user message. Abort cuts a delay short.
type Retry struct {
	// MaxAttempts is the number of attempts per turn, the first
	// included. Zero or one means no retry.
	MaxAttempts int
	// Backoff returns how long to wait before the next attempt, given
	// the number of the attempt that failed and its error. nil means
	// [DefaultBackoff].
	Backoff func(attempt int, err error) time.Duration
	// Retryable reports whether err is worth another attempt. nil means
	// [DefaultRetryable].
	Retryable func(error) bool
	// Revise, when set, may change the request the next attempt sends:
	// another model, a lower effort, a smaller max_output_tokens. It is
	// called after the attempt numbered attempt failed with err, with a
	// copy of the request that failed; it may edit that copy in place
	// and return nil, or return a request of its own. The copy shares
	// the slices and maps of the original, so a hook that changes the
	// input or the tools builds a new one rather than appending to
	// what it was given.
	//
	// The revised request is on the [ModelRetry] event, and a session
	// recorder takes its settings, so a fallback to another model is a
	// config delta on the path and the record names the model that
	// answered rather than the one that did not, and writes a record of
	// every attempt that failed. A fallback chain
	// written as a Streamer under the loop still works and still says
	// nothing.
	Revise func(attempt int, req *openresponses.Request, err error) *openresponses.Request
}

func (r Retry) retryable(err error) bool {
	if r.Retryable != nil {
		return r.Retryable(err)
	}
	return DefaultRetryable(err)
}

func (r Retry) backoff(attempt int, err error) time.Duration {
	if r.Backoff != nil {
		return r.Backoff(attempt, err)
	}
	return DefaultBackoff(attempt, err)
}

// DefaultRetryable is the [Retry.Retryable] used when none is set: an
// openresponses error with status 408, 409, 429 or 5xx, a stream that
// ended before its terminal event, and transport failures (net.Error,
// an unexpected EOF, a reset or refused connection). Everything else,
// a 4xx in particular, is final. An openresponses error is judged by
// its code before its status: one whose code is insufficient_quota, an
// account or key that cannot pay for the request, is final whatever
// status it came with, OpenAI's 429 included, since no retry can fix
// it (RFC 0001, Retry; #308).
func DefaultRetryable(err error) bool {
	var oe *openresponses.Error
	if errors.As(err, &oe) {
		if openresponses.IsInsufficientQuota(err) {
			return false
		}
		switch status := oe.HTTPStatus(); {
		case status == 408, status == 409, status == 429, status >= 500:
			return true
		}
		return false
	}
	if errors.Is(err, openresponses.ErrTruncatedStream) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne)
}

// DefaultBackoff is the [Retry.Backoff] used when none is set: the
// Retry-After header of an openresponses error when it names a number
// of seconds, otherwise 500ms doubled per retry and capped at 30s,
// without jitter.
func DefaultBackoff(attempt int, err error) time.Duration {
	var oe *openresponses.Error
	if errors.As(err, &oe) {
		if secs, perr := strconv.Atoi(strings.TrimSpace(oe.Headers.Get("Retry-After"))); perr == nil && secs >= 0 {
			return time.Duration(secs) * time.Second
		}
	}
	d := 500 * time.Millisecond
	for i := 1; i < attempt && d < 30*time.Second; i++ {
		d *= 2
	}
	return min(d, 30*time.Second)
}

// ToolCallInfo describes a call before it runs.
type ToolCallInfo struct {
	RunID string
	Turn  int
	// Call is the function_call item as the model produced it.
	Call *openresponses.FunctionCall
	// Tool is the tool that will run, or nil when no tool has that
	// name; the call then fails with an error output unless the hook
	// blocks it first.
	Tool agenttool.Tool
	// Args are the arguments as raw JSON.
	Args json.RawMessage
	// Batch is every call of the turn in the model's order and Index is
	// this call's position in it. BeforeToolCall runs for each call of
	// the batch, in order, before any call executes, so a hook that
	// defers one call can defer the rest of the batch and hold all of
	// it for the answer.
	Batch []*openresponses.FunctionCall
	Index int
	// Parent is the ID of the call whose tool made this one with
	// [Invoke], as ToolStart.Parent is, and empty for a call the model
	// made. A nested call the hook defers is answered inline, by the
	// elicitor on the invoking tool's context or with a refusal, and
	// never becomes pending: a hook that remembers the calls it defers
	// for a resume keeps nothing for one with a Parent.
	Parent string
}

// ToolAction is what BeforeToolCall decides for a call.
type ToolAction int

const (
	// Allow runs the call. It is the zero value, so a decision that only
	// rewrites Args or sets Terminate allows the call.
	Allow ToolAction = iota
	// Block refuses the call. The model sees ToolDecision.Reason as the
	// error output.
	Block
	// Defer hands the call to the caller instead of running it: the
	// other calls of the batch proceed, no output is appended for this
	// one, and the run ends with ReasonInputRequired listing it. The
	// caller appends the output later and continues.
	Defer
)

// ToolDecision is a hook's verdict on a call.
type ToolDecision struct {
	// Action allows, blocks or defers the call.
	Action ToolAction
	// Reason is the message the model sees when Action is Block, and
	// the reason a session recorder writes on the decision whatever the
	// action: which rule raised the prompt for a Defer, which one
	// refused the call for a Block. The model never sees the reason of
	// a deferred call; it is for the record and for the front that asks
	// the user.
	Reason string
	// Terminate hints the loop to stop after the batch, as a tool result
	// would. It composes with Allow and Block.
	Terminate bool
	// Args, when non-nil, replaces the arguments the tool receives.
	Args json.RawMessage
	// By names who decided, for the record: the session format knows
	// "human" for a person the hook waited on, "policy" for a rule it
	// evaluated on its own and "agent" for another model. Empty is read
	// as policy for a decision about a call nothing was holding, and as
	// nobody for the approval of a held call, where [Answer.By] is what
	// says who answered. The loop does not use it.
	By string
	// Note is the decider's own text for the model, never a person's: it
	// is appended as a developer message after every output of the
	// batch the call belongs to, so the model reads the result and the
	// note together, in that order, in the same turn. A nested call's
	// note follows the batch of the call that made it; a batch with a
	// deferred call keeps its notes until the run that answers that
	// call has appended its output. It applies to an allowed call, and
	// to a call the decision deferred once an approval through
	// [Agent.Resume] releases it, when the loop says it once, after the
	// released batch's outputs; it travels on [PendingCall.Decision]
	// until then. A blocked call carries its Reason. A call that never
	// reached its tool keeps its note until it runs or is refused, and
	// the same note given again, by the next decision on the call, is
	// said once.
	Note string
	// Held, on a Defer, says the call is deferred only because another
	// call of its batch waits on someone: nobody is asked about it, and
	// whoever answers the batch decides it. A policy engine that holds
	// the calls it would allow beside one it asks about sets it, so a
	// front that has only the run's end ([PendingCall.Decision]) asks
	// about the other call alone. The loop does nothing else with it.
	// Whoever answers the batch releases a held call, whether the asked
	// call was accepted or plainly declined, and refuses it only when
	// an answer ends the turn.
	Held bool
	// Subject is the part of the call the decision is about, when the
	// hook decided on a part rather than the whole: one command of a
	// compound shell line, say, as the tool's own splitter wrote it. A
	// front that asks about a deferred call shows it beside the Reason,
	// so the person asked knows which part the question is about. Empty
	// for a decision about the whole call. The loop does not use it.
	Subject string
	// DeclineText, on a Defer, is the text the asking model reads when
	// the person or rule asked about the call declines it, in place of
	// the loop's own "declined when asked: <reason>": the host's words
	// for the refusal, as it words the question. [Ask] uses it for a
	// nested call, a child's call under tools/agent's WithAskParent and
	// any other call it is handed, and still ends it with what the
	// answerer said, named for whoever said it. Empty keeps the loop's
	// text (#304).
	DeclineText string
}

// ToolResultInfo describes a completed call.
type ToolResultInfo struct {
	RunID  string
	Turn   int
	Call   *openresponses.FunctionCall
	Tool   agenttool.Tool
	Args   json.RawMessage
	Result agenttool.Result
	Err    error
}

// ToolOverride replaces the result of a call.
type ToolOverride struct {
	Result agenttool.Result
	Err    error
}

// TurnInfo describes a finished turn.
type TurnInfo struct {
	RunID    string
	Turn     int
	Response *openresponses.Response
	// ToolResults are the results of this turn's calls in the model's
	// order, empty when the model called no tools.
	ToolResults []agenttool.Result
	// Final is set when the model called no tools, so the response is
	// the run's answer unless a queued follow-up keeps it going.
	Final bool
	// Transcript is the working transcript after the turn. It is the
	// loop's live slice; do not mutate it or keep it past the hook.
	Transcript Transcript
}

// TurnStartInfo describes a turn about to start, for [Config.BeforeTurn].
type TurnStartInfo struct {
	RunID string
	Turn  int
	// Transcript is the working transcript as the turn starts. It is the
	// loop's live slice; do not mutate it or keep it past the hook.
	Transcript Transcript
	// Inputs are the items that joined the transcript for this turn, in
	// transcript order, each with how it arrived: the items appended
	// since the previous turn's response, or since the run started for
	// the first turn, which then also holds, first, the [InputContinued]
	// items the transcript already ended with when the run started. The
	// items this hook returns are not among them, since the hook has
	// not run yet; [TurnStart.Arrived] has them. A hook that must act
	// when a user's message arrives, or once on the turn that answers a
	// handoff, reads the mode here rather than inferring it from the
	// transcript's tail, which a steer followed by a delivered output,
	// or an output delivered as a message, gets wrong.
	Inputs []TurnInput
}

// InputMode says how an item among a turn's inputs arrived.
type InputMode string

const (
	// InputPrompt is an item the run was prompted with: [Agent.Prompt]'s
	// items, or [Run]'s prompts.
	InputPrompt InputMode = "prompt"
	// InputResume is an output or a note an [Agent.Resume] appended, or
	// one of the leading outputs a Prompt opened with for the pending
	// calls.
	InputResume InputMode = "resume"
	// InputSteer is an item drained from the steer queue: [Agent.Steer],
	// or [Agent.Queue] with [QueueSteer].
	InputSteer InputMode = "steer"
	// InputFollowUp is an item drained from the follow-up queue:
	// [Agent.FollowUp], or [Agent.Queue] with [QueueFollowUp].
	InputFollowUp InputMode = "follow_up"
	// InputDeliver is an item handed in with [Agent.Deliver], which
	// queues it as a steer; a hook tells the two apart here.
	InputDeliver InputMode = "deliver"
	// InputHook is an item [Config.BeforeTurn] appended.
	InputHook InputMode = "hook"
	// InputTool is a function_call_output the loop appended for a call
	// it ran, the previous batch's or a Resume's approved batch's, and
	// the note a decision attached after the batch's outputs.
	InputTool InputMode = "tool"
	// InputContinued is an item that was already in the transcript,
	// after its last model output, when the run started: what an
	// [Agent.Continue] answers, such as the outputs of the run before
	// it. Function call outputs, user and developer messages and
	// namespaced custom items count; anything the model produced ends
	// the tail.
	InputContinued InputMode = "continued"
)

// TurnInput is one item among a turn's inputs and how it arrived.
type TurnInput struct {
	Item openresponses.Item
	Mode InputMode
	// Trigger is the run's trigger for a prompt's item and the trigger
	// its Queued report carried for a steered, followed-up or delivered
	// item; zero otherwise. An item whose [Provenance] names a Source
	// arrives under that source instead, wherever it came in.
	Trigger Trigger
	// Provenance is the provenance the item was handed in with
	// ([WithProvenance]): the instruction layers a message was composed
	// from, what sent it and what its content holds. The item itself no
	// longer carries the mark, so this is where a hook learns that a
	// message is a template's or a skill's and not the person's words.
	// A copy; nil for an item handed in with none, and for one that was
	// already in the transcript ([InputContinued]).
	Provenance *Provenance
}

// OutputInfo describes an assistant message the stream has completed,
// for [Config.OutputGuard].
//
// Whether the message is the answer is not known when the guard runs:
// a model may speak before it calls a function, in the same response,
// and the calls it makes arrive after the message. The guard sees every
// assistant message as it completes and is not held until the response
// does, since that would hold every message behind the whole response.
// A guard that treats a message as final checks TurnInfo.Final in
// ShouldStopAfterTurn instead, where the turn is complete.
type OutputInfo struct {
	RunID      string
	Turn       int
	ResponseID string
	// Message is the message as the model produced it.
	Message *openresponses.Message
	// Output holds the items of the response that precede the message,
	// in the order they opened, which is output order on a stream that
	// gives each item an index of its own: a reasoning item, a message
	// the model spoke before this one. Do not mutate them.
	Output openresponses.Items
}

// DefaultFilter drops every item whose type carries a slug prefix such
// as "agentturn:note", which marks an app-only extension item, and nil
// items. It is the Filter when Config.Filter is nil.
func DefaultFilter(t Transcript) Transcript {
	return VisibleFilter()(t)
}

// VisibleFilter returns a filter like [DefaultFilter] that keeps the
// listed extension item types.
func VisibleFilter(visible ...string) func(Transcript) Transcript {
	// The items of events the agent delivers are the model's context: an
	// adapter is offered what it sends in their place.
	keep := map[string]bool{agenttool.EventItemType: true, agenttool.EventGapItemType: true}
	for _, v := range visible {
		keep[v] = true
	}
	return func(t Transcript) Transcript {
		out := make(Transcript, 0, len(t))
		for _, item := range t {
			if item == nil {
				continue
			}
			typ := item.ItemType()
			if strings.Contains(typ, ":") && !keep[typ] {
				continue
			}
			out = append(out, item)
		}
		return out
	}
}

// tools resolves the tool list for a turn.
func (c Config) tools(ctx context.Context) agenttool.Set {
	return agenttool.Set(c.ResolveTools(ctx))
}

// ResolveTools returns the tools of the moment: ToolProvider's answer
// when it is set, Tools otherwise. The loop consults it once per turn,
// before the model call, and for a resume's approvals and the batch it
// approves; a front that builds its own request uses it so the
// provider fallback lives in one place.
func (c Config) ResolveTools(ctx context.Context) []agenttool.Tool {
	if c.ToolProvider != nil {
		return c.ToolProvider(ctx)
	}
	return c.Tools
}

func (c Config) filter() func(Transcript) Transcript {
	if c.Filter != nil {
		return c.Filter
	}
	return DefaultFilter
}
