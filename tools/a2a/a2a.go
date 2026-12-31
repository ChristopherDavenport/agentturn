// Package a2a is the consume side of A2A for agentturn: a remote A2A
// agent as a agenttool.Tool, so any agent reachable over A2A can be a
// component of a loop. The serve side, a loop exposed as an A2A agent,
// is the front/a2a module; the two round-trip in memory.
//
// One call is one task: the tool sends the arguments as a user message,
// follows the task to a final state and returns its text. A task that ends
// its turn input-required on a question of the agent's own is not a
// failure: the call's result is the question, the remote task is left
// waiting, and the caller's next call of the conversation is the reply, on
// the same task ([WithWaitingExpiry] has the rule). [WithInputRequired]
// answers the question inside the call instead. A task left auth-required,
// or waiting on calls escalated to its caller or on outputs of the
// caller's tools, is a returned error saying so, and is given up. The task
// and context IDs travel in Result.Details; a host that wants to resume a
// task itself makes the callee a peer. [WithDetach] makes a call the
// background task: it returns once the task runs, and the task's end goes
// to a host function that delivers it to the parent.
//
// Where the harness takes tasks (agentturn's Config.Tasks, agenttool
// RFC 0002) the call mirrors a remote task that is held open. An agent
// served by front/a2a that has answered while work its calls started
// still runs keeps its task working and says so (front/a2a's MetaHeld);
// the call then returns with the agent's answer so far and hands the
// A2A task back as its own task, under the A2A task's ID. The harness
// waits for it: the remote task's end, with the agent's last answer, is
// the call's late result, and cancelling the call's task sends
// tasks/cancel, whatever the callee's relation. The tool finds such a
// task again by its ID after a restart (agenttool.TaskResumer),
// following it with tasks/get. The task is lost only when the agent
// answers that it does not have it. An agent that cannot be asked then has
// not lost it. A question the task asks after the call
// returned ends the call's task with the question as its result, as inside
// the call, and a permission it asks for is carried by the task under
// [WithTaskPermissions]. Each time the
// agent answers again while work it started still runs, front/a2a
// writes another held status, and the text that arrived since the last one, the hand-off
// before it, is emitted as an [ArtifactEvent] on the call's inbox
// (agenttool.EventsFrom), which agentturn keeps open for the task under
// Config.Events: the calling agent reads each answer at once, and an
// idle one is woken by it when the call's consent is not empty. The
// event's data is the report whole and structured (see [ArtifactEvent]):
// the agent, the A2A task and context, the state, the text and the
// artifacts that gained something, none of it cut: the frame the model
// reads cuts the payload, saying so. The task's final
// result is the answers since the last report, so none is in neither
// (the final message is not repeated when it ends that text), and a
// report the emit fails for stays in it. A call that is the work of a
// local task, with an inbox, which follows the remote task to its end
// (dax's background message), reports every held status, the first
// included. Following with tasks/get sees snapshots, so answers that
// arrived between two reads are one report, and a report may split an
// answer the agent was still writing. Without tasks, and under
// [WithBlocking], whose send cannot see the task's states, the call
// waits for the task's end as it does for any.
//
// A task that is followed in the background, such a call of a local
// task's or one found again, and has shown no held status, as any A2A
// agent's, is reported too: once its artifacts have gained something and
// then nothing for 10 seconds, or have been gaining for a minute. The
// final result of a call that has not handed its task back is still the
// whole answer, so what such a report told is in it again; a handed-back
// task's is what came since the last report, a timed one too. From the
// first held status on, the reports end at held statuses alone.
//
// What an agent served by front/a2a says to its caller on purpose while it
// works (its Tell) is no report: it is emitted at once as a [MessageEvent],
// in the call as after it.
//
// A stream that ends before the task it named is settled is not the task's
// end: the task is read with tasks/get at once, and then every
// [WithPollInterval]. Where the harness takes tasks and the task still
// runs, the call hands it back then, as it does a held one. A read that
// fails, one not answered within 30 seconds among them, is tried again,
// less often as reads go on failing: for a minute under a call that waits,
// an hour for a task followed in the background (handed back, or a local
// task's work), and not at all for a task the agent does not know. Then a
// call that waits fails and gives the task up, while a followed task ends
// lost (agenttool.ErrTaskLost) and is not cancelled.
//
// A completed task whose status message carries front/a2a's
// MetaIncomplete, an answer cut at the remote model's output limit,
// returns its text followed by a line saying so, as tools/agent marks a
// local child's. A task rejected with front/a2a's FilteredText, the
// remote model's provider refusing, fails the call with the refusal
// text the task's artifacts hold after it, so the parent's model reads
// why. A completed task with no text and no files whose status message
// carries front/a2a's MetaStopped, a run that stopped at its turn limit
// before the agent answered, fails the call with a [NoAnswerError], in
// the words tools/agent has for a local child that stops so, followed
// by what the agent had got to when the status says (MetaStopped's
// "partial", which marks a task with no answer even with text); from a
// server that does not say, a stopped task with text is an answer as
// any other.
//
// A task left input-required on calls the remote agent's policy
// escalated to its caller (front/a2a's WithEscalation), which nobody on
// this side answered, reads as those calls: the [InputRequiredError]
// names the agent and each call it was asked about, with its
// arguments, as tools/agent names a local child's pending calls, and
// not the calls the remote holds beside them. Every other
// input-required task reads as the agent's question.
//
// The call records the callee it reaches as soon as it knows it, with
// agenttool.WriteRecord: a [Callee] naming the URL it called, the task
// and its context. The task is the call's own work, and the record names
// it a subsession; with [WithoutCancelOnAbort] it is a peer's, which
// outlives the call. When a call ends, no one asks anything more of the
// tasks it leaves unfinished, so it cancels each: the one it ends on,
// if that has not ended, and any the remote agent moved off in reply to
// an answer. A cancel is sent and not waited on, and recorded as
// [CancelSent].
//
//	card, _ := agentcard.DefaultResolver.Resolve(ctx, url)
//	client, _ := a2aclient.NewFromCard(ctx, card)
//	cfg.Tools = append(cfg.Tools, a2a.New(client, card))
package a2a

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
)

// Args are the arguments of the tool: the text sent to the remote agent.
type Args struct {
	Input string `json:"input" desc:"The request for the agent, in natural language"`
}

// TaskInfo is the Result.Details of every call: which task the call ran
// as and where it ended, the counterpart of tools/agent's ChildInfo.
type TaskInfo struct {
	TaskID    a2a.TaskID
	ContextID string
	State     a2a.TaskState
	// Handed is whether the call that started this task has handed it
	// back (agenttool.Result.Task), so a question is no longer the call's
	// to ask. It is set only on the info a [WithInputRequired] hook is
	// given; a result's Details are false, where the call returned.
	Handed bool
	// RecordErr is a failure to write the call's [Callee] record after
	// the remote agent had answered: the answer is returned, and a host
	// learns here that the record does not name the callee.
	RecordErr error
}

// ErrAgentCanceled is what a call ends with when the remote agent ended
// its task cancelled: the caller did not cancel it. Its text is "the
// agent's task was cancelled", and a call that had answers not yet given
// carries them before it, so test with errors.Is.
var ErrAgentCanceled = errors.New("the agent's task was cancelled")

// InputRequiredError is returned when the remote agent needs more input
// before it can finish. The model sees the message. A host can resume a
// peer's task with the IDs; a subsession's task left in input-required
// or auth-required has been sent tasks/cancel. It matches
// agentturn.ErrInputRequired under errors.Is and implements
// agentturn.InputRequired.
type InputRequiredError struct {
	TaskID    a2a.TaskID
	ContextID string
	// Message is the agent's question, or empty when it sent none.
	Message string
	// Agent is the remote agent's name: its card's, or the tool's name
	// for a tool made without a card. Error names it when the task
	// waits on calls nobody answered.
	Agent string
	// waiting is what the task's status message waits on.
	waiting []agentturn.WaitingCall
	// credentials is whether the task waits on credentials (auth-required).
	credentials bool
	// escalated is whether the task waits on calls the agent's policy
	// escalated to its caller ([fronta2a.MetaEscalatedCalls]), and
	// asked the IDs of those calls: a call held beside one is waited
	// on and not asked about.
	escalated bool
	asked     map[string]bool
}

// Error phrases the question for the model. A task that waits on calls
// its agent's policy escalated, which nobody answered, is named as
// tools/agent names a child's deferred calls, call by call with the
// arguments abbreviated: one text for a local child and a remote agent.
func (e *InputRequiredError) Error() string {
	if e.credentials {
		text := "the agent needs credentials it was not given; that is for the person who set it up"
		if e.Message != "" {
			text += ": " + e.Message
		}
		return text
	}
	if e.escalated {
		var calls []agentturn.WaitingCall
		for _, w := range e.waiting {
			if w.Name != "" && e.asked[w.ID] {
				calls = append(calls, w)
			}
		}
		if len(calls) > 0 {
			name := "the agent"
			if e.Agent != "" {
				name = fmt.Sprintf("agent %q", e.Agent)
			}
			var b strings.Builder
			fmt.Fprintf(&b, "%s needs input before it can finish: %d pending tool call(s):", name, len(calls))
			for _, w := range calls {
				args := string(w.Args)
				if len(args) > 200 {
					args = args[:200] + "..."
				}
				fmt.Fprintf(&b, " %s(%s)", w.Name, args)
			}
			return b.String()
		}
	}
	if e.Message == "" {
		return "the agent needs more input before it can continue; call it again with the missing details"
	}
	return "the agent needs more input: " + e.Message
}

// Is reports whether target is agentturn.ErrInputRequired.
func (e *InputRequiredError) Is(target error) bool { return target == agentturn.ErrInputRequired }

// PendingCalls names what the task waits on, the task as the callee:
// each call its status message lists as a function_call data part, as
// front/a2a lists a call it puts to its caller, with its call ID, name
// and arguments, or else the question itself, by its message ID, or
// the task's ID when it sent none. For [agentturn.InputRequired].
func (e *InputRequiredError) PendingCalls() []agentturn.WaitingCall {
	if e.waiting != nil {
		return e.waiting
	}
	return []agentturn.WaitingCall{{ID: string(e.TaskID), Callee: string(e.TaskID)}}
}

// waitingOn names what an input-required task's status message waits
// on, as [InputRequiredError.PendingCalls] describes.
func waitingOn(task a2a.TaskID, status *a2a.Message) []agentturn.WaitingCall {
	var out []agentturn.WaitingCall
	if status == nil {
		return []agentturn.WaitingCall{{ID: string(task), Callee: string(task)}}
	}
	for _, part := range status.Parts {
		dp, ok := part.(a2a.DataPart)
		if !ok || dp.Data["type"] != "function_call" {
			continue
		}
		id, _ := dp.Data["call_id"].(string)
		name, _ := dp.Data["name"].(string)
		if id == "" {
			continue
		}
		var args json.RawMessage
		if a, ok := dp.Data["arguments"].(string); ok {
			args = json.RawMessage(a)
		}
		out = append(out, agentturn.WaitingCall{ID: id, Name: name, Args: args, Callee: string(task)})
	}
	if len(out) == 0 {
		id := status.ID
		if id == "" {
			id = string(task)
		}
		out = append(out, agentturn.WaitingCall{ID: id, Callee: string(task)})
	}
	return out
}

// Option configures the tool. The type it configures is unexported, so
// options come only from this package.
type Option func(*remote)

// WithName overrides the tool name, which defaults to the card's name
// made safe for a function name.
func WithName(name string) Option { return func(r *remote) { r.name = name } }

// WithDescription overrides the description, which defaults to the
// card's description followed by its skills.
func WithDescription(d string) Option { return func(r *remote) { r.description = d } }

// WithContextID sends every call in the same A2A context, so the remote
// agent sees the earlier calls as one conversation. The default is a
// fresh context per call.
func WithContextID(id string) Option { return func(r *remote) { r.contextID = id } }

// WithBlocking uses message/send and waits for the final task instead
// of streaming. No progress is reported.
func WithBlocking() Option { return func(r *remote) { r.blocking = true } }

// WithSequential marks the tool agenttool.Sequential.
func WithSequential() Option { return func(r *remote) { r.sequential = true } }

// WithoutCancelOnAbort leaves a task running when its call is given
// up: the remote agent is a peer whose work outlives the call and keeps
// its own record, and the call's [Callee] record names it with
// [RelationPeer]. By default a call sends tasks/cancel for each task it
// leaves unfinished, its context ended before the task did or the task
// left in input-required or auth-required, and the task is the call's
// own work, a [RelationSubsession].
func WithoutCancelOnAbort() Option { return func(r *remote) { r.peer = true } }

// CancelTimeout bounds each tasks/cancel a call sends as it ends. The call
// does not wait for it: it is sent from a goroutine of its own, under a
// context that outlives the call by at most this long.
const CancelTimeout = 10 * time.Second

// InputRequired answers a remote agent that asked for more input
// before it can finish a task: info names the task, and question is the
// agent's status message, its text and any data parts. The answer is
// sent as a user message on the same task and the call goes on. A hook
// that cannot answer returns an error matching agentturn.ErrInputRequired,
// and the call ends as it would without the hook, with an
// [InputRequiredError] the model reads; any other error ends the call
// with it.
type InputRequired func(ctx context.Context, info TaskInfo, question *a2a.Message) ([]a2a.Part, error)

// WithInputRequired answers a task that enters input-required through
// fn, on the same task, inside the call: a product wires fn to its
// human plane, so the remote agent's question reaches whoever answers
// the caller's own questions. A question with no status message is put
// as an empty agent message. An auth-required task is not put to fn; it
// ends the call, as does a task still asking after [WithInputRounds]
// answers. A call that ends input-required or auth-required, fn unable
// to answer or out of rounds, cancels the task as a call without fn
// does, unless the callee is a peer.
func WithInputRequired(fn InputRequired) Option { return func(r *remote) { r.inputRequired = fn } }

// WithTaskPermissions has a handed-back task carry the permissions the
// remote agent asks its caller for after the call returned: each call its
// policy escalated is a question of the task (agenttool.TaskState.Questions)
// that says it asks for a permission (agentturn.PermissionTask) and takes
// the answer (agenttool.TaskAnswerer), for a harness that asks a task's
// questions of its host, such as agentturn's Config.AskTaskQuestions. It
// needs [WithAskCaller]. Off by default, for a harness that asks a task's
// questions of no one would hold a task that waits for good: the task then
// ends failed, saying what it waits on.
func WithTaskPermissions() Option { return func(r *remote) { r.taskPermissions = true } }

// WithHandBack has a call, where the harness takes tasks
// (agenttool.TasksFrom), return as soon as the remote agent names a task it
// has not settled, with the A2A task as the call's task
// (agenttool.Result.Task), rather than only once the agent says it is held
// or the stream is lost. What the agent answers from then on is the task's
// result. It implies [WithTaskPermissions], since nothing is asked in a call
// that has returned: with [WithInputRequired] the hook is not reached after
// the hand-back. A task whose first status already asks something is not
// handed back: the call goes on with it as without the option. Under
// [WithBlocking] or [WithDetach], or where the harness
// takes no tasks, it does nothing, and the call goes as without it. An agent
// whose card does not stream is told not to block, which a2a-go overrides
// for a client configured with a push config or accepted output modes: such
// a call waits for the task's end, and so does a reply to a question of an
// agent that does not stream.
func WithHandBack() Option {
	return func(r *remote) { r.handsBack, r.taskPermissions = true, true }
}

// WithTaskResult has what a task the call handed back ends with go through fn
// first, so a harness can word how the remote agent's work ended. The task
// ends with what fn returns: completed with its result when the error is nil,
// failed with the error otherwise. fn is called once, when the following of
// the task ends and before its Done is closed, for an answer, a question, a
// failure and a lost task, of a task found again (agenttool.TaskResumer) as of
// one handed back. It is not called for a task that was cancelled and ends in
// an error, which stays cancelled, nor for a call that returns without handing
// a task back. A Cancel that comes while fn runs does not stop it: a result fn
// returns stands, and an error reads as cancelled. ctx has the values of the
// call, or of ResumeTask, and is not cancelled. fn may read the task's state,
// and must not wait for the task's end. An error it words wraps the one it was
// given, so a caller still finds agenttool.ErrTaskLost in it.
func WithTaskResult(fn func(ctx context.Context, taskID a2a.TaskID, res agenttool.Result, err error) (agenttool.Result, error)) Option {
	return func(r *remote) { r.taskResult = fn }
}

// WithAskCaller answers a task that waits only on calls the remote
// agent's own policy escalated to its caller, as front/a2a's
// WithEscalation puts them (the status message's
// [fronta2a.MetaEscalatedCalls]): each such call is put to the
// elicitor of the call that started the task, through agentturn.Ask,
// as tools/agent's WithAskParent puts a child's deferred call. The
// question names the call, its arguments, the remote's reason and the
// remote agent ([agentturn.AskedCall.Callee]), the agent's name quoted
// and its reason said to be the agent's, since both are the remote's
// untrusted words, and is filed under this
// call, which is on the elicitor's context. The answers go back on the
// same task, one [fronta2a.Approval] per asked call, carrying the
// answerer's note, and who decided only under [WithSendBy]. A call the
// remote held beside an asked one is not asked about: the remote
// settles it by the answers. The task then goes on, as many times as
// [WithInputRounds] allows. A round is answered whole, since the
// remote takes an answer to every escalated call in one message and
// refuses a message that leaves one unanswered: when one call of the
// round cannot be asked, the answers already given are not sent, and
// the task is left as below with every call of the round; a question
// already answered stays filed under this call in the caller's record.
//
// A task that also waits on other input, a call to a tool the caller
// executes or a question that is not a call, is not answered so, and
// neither is one when there is nobody to ask: no elicitor, a failure to
// ask, a cancel or an answer naming an unknown decider. Then
// [WithInputRequired] answers it if it is set, and otherwise the call
// fails input-required naming the calls, as it does without the
// option. A detached call's task is followed on the run's context,
// where the call's elicitor is not, and asks nobody, even when the
// host put an elicitor on the context it prompted with: the question
// would reach a person after the run moved on. It keeps
// [WithInputRequired] (#296).
func WithAskCaller() Option { return func(r *remote) { r.askCaller = true } }

// WithSendBy sends, on each approval [WithAskCaller] gives, who decided
// it in the session format's terms, "human" for an answer that names
// nobody. Use it only for a remote agent that accepts it from this
// caller, as front/a2a's WithChosenBy lets a host say: such a front
// refuses the whole message with an approval naming a decider it does
// not accept. Without it the approval names nobody, and the remote
// records an anonymous decision; the caller's own record keeps the
// decider either way, on the question it files under this call.
func WithSendBy() Option { return func(r *remote) { r.sendBy = true } }

// DefaultInputRounds is how many times a call answers a task's
// questions through [WithInputRequired] before it ends input-required.
const DefaultInputRounds = 8

// WithInputRounds bounds the answers a call gives a task's questions
// through [WithInputRequired]; after n the call ends input-required as
// it would without the hook. The default is [DefaultInputRounds].
func WithInputRounds(n int) Option { return func(r *remote) { r.inputRounds = n } }

// WithDetach makes a call the background task (RFC 0001 Composition,
// as a peer): the call returns as soon as the remote agent names a task
// it has not finished, with an output saying the task is running and a
// [TaskInfo] naming it, and the task is followed on, by the stream the
// message was sent on or, under [WithBlocking], by a send that returns
// once the task exists (A2A §3.2.2) and tasks/get every
// [WithPollInterval] (§3.1.7). When the task is final, or waits on
// input [WithInputRequired] did not give, fn gets the call's ID, the
// task's [TaskInfo], the task as last seen and the error the call would
// have returned, nil when it completed; [Answer] is the output it
// would have returned. fn runs on the goroutine following the task, so
// the host delivers the answer to the parent from it with
// agentturn.Agent.Deliver, under agentturn.CalleeTrigger naming the
// call and the task, which a session recorder writes as the item's
// from_link to the call's peer link.
//
// The callee is a peer, whose work outlives the call: its [Callee]
// record names [RelationPeer], and the call's end leaves the task
// running. The task is followed on agentturn.RunContext of the call, so
// an abort of the parent's run cuts it, sending tasks/cancel and
// recording [CancelSent], and the parent's batch or run ending by
// itself does not; the records written after the call returned name
// the call. [WithInputRequired] still answers the task's questions
// while it is followed, called on the run's context with the call on
// it, before the call returns as after, not on the call's own context:
// what the executor puts there, the elicitor agenttool.ElicitorFrom
// returns among it, is not on the hook's, so a hook that asks someone
// carries its own way to. Until the call returns on a running task it
// is the call's, and its own context ending, a per-call timeout say,
// ends it as it ends a call that is not detached. A call whose answer
// is final before the task runs, a message answer or a task that ended
// at once, or that fails first, returns as any call does, and fn is
// not called: its callee is the call's own subsession, and a task it
// fails on is cancelled. Progress updates stop when the call returns.
//
// A parent whose run ended on a terminating result, a handoff's
// transfer to another agent, has handed the conversation on: Deliver
// then starts no run under the sender's configuration, which would
// answer the result as the sender and refuse the host's switch to the
// receiver with agentturn.ErrRunning. It returns
// agentturn.ErrTerminated and leaves the answer queued, and the
// receiver's run the host starts, handoff.Team's, front/a2a's relay
// under WithHandoff, or the host's own Continue after its SetConfig,
// takes it before its first model call; one that arrives while the
// receiver's run is in flight joins it. A host that follows no handoff
// on that stop, or stops at its bound, starts a run that takes it:
// handoff.Team and front/a2a's relay do. fn treats ErrTerminated as
// delivered, not as a failure.
func WithDetach(fn func(callID string, info TaskInfo, final *a2a.Task, err error)) Option {
	return func(r *remote) { r.detach = fn }
}

// DefaultPollInterval is how often a task followed with tasks/get is
// asked for.
const DefaultPollInterval = time.Second

// MinPollInterval is the shortest interval [WithPollInterval] takes.
const MinPollInterval = 50 * time.Millisecond

// WithPollInterval sets how often a task followed with tasks/get is asked
// for: a detached call's under [WithBlocking], one found again, or one
// whose stream was lost. The default is [DefaultPollInterval], and an
// interval shorter than [MinPollInterval] is raised to it.
func WithPollInterval(d time.Duration) Option {
	return func(r *remote) {
		r.pollInterval = max(d, MinPollInterval)
	}
}

// Answer is the output a call returns for a task that completed, the
// agent's text and the files of its artifacts, for the final task a
// [WithDetach] function gets: what a host delivers to the parent.
func Answer(final *a2a.Task) openresponses.FunctionCallOutputData {
	if final == nil {
		return openresponses.FunctionCallOutputData{}
	}
	o := outcome{status: final.Status.Message, artifacts: final.Artifacts}
	return output(o.text(), o.fileParts())
}

// Steer sends parts, and after them the files of ctx ([ContextWithFiles]),
// to a task that is still working, such as the one a
// [WithDetach] call follows, which info names: a message naming the
// task, the steer A2A allows an agent to accept (§3.3.3), as
// front/a2a's WithDeliverWhileBusy does. It is marked for that work
// (front/a2a's MetaSteer), so such an agent refuses it once the task has
// ended or stopped to ask, where it would else be the answer. The send does not wait for the
// task (§3.2.2); it returns the task as the remote agent answered with
// it, and the call that follows the task reads the rest. A remote agent
// that refuses a message for a working task returns its error, and one
// that answers with a message rather than the task an error saying so.
func Steer(ctx context.Context, client *a2aclient.Client, info TaskInfo, parts ...a2a.Part) (*a2a.Task, error) {
	if info.TaskID == "" {
		return nil, errors.New("a2a: there is no task to send to")
	}
	msg := a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: info.TaskID, ContextID: info.ContextID}, slices.Concat(parts, sentFiles(ctx))...)
	msg.Metadata = map[string]any{fronta2a.MetaSteer: true}
	res, err := client.SendMessage(ContextWithFiles(ctx), &a2a.MessageSendParams{Message: msg, Config: &a2a.MessageSendConfig{Blocking: new(bool)}})
	if err != nil {
		return nil, fmt.Errorf("a2a: the message was not delivered: %w", worded{unaddressed(err), err})
	}
	task, ok := res.(*a2a.Task)
	if !ok {
		return nil, errors.New("a2a: the agent answered with a message, not its task")
	}
	return task, nil
}

// New wraps a remote agent as a tool. The client is usually built from
// the same card with a2aclient.NewFromCard. Build it with the
// [ObserveEndpoint] interceptor, however it is built, so a call records
// the URL its requests went to; New changes nothing on client, and
// without the interceptor a call records no URL, since the tool cannot
// tell which endpoint a client it did not build calls.
func New(client *a2aclient.Client, card *a2a.AgentCard, opts ...Option) agenttool.Tool {
	r := &remote{client: client, waits: map[convKey][]*waiting{}, inputRounds: DefaultInputRounds, pollInterval: DefaultPollInterval,
		reportQuiet: 10 * time.Second, reportCap: time.Minute, readGrace: time.Minute, followedGrace: time.Hour, readTimeout: maxPause}
	if card != nil {
		r.name = functionName(card.Name)
		r.agent = card.Name
		r.description = describe(card)
	}
	for _, opt := range opts {
		opt(r)
	}
	if r.name == "" {
		r.name = "agent"
	}
	r.schema = argsSchema
	if r.conversations {
		schema, err := agenttool.SchemaFor[conversationArgs]()
		if err != nil {
			panic("a2a: reflect conversation args: " + err.Error())
		}
		r.schema = schema
	}
	return r
}

// argsSchema is reflected once at init; Args is a fixed struct, so a
// failure is a programming error caught the first time the package
// loads.
var argsSchema = mustSchema()

func mustSchema() json.RawMessage {
	schema, err := agenttool.SchemaFor[Args]()
	if err != nil {
		panic("a2a: reflect Args: " + err.Error())
	}
	return schema
}

type remote struct {
	client        *a2aclient.Client
	name          string
	description   string
	contextID     string
	blocking      bool
	sequential    bool
	peer          bool
	inputRequired InputRequired
	// taskPermissions is [WithTaskPermissions].
	taskPermissions bool
	// handsBack is [WithHandBack], taskResult [WithTaskResult].
	handsBack  bool
	taskResult func(context.Context, a2a.TaskID, agenttool.Result, error) (agenttool.Result, error)
	// waitingExpiry is [WithWaitingExpiry]; waits are the tasks left
	// waiting on a question, by conversation, and closed says no more are
	// kept.
	waitingExpiry time.Duration
	waitMu        sync.Mutex
	waits         map[convKey][]*waiting
	closed        bool
	inputRounds   int
	detach        func(callID string, info TaskInfo, final *a2a.Task, err error)
	pollInterval  time.Duration
	// reportQuiet and reportCap time the reports of a task that shows no
	// held status (report.go); readGrace is how long tasks/get may go on
	// failing under a call that waits, followedGrace under a task followed
	// in the background, and readTimeout how long one read may take.
	// Fields for tests to shorten.
	reportQuiet, reportCap, readGrace, followedGrace, readTimeout time.Duration
	schema                                                        json.RawMessage
	// agent is the remote agent's name, from its card, which a question
	// [WithAskCaller] asks names.
	agent     string
	askCaller bool
	sendBy    bool
	// conversations is [WithConversations]; convs are its labels.
	conversations bool
	convMu        sync.Mutex
	convs         map[convKey]*conversation
}

func (r *remote) Name() string                { return r.name }
func (r *remote) Description() string         { return r.description }
func (r *remote) Parameters() json.RawMessage { return r.schema }
func (r *remote) Sequential() bool            { return r.sequential }
func (r *remote) Execute(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
	input, contextID := "", r.contextID
	var learn *conversation
	if r.conversations {
		var done func()
		var err error
		input, contextID, learn, done, err = r.contextFor(ctx, call.Args)
		defer done()
		if err != nil {
			return agenttool.Result{}, err
		}
	} else {
		args, err := agenttool.Decode[Args](call.Args)
		if err != nil {
			return agenttool.Result{}, err
		}
		input = args.Input
	}
	if strings.TrimSpace(input) == "" {
		return agenttool.Result{}, errors.New("invalid arguments: input is required")
	}
	msg := a2a.NewMessage(a2a.MessageRoleUser, append([]a2a.Part{a2a.TextPart{Text: input}}, sentFiles(ctx)...)...)
	msg.ContextID = contextID

	ep := &endpoint{}
	c := &callState{remote: r, ep: ep, learn: learn, callID: call.ID, key: convKey{scope: scopeOf(ctx)}}
	if r.conversations {
		// contextFor has checked the arguments.
		if args, err := agenttool.Decode[conversationArgs](call.Args); err == nil {
			c.key.label = args.Conversation
		}
	}
	// A conversation whose task waits on a question goes on with it.
	r.continueWaiting(context.WithValue(ctx, endpointKey{}, ep), msg, c)
	res, err := r.dispatch(ctx, call, msg, c)
	if c.lost != "" {
		return r.saidLost(res, err, c.lost)
	}
	return res, err
}

// dispatch makes the call c of msg the way the context and the tool's
// options say: detached, as a task, or waiting for the remote task's end.
func (r *remote) dispatch(ctx context.Context, call agenttool.Call, msg *a2a.Message, c *callState) (agenttool.Result, error) {
	ep := c.ep
	if r.detach != nil {
		return r.detached(ctx, call, msg, c)
	}
	if _, ok := agenttool.TasksFrom(ctx); ok && !r.blocking {
		return r.tasked(ctx, call, msg, c)
	}
	if _, ok := agenttool.EventsFrom(ctx); ok {
		if id, ok := agenttool.TaskIDFrom(ctx); ok && id != "" {
			// The call is the work of a local task, which follows the
			// remote task to its end: its further answers are reports
			// the same (report.go).
			c.reporting = true
		}
	}
	var out outcome
	return r.follow(context.WithValue(ctx, endpointKey{}, ep), call, msg, &out, c)
}

// follow sends msg, follows the task it starts to a final state,
// answering its questions through [WithInputRequired], and returns the
// call's result, out holding the task as it was last seen.
func (r *remote) follow(ctx context.Context, call agenttool.Call, msg *a2a.Message, out *outcome, c *callState) (agenttool.Result, error) {
	// msg has the call's files. A hook, or an agent served on this context,
	// does not send them again.
	ctx = ContextWithFiles(ctx)
	if c.prior != nil {
		// The task goes on: what it held when it asked is not this
		// call's answer.
		out.absorb(c.prior)
		out.markReported()
		out.answered()
	}
	for rounds := 0; ; rounds++ {
		err := r.deliver(ctx, call, msg, out, c)
		if err != nil && c.continued && errors.Is(err, a2a.ErrTaskNotFound) {
			// The task it was to go on with is gone: a new one.
			c.lost = goneThere
			msg.TaskID, msg.ContextID = "", c.newContext
			*out, c.tasks, c.prior = outcome{}, nil, nil
			err = r.send(ctx, call, &a2a.MessageSendParams{Message: msg}, out, c)
		}
		c.continued = false
		if err != nil {
			if (c.detached || c.handed) && ctx.Err() != nil {
				// The parent's run was aborted: a detached call's task
				// is cut with it, the peer though it is, and the abort
				// is what ended it. So is a task the call handed back,
				// when the harness cancels it.
				c.stop(ctx, out)
				return agenttool.Result{}, context.Cause(ctx)
			}
			// The call gives up the tasks that have not ended, aborted or
			// failed alike: its own work is stopped, a detached call's
			// too when it fails before it returns.
			c.undetach()
			// A task only lost sight of may still run: it is left to.
			if !errors.Is(err, agenttool.ErrTaskLost) {
				c.leave(ctx, out)
			}
			return agenttool.Result{}, r.plain(ctx, err)
		}
		if out.state != a2a.TaskStateInputRequired || out.taskID == "" || rounds >= r.inputRounds {
			break
		}
		if c.handed && r.taskPermissions && escalatedIn(out.status) > 0 {
			// The call has returned, and whoever would have answered was
			// the call's to ask: the task carries the permission.
			answer, ok, err := r.askOnTask(ctx, out, c)
			if err != nil {
				if ctx.Err() != nil {
					c.stop(ctx, out)
					return agenttool.Result{}, context.Cause(ctx)
				}
				if !errors.Is(err, agenttool.ErrTaskLost) {
					c.leave(ctx, out)
				}
				return agenttool.Result{}, r.plain(ctx, err)
			}
			if !ok {
				break
			}
			msg = a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: out.taskID, ContextID: out.contextID}, answer...)
			out.answered()
			continue
		}
		if c.handed {
			// The call has returned, and whoever would have answered was
			// the call's to ask: the task's end says what it waits on.
			break
		}
		// A detached call's task is followed on the run's context, where
		// the call's elicitor is not; one the host put on the prompt's
		// context is, and is not the call's to ask from the background,
		// after the run has moved on.
		if r.askCaller && !c.detached {
			if answer, ok := r.askEscalated(ctx, out.status); ok {
				msg = a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: out.taskID, ContextID: out.contextID}, answer...)
				out.answered()
				continue
			}
		}
		if r.inputRequired == nil {
			break
		}
		info := TaskInfo{TaskID: out.taskID, ContextID: out.contextID, State: out.state, Handed: c.handed}
		question := out.status
		if question == nil {
			question = a2a.NewMessageForTask(a2a.MessageRoleAgent, a2a.TaskInfo{TaskID: out.taskID, ContextID: out.contextID})
		}
		answer, err := r.inputRequired(ctx, info, question)
		if errors.Is(err, agentturn.ErrInputRequired) {
			break
		}
		if err != nil {
			// The call gives the task up: its own work is stopped.
			c.undetach()
			c.leave(ctx, out)
			return agenttool.Result{Details: info}, err
		}
		msg = a2a.NewMessageForTask(a2a.MessageRoleUser, a2a.TaskInfo{TaskID: out.taskID, ContextID: out.contextID}, answer...)
		out.answered()
	}
	// The call is over, and no one is asking for the work of a task it
	// leaves unfinished: one that waits on input or credentials nobody
	// gave it, since the model that reads the question calls again and
	// so starts a new task; one whose stream ended on a final event, or
	// whose blocking call returned, before it ended; an earlier task the
	// remote agent
	// moved off with its reply to an answer. Each is stopped as an abort
	// stops it. A question kept for the next call ([remote.keepWaiting])
	// is instead the call's result.
	if res, ok := r.keepWaiting(ctx, out, c); ok {
		return res, nil
	}
	c.leave(ctx, out)
	return r.result(out)
}

// agentName is the name a text the model reads gives the remote agent:
// its card's, or the tool's name for a tool made without a card. The
// tool's name is not the agent's when a host names the tool itself
// ([WithName]), or reaches several agents through tools of one name.
func (r *remote) agentName() string {
	if r.agent != "" {
		return r.agent
	}
	return r.name
}

// result is out's result, with an error that names an agent naming
// r's.
func (r *remote) result(out *outcome) (agenttool.Result, error) {
	res, err := out.result()
	var ire *InputRequiredError
	if errors.As(err, &ire) {
		ire.Agent = r.agentName()
	}
	var nae *NoAnswerError
	if errors.As(err, &nae) {
		nae.Agent = r.agentName()
	}
	return res, err
}

// askEscalated puts the calls a task's status message says the remote
// escalated to its caller to the elicitor on ctx, as [WithAskCaller]
// describes, and returns one approval part per call, or false when the
// task waits on anything else or any call went unanswered: the round
// is sent whole or not at all.
func (r *remote) askEscalated(ctx context.Context, status *a2a.Message) ([]a2a.Part, bool) {
	if status == nil {
		return nil, false
	}
	if ids, _ := status.Metadata[fronta2a.MetaPendingCalls].([]any); len(ids) > 0 {
		// It also waits on outputs of the caller's own tools.
		return nil, false
	}
	escalated, _ := status.Metadata[fronta2a.MetaEscalatedCalls].([]any)
	if len(escalated) == 0 {
		return nil, false
	}
	elicit, ok := agenttool.ElicitorFrom(ctx)
	if !ok {
		return nil, false
	}
	callee := r.agentName()
	parts := make([]a2a.Part, 0, len(escalated))
	for _, e := range escalated {
		m, _ := e.(map[string]any)
		id, _ := m["call_id"].(string)
		name, _ := m["name"].(string)
		args, _ := m["arguments"].(string)
		reason, _ := m["reason"].(string)
		if id == "" || name == "" {
			return nil, false
		}
		// The answer's note goes to the remote as the answerer said it,
		// so the elicitor's answer is kept as given.
		var said agenttool.Answer
		keep := func(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
			a, err := elicit(ctx, q)
			said = a
			return a, err
		}
		asked := agentturn.AskedCall{CallID: id, Name: name, Args: json.RawMessage(args), Callee: callee,
			Decision: &agentturn.ToolDecision{Action: agentturn.Defer, Reason: reason}}
		d, ok := agentturn.Ask(agenttool.ContextWithElicitor(ctx, keep), asked)
		if !ok {
			return nil, false
		}
		approval := fronta2a.Approval{CallID: id, Approve: d.Action == agentturn.Allow, Note: said.Note}
		if r.sendBy {
			approval.By = d.By
		}
		parts = append(parts, fronta2a.ApprovalPart(approval))
	}
	return parts, true
}

// detached sends msg and returns once the remote agent names a task it
// has not finished, with an output saying the task is running, and
// follows the task on the run context, handing its end to the
// [WithDetach] function. A call whose answer is final before then, a
// message or a task already ended, or that fails first, returns as a
// call that is not detached does, and fn is not called.
func (r *remote) detached(ctx context.Context, call agenttool.Call, msg *a2a.Message, c *callState) (agenttool.Result, error) {
	// The task outlives the call: it is followed on the run's context,
	// with the call on it, so its records name the call after the call
	// has returned, and an abort of the run still cuts it.
	fctx := ctx
	if rc, ok := agentturn.RunContext(ctx); ok {
		fctx = agenttool.WithCall(rc, call)
	}
	fctx = context.WithValue(fctx, endpointKey{}, c.ep)
	// Until it returns on a running task the call is the call's: its
	// own context ending, a per-call timeout say, ends it.
	fctx, cut := context.WithCancelCause(fctx)
	started := make(chan TaskInfo, 1)
	c.detached = true
	c.started = func(info TaskInfo) { started <- info }
	stopCut := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.returned {
			c.cut = true
			cut(context.Cause(ctx))
		}
	})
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
		if c.started == nil {
			// The call returned saying the task runs: its end is fn's.
			r.detach(call.ID, out.info(), out.task(), err)
			return
		}
		done <- ended{res, err}
	}()
	select {
	case info := <-started:
		return agenttool.Result{
			Output:  openresponses.FunctionCallOutputData{Text: fmt.Sprintf("agent %s is working on it in the background as task %q; its answer will follow", strconv.Quote(r.agentName()), info.TaskID)},
			Details: info,
		}, nil
	case e := <-done:
		return e.res, e.err
	}
}

// callState is what one call knows about the callee it reached.
type callState struct {
	remote *remote
	// learn, for the first call of a [WithConversations] label, is told
	// the context id the agent answers with.
	learn *conversation
	ep    *endpoint
	// tasks are the tasks the call reached, in the order it reached them.
	tasks []*task
	// reportedM is whether the [Callee] record of a message answer is
	// written.
	reportedM bool
	// detached is whether the call is [WithDetach]'s; started, until
	// the call returns, is called once the remote agent names a task it
	// has not finished, and is nil from then on: the call has returned,
	// and its progress updates have nowhere to go.
	detached bool
	started  func(TaskInfo)
	// detaching is whether a detached call's callee is a peer: the task
	// it is about to return on, or has returned on, runs on. A detached
	// call that returns before then, its answer final at once or a
	// failure first, is an ordinary call, and its task the call's own.
	detaching bool
	// hand, set for a call that may hand its task back (tasked), is
	// called once the remote agent says the task is held open for work
	// it left running ([fronta2a.MetaHeld]); handed is whether it was,
	// and the call has returned with the task. Both are the following
	// goroutine's.
	hand   func(out *outcome, said string)
	handed bool
	// key is the conversation the call is of. continued is set when its
	// first message goes on a task left waiting, prior is that task as
	// last read, and newContext the context a new one would be on.
	key    convKey
	callID string
	// lost is why the question the conversation waited on is not what
	// this call replied to, empty for one that did or had none.
	lost       string
	continued  bool
	prior      *a2a.Task
	newContext string
	// task is the handed-back task, which carries the questions asked
	// after the hand-off. It is the following goroutine's.
	task *remoteTask
	// reporting is whether the call is the work of a local task that
	// follows the remote task to its end, with an inbox for its events:
	// every held status is then a report, the first included, as after a
	// hand-off (report.go). It is the following goroutine's.
	reporting bool
	// reports counts the reports emitted after the hand-off, which number
	// the events (report.go).
	reports int
	// mu guards returned, whether the call has returned on a running
	// task, and cut, whether the call's context ended first.
	mu       sync.Mutex
	returned bool
	cut      bool
}

// detachOn notes, for a detached call that has not returned, whether
// the answer it just read leaves a task running, on which it returns.
func (c *callState) detachOn(out *outcome, final bool) {
	if c.detached && c.started != nil {
		c.detaching = !final && out.taskID != ""
	}
}

// undetach makes a detached call that has not returned an ordinary
// call, for a failure before it returns: the task it leaves is stopped
// as a call that is not detached stops it.
func (c *callState) undetach() {
	if c.detached && c.started != nil {
		c.detaching = false
	}
}

// task is one task a call reached.
type task struct {
	id        a2a.TaskID
	contextID string
	// state is the last state the task was seen in. running is whether
	// a task event named it; a task only a message answer names is not
	// known to run.
	state   a2a.TaskState
	running bool
	// reported is whether its [Callee] record is written, so the answers
	// on one task do not write it again; cancelled whether tasks/cancel
	// was sent for it.
	reported  bool
	cancelled bool
}

// seen folds out into the task it names, and returns it, or nil when
// out names no task.
func (c *callState) seen(out *outcome) *task {
	if out.taskID == "" {
		return nil
	}
	var t *task
	for _, have := range c.tasks {
		if have.id == out.taskID {
			t = have
			break
		}
	}
	if t == nil {
		t = &task{id: out.taskID}
		c.tasks = append(c.tasks, t)
	}
	if out.contextID != "" {
		t.contextID = out.contextID
	}
	if out.state != "" {
		t.state = out.state
	}
	if out.message == nil {
		t.running = true
	}
	return t
}

// relation is the link the call's callee is.
func (c *callState) relation() string {
	if c.remote.peer || c.detaching {
		return RelationPeer
	}
	return RelationSubsession
}

// url is the endpoint the call's requests went to, which the client
// tells when it carries the [ObserveEndpoint] interceptor. Without it
// the call cannot tell which endpoint was called, the client having
// been built some way the tool does not see, and records none rather
// than one that may be wrong.
func (c *callState) url() string { return c.ep.get() }

// report writes the [Callee] record once the callee is known: a task,
// or a plain message answer with no task. It is written once per task,
// under a context the call's end does not cancel, since it is the
// handle a given-up call leaves behind. A message that answers after a
// task ran, the reply to an answer given on it, gets a record of its
// own beside the task's: the message answered the call, while the task
// is left and cancelled.
func (c *callState) report(ctx context.Context, out *outcome) error {
	t := c.seen(out)
	if t != nil {
		if err := c.callee(ctx, t); err != nil {
			return err
		}
	}
	if out.message == nil || c.reportedM || (t != nil && !t.running) {
		return nil
	}
	if err := agenttool.WriteRecord(context.WithoutCancel(ctx), Callee{URL: c.url(), Context: out.contextID, Relation: c.relation()}); err != nil {
		return err
	}
	c.reportedM = true
	return nil
}

// callee writes t's [Callee] record unless it is written. It is marked
// once it is written, so a failed write is tried again.
func (c *callState) callee(ctx context.Context, t *task) error {
	if t.reported {
		return nil
	}
	if err := agenttool.WriteRecord(context.WithoutCancel(ctx), Callee{URL: c.url(), Task: string(t.id), Context: t.contextID, Relation: c.relation()}); err != nil {
		return err
	}
	t.reported = true
	return nil
}

// leave sends tasks/cancel for each task the call leaves unfinished,
// unless the callee is a peer: every task a task event named whose last
// state was not terminal, the one the call ends on and any it moved off,
// each once. It records each cancel after the task's [Callee] record,
// which it writes first if it is not written yet; when that write fails
// again the cancel is recorded all the same, about a task no [Callee]
// names, rather than lost. It does not wait for the
// remote agent: each request goes from a goroutine of its own, under a
// context that outlives the call by at most [CancelTimeout], and the
// record says the stop was asked for, not that the work stopped.
func (c *callState) leave(ctx context.Context, out *outcome) {
	if c.relation() == RelationPeer {
		return
	}
	c.stop(ctx, out)
}

// stop sends tasks/cancel for each task the call leaves unfinished, as
// leave does, whatever the callee's relation: a detached call's task,
// a peer's, is stopped so when the parent's run is aborted.
func (c *callState) stop(ctx context.Context, out *outcome) {
	c.seen(out)
	for _, t := range c.tasks {
		if t.cancelled || !t.running || t.state.Terminal() {
			continue
		}
		t.cancelled = true
		id := t.id
		cctx, stop := context.WithTimeout(context.WithoutCancel(ctx), CancelTimeout)
		go func() {
			defer stop()
			_, _ = c.remote.client.CancelTask(cctx, &a2a.TaskIDParams{ID: id})
		}()
		// The call is over, so its context may be too; the records are
		// written under one that is not, and their failure changes
		// nothing the call returns.
		_ = c.callee(ctx, t)
		_ = agenttool.WriteRecord(context.WithoutCancel(ctx), CancelSent{URL: c.url(), Task: string(id)})
	}
}

// send sends one message and folds the answer into out, reporting the
// callee as soon as it is known. It returns when the task is final or
// waits on input. A record the call cannot write while the task runs
// fails the call, which then gives the task up; once the remote agent
// has answered, the answer stands and the record's failure is on
// [TaskInfo.RecordErr].
func (r *remote) send(ctx context.Context, call agenttool.Call, params *a2a.MessageSendParams, out *outcome, c *callState) error {
	if r.blocking {
		if c.detached {
			// The send returns once the task exists (A2A §3.2.2), and the
			// task is followed by tasks/get (§3.1.7).
			params.Config = &a2a.MessageSendConfig{Blocking: new(bool)}
		}
		res, err := r.client.SendMessage(ctx, params)
		if err != nil {
			return err
		}
		final := c.absorb(ctx, out, res)
		c.learn.learn(out.contextID)
		c.detachOn(out, final)
		if err := out.recorded(c.report(ctx, out), final); err != nil || final || !c.detached || out.taskID == "" {
			return err
		}
		c.start(out)
		return r.poll(ctx, out, c, false)
	}
	// The stream is read on a goroutine of its own, so a report that falls
	// due while the agent is silent is told then. The stream is cancelled
	// when send returns, which ends the goroutine.
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if r.handsBack && c.hand != nil && params.Message.TaskID == "" {
		// An agent that does not stream is sent message/send, which waits
		// for the task's end unless told not to. A message on a task that
		// asked something waits: the task as it stands then may still show
		// the question the message answers.
		params.Config = &a2a.MessageSendConfig{Blocking: new(bool)}
	}
	events := r.stream(sctx, params)
	named := false
	var lost error // nil for a stream that only closed
	// It may fire when nothing is due, which reportIfDue looks to.
	timer := time.NewTimer(0)
read:
	for {
		if at := c.reportAt(out); !at.IsZero() {
			timer.Reset(time.Until(at))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			c.reportIfDue(ctx, out)
		case got, ok := <-events:
			if lost = got.err; !ok || lost != nil {
				break read
			}
			named = named || got.ev.TaskInfo().TaskID != ""
			final := c.absorb(ctx, out, got.ev)
			c.learn.learn(out.contextID)
			c.detachOn(out, final)
			if err := out.recorded(c.report(ctx, out), final); err != nil || final {
				return err
			}
			c.start(out)
			if r.handsBack && !settled(out.state) {
				c.handOff(out)
			}
			if out.held {
				c.onHeld(ctx, out)
			}
			if _, ok := got.ev.(*a2a.TaskArtifactUpdateEvent); ok && !c.detached && !c.handed {
				call.Update(agenttool.Text(out.progress()))
			}
			c.reportIfDue(ctx, out)
		}
	}
	if !named || ctx.Err() != nil {
		return cmp.Or(lost, ctx.Err())
	}
	if settled(out.state) {
		// Whether or not the status that settled it said Final.
		return nil
	}
	// The connection's end is not the task's: it is followed by tasks/get.
	// The message was taken, so it is not sent again as a new task's.
	c.continued = false
	err := r.poll(ctx, out, c, true)
	if err != nil && ctx.Err() == nil && !c.followed() {
		// A followed task's error says its own cause.
		err = fmt.Errorf("%w (after the connection to it was lost: %w)", err, cmp.Or(lost, errStreamClosed))
	}
	return err
}

// errStreamClosed is a stream that ended before the task did.
var errStreamClosed = errors.New("the connection closed before the task ended")

// streamed is one step of a streaming send.
type streamed struct {
	ev  a2a.Event
	err error
}

// stream reads a streaming send on a goroutine, which ends with the stream
// or once ctx, the request's, is done.
func (r *remote) stream(ctx context.Context, params *a2a.MessageSendParams) <-chan streamed {
	ch := make(chan streamed)
	go func() {
		defer close(ch)
		for ev, err := range r.client.SendStreamingMessage(ctx, params) {
			select {
			case ch <- streamed{ev, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return ch
}

// deliver sends msg. An answer to a task that waits on input, refused
// because the server's run that asked has not let go yet (it saves the
// question first, #349), is sent again for up to [busyFor].
func (r *remote) deliver(ctx context.Context, call agenttool.Call, msg *a2a.Message, out *outcome, c *callState) error {
	end := time.Now().Add(busyFor)
	for {
		err := r.send(ctx, call, &a2a.MessageSendParams{Message: msg}, out, c)
		if msg.TaskID == "" || !stillRunning(err) || time.Now().After(end) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(busyEvery):
		}
	}
}

const busyFor, busyEvery = 5 * time.Second, 100 * time.Millisecond

// stillRunning is whether err is a2a-go's refusal of a message for a task
// it is still executing. It is no typed error: over JSON-RPC it is an
// internal error whose details hold the text.
func stillRunning(err error) bool {
	const text = "task execution is already in progress"
	var e *a2a.Error
	if !errors.As(err, &e) {
		return err != nil && strings.HasSuffix(err.Error(), text)
	}
	said, _ := e.Details["error"].(string)
	return errors.Is(e, a2a.ErrInternalError) && strings.HasSuffix(said, text)
}

// onHeld is told out holds a held status: a task the call may hand back is
// handed back, and one already followed has a report to end.
func (c *callState) onHeld(ctx context.Context, out *outcome) {
	if c.handed || c.reporting {
		c.reportHeld(ctx, out)
	} else {
		c.handOff(out)
	}
}

// start tells a detached call's Execute, once, that the remote agent
// named a task it has not finished, so the call returns.
func (c *callState) start(out *outcome) {
	if c.started == nil || out.taskID == "" {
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
	started := c.started
	c.started = nil
	started(out.info())
}

// poll follows a task a non-blocking send left unfinished with
// tasks/get, every [WithPollInterval], until it is final or waits on
// input or credentials, or its reads are given up (remote.read). lost says
// the task's stream was lost: it is read at once, and one still running is
// handed back, where the call can, rather than waited on in the call.
func (r *remote) poll(ctx context.Context, out *outcome, c *callState, lost bool) error {
	rs := reads{pause: r.pollInterval}
	for wait := !lost; ; wait = true {
		if wait {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(rs.pause):
			}
		}
		task, err := r.read(ctx, out.taskID, c, &rs)
		if err != nil {
			return err
		}
		if task == nil {
			continue
		}
		final := c.absorb(ctx, out, task)
		if err := out.recorded(c.report(ctx, out), final); err != nil || final {
			return err
		}
		if out.held {
			c.onHeld(ctx, out)
		} else if lost {
			c.handOff(out)
		}
		c.reportIfDue(ctx, out)
	}
}

// maxPause is the longest pause between failing reads, and how long one
// read is waited for.
const maxPause = 30 * time.Second

// reads is how the tasks/get of one following are doing.
type reads struct {
	since time.Time     // when the reads began to fail, zero while they do not
	pause time.Duration // before the next
}

// taskQuery asks for a task without its history, which holds every message
// sent, files and all, and which nothing here reads.
func taskQuery(id a2a.TaskID) *a2a.TaskQueryParams {
	return &a2a.TaskQueryParams{ID: id, HistoryLength: new(int)}
}

// read is one tasks/get, which fails if it is not answered in time. A
// failure to try again is no task and no error, and the pause before the
// next doubles. Reads are given up, with the error the following ends
// with, once they have failed for readGrace, or followedGrace for a task
// followed in the background, and at once for a task the agent does not
// know.
func (r *remote) read(ctx context.Context, id a2a.TaskID, c *callState, rs *reads) (*a2a.Task, error) {
	began := time.Now()
	rctx, cancel := context.WithTimeout(ctx, r.readTimeout)
	defer cancel()
	task, err := r.client.GetTask(rctx, taskQuery(id))
	if err == nil {
		*rs = reads{pause: r.pollInterval}
		return task, nil
	}
	if rs.since.IsZero() {
		rs.since = began
	}
	grace := r.readGrace
	if c.followed() {
		grace = r.followedGrace
	}
	switch {
	case ctx.Err() == nil && !errors.Is(err, a2a.ErrTaskNotFound) && time.Since(rs.since) < grace:
		rs.pause = min(2*rs.pause, max(maxPause, r.pollInterval))
		return nil, nil
	case ctx.Err() == nil && c.followed():
		return nil, r.lostSight(id, rs.since, err)
	}
	return nil, err
}

// followed is whether the call's task is followed in the background:
// handed back, or followed as a local task's work.
func (c *callState) followed() bool { return c.handed || c.reporting }

// recorded applies a failure to write the [Callee] record: it fails the
// call while the task runs, and is kept on the result once the task
// has answered.
func (o *outcome) recorded(err error, final bool) error {
	if err == nil {
		return nil
	}
	if final && (o.state.Terminal() || o.message != nil) {
		o.recordErr = err
		return nil
	}
	return fmt.Errorf("%w: %w", errUnrecorded, err)
}

// errUnrecorded is a [Callee] record that could not be written.
var errUnrecorded = errors.New("could not be recorded")

// worded is an error in words a model reads, its cause found through it.
type worded struct {
	words string
	cause error
}

func (w worded) Error() string { return w.words }
func (w worded) Unwrap() error { return w.cause }

// plain is err, what kept a call from its agent or a task from being
// followed, as the call or the task ends with it: which agent and what
// happened. The end of the call's context is nothing of the agent's, and a
// lost task has its words already (lostSight).
func (r *remote) plain(ctx context.Context, err error) error {
	if errors.Is(err, agenttool.ErrTaskLost) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	agent := "agent " + strconv.Quote(r.agentName())
	// An HTTP refusal is no typed error of the client's.
	is := func(typed error, status string) bool {
		return errors.Is(err, typed) || strings.Contains(err.Error(), "unexpected HTTP status: "+status)
	}
	var refusal *a2a.Error
	switch {
	case errors.Is(err, errUnrecorded):
		return worded{"the task of " + agent + " " + err.Error(), err}
	case is(a2a.ErrUnauthenticated, "401"):
		return worded{agent + " refused the message: this program is not signed in to it", err}
	case is(a2a.ErrUnauthorized, "403"):
		return worded{agent + " refused the message: this program is not allowed to do that", err}
	case errors.As(err, &refusal):
		return worded{agent + " refused the message: " + refusal.Error(), err}
	}
	return worded{agent + " could not be reached: " + unaddressed(err), err}
}

// unaddressed is err's text without the agent's address, whose query may
// hold a credential.
func unaddressed(err error) string {
	text := err.Error()
	if ue := (*url.Error)(nil); errors.As(err, &ue) {
		text = strings.ReplaceAll(text, strconv.Quote(ue.URL), "its address")
	}
	return text
}

// outcome folds task events into a final view of the task.
type outcome struct {
	taskID    a2a.TaskID
	contextID string
	state     a2a.TaskState
	status    *a2a.Message
	message   *a2a.Message
	artifacts []*a2a.Artifact
	// held is whether the task's last status said it is held open for
	// work the agent left running ([fronta2a.MetaHeld]). That status's
	// message says what the task waits on and is no answer, so it is
	// not kept as status.
	held bool
	// heldID is the ID of the last held status's message, and heldNew
	// says the event just absorbed was a held status with another one: a
	// new report's end (report.go). reportedLen is how much of each
	// artifact's text a report took.
	heldID  string
	heldNew bool
	// said is the message to the caller ([fronta2a.MetaMessage]) the event
	// just absorbed brought, nil for none, and saidID the last one's ID
	// (hear).
	said   *a2a.Message
	saidID string
	// heldOn is the last held status's [fronta2a.MetaHeld] object, what
	// it says the task waits on.
	heldOn      map[string]any
	reportedLen map[a2a.ArtifactID]int
	// reportedParts is how many parts of each artifact that are not text
	// a report carried, and gained what the last report took, as the
	// report's artifacts.
	reportedParts map[a2a.ArtifactID]int
	// reportedSig is a fingerprint of the text and of the parts that are
	// not text a report carried of each artifact (keyed by its ID and
	// "/text" or "/parts"), which tells a replaced artifact from a grown
	// one.
	reportedSig map[a2a.ArtifactID]string
	gained      []map[string]any
	// everHeld says a held status was seen: the reports then end at held
	// statuses and nowhere else. Until then they are timed: unreported is
	// when the artifacts first gained something no report carried, zero
	// when they have not, and grown when they last did.
	everHeld          bool
	unreported, grown time.Time
	// partial says the call has handed its task back or has reported: the
	// answers up to the last boundary are with the reports or the call's
	// first result, so the final result is what came since (result,
	// answer), not the task's whole text. quiet says the call has
	// returned and nobody reads the progress text any more.
	partial bool
	quiet   bool
	// streamed is the artifact text so far, grown chunk by chunk so
	// progress updates do not re-join every artifact; a replaced
	// artifact marks it for a rebuild.
	streamed    strings.Builder
	streamedIDs map[a2a.ArtifactID]bool
	rebuild     bool
	// recordErr is a failure to write the Callee record after the task
	// answered.
	recordErr error
}

// answered readies o for the agent's reply to an answer sent on the
// same task: the state and status are the reply's.
func (o *outcome) answered() {
	o.state = ""
	o.status = nil
}

// absorb applies one event and reports whether it was final.
func (o *outcome) absorb(ev a2a.Event) bool {
	o.heldNew, o.said = false, nil
	info := ev.TaskInfo()
	if info.TaskID != "" {
		o.taskID = info.TaskID
	}
	if info.ContextID != "" {
		o.contextID = info.ContextID
	}
	switch e := ev.(type) {
	case *a2a.Message:
		o.message = e
		return true
	case *a2a.Task:
		o.state = e.Status.State
		// The progress text is built anew from a snapshot.
		o.rebuild = !o.quiet
		if o.hear(e.Status) {
			// What the task waits on, if anything, it still waits on.
			o.status = nil
		} else if o.held = isHeld(e.Status); o.held {
			o.status = nil
			o.noteHeld(e.Status.Message)
		} else {
			o.status = e.Status.Message
		}
		o.artifacts = e.Artifacts
		// A task waiting on input or credentials is as far as the call
		// follows it: a poll that met either would ask again forever.
		return settled(e.Status.State)
	case *a2a.TaskStatusUpdateEvent:
		o.state = e.Status.State
		if o.hear(e.Status) {
			return e.Final
		}
		if o.held = isHeld(e.Status); o.held {
			o.noteHeld(e.Status.Message)
		} else if e.Status.Message != nil {
			o.status = e.Status.Message
		}
		return e.Final
	case *a2a.TaskArtifactUpdateEvent:
		o.artifact(e)
	}
	return false
}

// settled is whether a task in state is as far as a call follows it.
func settled(state a2a.TaskState) bool {
	return state.Terminal() || state == a2a.TaskStateInputRequired || state == a2a.TaskStateAuthRequired
}

// isHeld reports whether status is a working task's that says the task
// is held open for work its agent left running.
func isHeld(status a2a.TaskStatus) bool {
	if status.State != a2a.TaskStateWorking || status.Message == nil {
		return false
	}
	_, ok := status.Message.Metadata[fronta2a.MetaHeld]
	return ok
}

func (o *outcome) artifact(e *a2a.TaskArtifactUpdateEvent) {
	if e.Artifact == nil {
		return
	}
	if len(e.Artifact.Parts) > 0 {
		o.grow()
	}
	// Parts are always copied: the event's slice belongs to the SDK
	// and a later append must not write into its backing array.
	cp := *e.Artifact
	cp.Parts = append(a2a.ContentParts(nil), e.Artifact.Parts...)
	for i, a := range o.artifacts {
		if a.ID == e.Artifact.ID {
			if e.Append {
				a.Parts = append(a.Parts, cp.Parts...)
				// Once the call has returned nobody reads the progress text.
				if !o.quiet {
					if i == len(o.artifacts)-1 {
						o.stream(a.ID, partsText(cp.Parts))
					} else {
						// Text for an earlier message goes before the later ones.
						o.rebuild = true
					}
				}
			} else {
				*a = cp
				o.rebuild = !o.quiet
			}
			return
		}
	}
	o.artifacts = append(o.artifacts, &cp)
	if !o.quiet {
		o.stream(cp.ID, partsText(cp.Parts))
	}
}

// grow notes that the artifacts gained something.
func (o *outcome) grow() {
	o.grown = time.Now()
	if o.unreported.IsZero() {
		o.unreported = o.grown
	}
}

// stream adds text of the artifact id to the streamed progress text:
// separate assistant messages, which are separate artifacts, are kept
// apart by a blank line, as a local child agent's messages are
// (tools/agent), and the chunks of one artifact are joined as they are.
func (o *outcome) stream(id a2a.ArtifactID, text string) {
	if text == "" {
		return
	}
	if !o.streamedIDs[id] {
		if o.streamed.Len() > 0 {
			o.streamed.WriteString("\n\n")
		}
		if o.streamedIDs == nil {
			o.streamedIDs = map[a2a.ArtifactID]bool{}
		}
		o.streamedIDs[id] = true
	}
	o.streamed.WriteString(text)
}

// progress returns the artifact text streamed so far, for updates
// during a task: the text of each artifact, a blank line between one
// and the next.
func (o *outcome) progress() string {
	if o.rebuild {
		o.streamed.Reset()
		o.streamedIDs = nil
		for _, a := range o.artifacts {
			o.stream(a.ID, partsText(a.Parts))
		}
		o.rebuild = false
	}
	return o.streamed.String()
}

// text returns the agent's answer: the final message, else the status
// message, unless its text is a note (noted), else the artifacts, a blank
// line between one and the next (see artifactText).
func (o *outcome) text() string {
	if s := o.finalText(); s != "" {
		return s
	}
	return o.artifactText()
}

// artifactText is the text of the task's artifacts: each artifact is one
// assistant message of the agent, so a blank line separates one that has
// text from the next, as a local child agent's messages are separated
// (tools/agent) and as progress reads; the chunks of one artifact are
// joined as they are.
func (o *outcome) artifactText() string {
	var b strings.Builder
	for _, a := range o.artifacts {
		s := partsText(a.Parts)
		if s == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(s)
	}
	return b.String()
}

// cut reports whether the status message says the answer was cut
// short, front/a2a's MetaIncomplete, and the reason it names.
func (o *outcome) cut() (string, bool) {
	if o.status == nil {
		return "", false
	}
	details, ok := o.status.Metadata[fronta2a.MetaIncomplete].(map[string]any)
	if !ok {
		return "", false
	}
	reason, _ := details["reason"].(string)
	if reason == "" {
		reason = string(openresponses.IncompleteReasonMaxOutputTokens)
	}
	return reason, true
}

// stopped is the cause of the stop a completed task's status reports
// ([fronta2a.MetaStopped]) and what the agent had got to, its
// "partial", which a server sends when the agent gave no answer and an
// older server never sends: partial says whether it did.
func (o *outcome) stopped() (cause, text string, partial, ok bool) {
	if o.status == nil {
		return "", "", false, false
	}
	m, found := o.status.Metadata[fronta2a.MetaStopped].(map[string]any)
	if !found {
		return "", "", false, false
	}
	cause, _ = m["cause"].(string)
	text, partial = m["partial"].(string)
	return cause, text, partial, cause != ""
}

// noted reports whether the status's text is a note beside the answer and
// not the answer, front/a2a's MetaWatchEnded.
func (o *outcome) noted() bool {
	if o.status == nil {
		return false
	}
	noted, _ := o.status.Metadata[fronta2a.MetaWatchEnded].(bool)
	return noted
}

// NoAnswerError is returned when the remote agent's task completed with
// no answer because its run stopped, at its turn limit for one
// ([fronta2a.MetaStopped]): the call fails where an empty answer, or
// the preamble the agent wrote before a call, would tell the model
// nothing of the stop. A server that says what the agent had got to
// (MetaStopped's "partial") marks a task with no answer whatever text
// it holds; from an older server, which sends only the cause, a task
// with neither text nor files is one, and a stopped task with text is
// the agent's answer and no error. The text is tools/agent's for a
// local child that stops so, the partial work included.
type NoAnswerError struct {
	// Agent is the remote agent's name: its card's, or the tool's name
	// for a tool made without a card.
	Agent string
	// Cause is the agentturn.StopCause the remote reported.
	Cause string
	// Partial is what the remote agent had got to, as the remote
	// reported it: tools/agent's PartialWork of its runs, its last text
	// bounded and the calls it made after it. It is empty from a server
	// that does not report it.
	Partial string
}

func (e *NoAnswerError) Error() string {
	name := "the agent"
	if e.Agent != "" {
		name = fmt.Sprintf("agent %q", e.Agent)
	}
	text := fmt.Sprintf("%s stopped (%s) without a final answer", name, e.Cause)
	if e.Partial != "" {
		text += "\n\n" + e.Partial
	}
	return text
}

// info is the [TaskInfo] of the task as last seen.
func (o *outcome) info() TaskInfo {
	return TaskInfo{TaskID: o.taskID, ContextID: o.contextID, State: o.state, RecordErr: o.recordErr}
}

// task is the task as last seen, for a detached call's end: its state,
// its status message, or the agent's closing message when the agent
// answered with a message, and its artifacts; nil when the agent named
// no task.
func (o *outcome) task() *a2a.Task {
	if o.taskID == "" && o.message == nil {
		return nil
	}
	status := o.status
	if o.message != nil {
		status = o.message
	}
	return &a2a.Task{ID: o.taskID, ContextID: o.contextID, Status: a2a.TaskStatus{State: o.state, Message: status}, Artifacts: o.artifacts}
}

// finalText is the text of the final message or of the status message
// when it is answer and no note (noted), not the artifacts' (text falls
// back to them).
func (o *outcome) finalText() string {
	if o.message != nil {
		if s := partsText(o.message.Parts); s != "" {
			return s
		}
	}
	if o.status != nil && !o.noted() {
		return partsText(o.status.Parts)
	}
	return ""
}

// answerAfter joins the answers that came since the last boundary,
// early, and the final message's text: the final message is normally the
// last of those answers, so it is not repeated when early ends with it;
// otherwise it follows after a blank line.
func answerAfter(early, final string) string {
	final = strings.TrimSpace(final)
	switch {
	case early == "":
		return final
	case final == "" || strings.HasSuffix(early, final):
		return early
	}
	return early + "\n\n" + final
}

// answer is the text of the agent's answer: a call that handed its task
// back or reported has given the answers up to its last boundary, and the
// answer is what came since, with the final message (early is that text,
// taken once by result); any other call's is text.
func (o *outcome) answer(early string) string {
	if !o.partial {
		return o.text()
	}
	return answerAfter(early, o.finalText())
}

func (o *outcome) result() (agenttool.Result, error) {
	res := agenttool.Result{Details: o.info()}
	if o.message != nil && o.state == "" {
		// A bare message reply, no task.
		res.Output = output(o.text(), o.fileParts())
		return res, nil
	}
	early := ""
	if o.partial {
		early = o.sinceReport()
	}
	switch o.state {
	case a2a.TaskStateCompleted:
		text := o.answer(early)
		if reason, ok := o.cut(); ok {
			// The remote agent's answer was cut at its model's output
			// limit: the parent's model is told, as tools/agent tells
			// it of a local child's (#314).
			if text != "" {
				text += "\n\n"
			}
			text += fmt.Sprintf("[the agent's answer was cut short at its model's output limit (%s)]", reason)
		}
		files := o.fileParts()
		if cause, partial, told, ok := o.stopped(); ok && (told || text == "" && len(files) == 0) {
			// The remote agent's run stopped with no answer: the call
			// fails in tools/agent's words for a local child's, with
			// what the agent had got to when the server says.
			if early != "" && !strings.Contains(partial, early) {
				// What the call has not yet given is not lost.
				partial = answerAfter(early, partial)
			}
			return res, &NoAnswerError{Cause: cause, Partial: partial}
		}
		if o.noted() {
			// After the test for no answer, which the note is not.
			if text != "" {
				text += "\n\n"
			}
			text += partsText(o.status.Parts)
		}
		res.Output = output(text, files)
		return res, nil
	case a2a.TaskStateInputRequired, a2a.TaskStateAuthRequired:
		ire := &InputRequiredError{TaskID: o.taskID, ContextID: o.contextID, Message: o.answer(early), waiting: waitingOn(o.taskID, o.status), credentials: o.state == a2a.TaskStateAuthRequired}
		if o.status != nil {
			escalated, _ := o.status.Metadata[fronta2a.MetaEscalatedCalls].([]any)
			ire.escalated = len(escalated) > 0
			ire.asked = map[string]bool{}
			for _, e := range escalated {
				m, _ := e.(map[string]any)
				id, _ := m["call_id"].(string)
				ire.asked[id] = true
			}
		}
		return res, ire
	case a2a.TaskStateCanceled:
		if early != "" {
			// The answers not yet given come before the cancellation.
			return res, fmt.Errorf("%s\n\n%w", early, ErrAgentCanceled)
		}
		return res, ErrAgentCanceled
	case a2a.TaskStateRejected:
		text := o.answer(early)
		if filtered := (!o.partial && text == fronta2a.FilteredText) || (o.partial && o.finalText() == fronta2a.FilteredText); filtered {
			// The remote model's provider refused: its refusal is in the
			// task's artifacts, and the parent's model reads why (#314).
			refusal := early
			if !o.partial {
				refusal = o.artifactText()
			}
			text = fronta2a.FilteredText
			if refusal != "" {
				text += ": " + refusal
			}
		}
		return res, fmt.Errorf("the agent rejected the task: %s", text)
	case a2a.TaskStateFailed:
		return res, fmt.Errorf("the agent's task failed: %s", o.answer(early))
	}
	if o.state == "" {
		return res, errors.New("the agent gave no answer")
	}
	return res, errors.New("the agent stopped before it finished its task")
}

// fileParts converts file parts of the artifacts into content parts, as
// front/a2a converts a caller's ([fronta2a.FileContent]).
func (o *outcome) fileParts() openresponses.Contents {
	var out openresponses.Contents
	for _, a := range o.artifacts {
		for _, p := range a.Parts {
			fp, ok := p.(a2a.FilePart)
			if !ok {
				continue
			}
			if c := fronta2a.FileContent(fp); c != nil {
				out = append(out, c)
			}
		}
	}
	return out
}

func output(text string, files openresponses.Contents) openresponses.FunctionCallOutputData {
	if len(files) == 0 {
		return openresponses.FunctionCallOutputData{Text: text}
	}
	parts := openresponses.Contents{&openresponses.Text{Text: text}}
	return openresponses.FunctionCallOutputData{Parts: append(parts, files...)}
}

// partsText mirrors front/a2a's partsText; change both together.
func partsText(parts a2a.ContentParts) string {
	var b strings.Builder
	for _, p := range parts {
		if t, ok := p.(a2a.TextPart); ok {
			b.WriteString(t.Text)
		}
	}
	return b.String()
}

// functionName turns a card name into a function name: lowercase, with
// runs of anything but letters, digits and underscores collapsed to one
// underscore.
func functionName(name string) string {
	var b strings.Builder
	underscore := false
	for _, r := range strings.ToLower(name) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			underscore = false
		default:
			if !underscore && b.Len() > 0 {
				b.WriteByte('_')
			}
			underscore = true
		}
	}
	return strings.TrimSuffix(b.String(), "_")
}

func describe(card *a2a.AgentCard) string {
	var b strings.Builder
	b.WriteString(strings.TrimSpace(card.Description))
	if len(card.Skills) > 0 {
		b.WriteString("\nSkills:")
		for _, s := range card.Skills {
			b.WriteString("\n- ")
			b.WriteString(s.Name)
			if s.Description != "" {
				b.WriteString(": ")
				b.WriteString(s.Description)
			}
		}
	}
	return b.String()
}

var (
	_ agenttool.Tool       = (*remote)(nil)
	_ agenttool.Sequential = (*remote)(nil)
)
