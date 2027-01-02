// Package a2a is the serve side of A2A for agentturn: it exposes an
// agentturn.Config as an A2A agent through the a2a-go SDK, so a loop can
// be a peer of any A2A caller. The consume side, a remote A2A agent as a
// agenttool.Tool, is the tools/a2a module; together they let an agent behind
// A2A be a component of another agent and the reverse.
//
// [Executor] implements a2asrv.AgentExecutor. Each message/send runs the
// loop once, on an agentturn.Agent seeded with the transcript stored
// for the message's context ID, writes what it says to the task, and
// ends the task from the run's reason: completed, canceled, failed or, when the model called a tool the caller owns,
// input-required with the pending function_call items on the status
// message. A run a guard stopped
// (agentturn.StopGuard) with no answer (agentturn.RunEnd.Answer) is a
// refusal: the task ends rejected, with [RefusedText] as its status
// message, rather than completed or failed, whichever hook the guard
// is on, ShouldStopAfterTurn after a turn that only called tools
// included, and OutputGuard withholding the message it was given,
// after a message of the same response it let through or not, which
// is no answer (agentturn.RunEnd.Withheld). The
// guard's error is not sent, since its text may carry the rule a
// caller could phrase around; the host has it on RunEnd.Err and in the
// record. A run the model's provider stopped with its content filter
// (agentturn.StopContentFilter) is refused the same way, with
// [FilteredText] as the status message; the agent ran none of the
// refused response's calls. Unlike a guard's error, the model's refusal
// text is the caller's to read: it is in the task's artifacts with the
// rest of the message, with or without an OutputGuard. A run whose answer the model's output limit
// cut short (agentturn.StopMaxOutputTokens) completes the task with the
// cut text, which is the agent's answer, and its status message carries
// [MetaIncomplete], the response's incomplete_details: A2A has no state
// for a partial answer, and failed would have a caller retry or re-plan
// over an answer it has. A run that stopped short for another cause of
// its own, its turn limit (agentturn.StopMaxTurns) for one, completes
// the task too, with the text the agent had written if any, and its
// status message carries [MetaStopped] with the cause and, when the
// agent gave no answer, what it had got to ("partial"): a completed task
// so marked is an agent that gave no answer, not an empty answer nor
// the preamble it wrote before a call, and tools/a2a fails its call on
// one as tools/agent fails a local child's, with the same account of
// its partial work.
//
// An artifact is what a run answers with. The text the model writes before
// a tool of its own is run is progress: each message is that of a working
// status, with no metadata but its origin ([WithOrigins]), and no artifact. Everything else the model says
// is an artifact, one a message, written whole: by the model's next turn
// when no tool ran, or when the run ends, so the words before a call put to
// the caller are kept, and the messages a run that failed had completed. A
// message an abort or a failed stream cut off is no answer and is not sent,
// and an aborted run writes no more artifacts. A completed status always has
// a message, its text the last answer's and with no part where there is
// none, so a caller that follows the stream does not keep the progress for
// the answer.
//
// Under a configuration with an OutputGuard a message is taken from what the
// guard left when the message completes: the original text of a message the
// guard replaced, or stopped the run on, never enters the task.
//
// A run that a terminating tool result stopped
// (agentturn.StopTerminate or agentturn.StopPartialTerminate) is how a
// handoff ends the sender's part. [WithHandoff] is asked for the
// receiver's configuration, which the executor sets on the task's
// agent before continuing it, so the receiver answers within the same
// task, its text written as the sender's was, and the record holds
// both runs, the receiver's under a trigger of kind "handoff" naming
// the sender. The agent attributes each reasoning item to the model
// that produced it, so the receiver's requests leave out the sender's
// when the two run different models (agentturn.ReasoningModels).
// Without the option, or when it declines, a terminating stop with no
// answer completes the task with the text of the last output of a call
// whose result set Terminate, the answer the tools gave on the model's
// behalf; a sibling's output, or a blocked or failed call's, is not
// taken for it. The handoff lasts for the task: [WithStart] or
// [WithTransfers] picks the configuration the conversation's next task
// starts under, and without either the task starts under the
// executor's own.
//
//	exec := a2a.New(cfg)
//	handler := exec.RequestHandler()
//	mux.Handle("/invoke", a2asrv.NewJSONRPCHandler(handler))
//	mux.Handle(a2asrv.WellKnownAgentCardPath, a2asrv.NewStaticAgentCardHandler(a2a.AgentCard(ctx, cfg, url, version)))
//
// A program that serves until it is stopped takes a [Server] instead, over a
// [FileStore] when it serves the same conversations again: the endpoint and the
// card behind the program's [Authenticator], and a Close that ends the runs and
// waits for their records.
//
//	store, err := a2a.OpenFileStore(dir)
//	srv, err := a2a.NewServer(cfg, a2a.ServerOptions{Version: version},
//		a2a.WithConversationStore(store), a2a.WithAuthenticator(auth), a2a.WithRecorderFor(record))
//	srv.Mount(mux)
//	// and when the program stops
//	err = srv.Close(ctx)
//	err = store.Close()
//
// The card declares the metadata this package adds to A2A as an
// extension ([ExtensionURI]) the agent does not require.
//
// # Caller-owned tools
//
// A caller that executes some tools itself declares them on its message
// under [MetaCallerTools] as Open Responses function tools. They are
// offered to the model alongside the agent's own tools, and a
// BeforeToolCall defers every call to one of them, so the loop ends the
// run with ReasonInputRequired and the pending calls listed. The task
// enters input-required and the status message carries those
// function_call items as data parts. The caller answers by sending a
// message for the same task whose data parts are the function_call_output
// items, one per pending call and nothing else, and the run continues
// from there. A message never carries a function_call: a call is the
// agent's to make, and one is refused as invalid params. Nor may it
// declare a tool named as one the agent offers, or one the route
// [WithTransfers] gives takes for a handoff, whose calls the caller
// would answer in the agent's place. A nested call a tool makes to a
// caller-owned tool is blocked: the caller answers only the calls the
// model made. The transcript in the [ConversationStore] holds the
// unanswered calls in the meantime, which is the invariant the root
// package documents for an input-required boundary. A2A's
// input-required state and agentturn's ReasonInputRequired are the
// same thing seen from the two sides.
//
// The caller answers exactly the calls to the tools it owns: those its
// message declared and those the executor's [WithCallerTools] gave
// every caller. A call to one of the agent's own tools is never handed
// to it, its answer taken as the tool's output, whichever hook holds
// the call. When the agent's BeforeToolCall defers such a call, as a
// policy that asks a person does, the question goes to the serving
// side: the call is put to Config.ToolElicitor with agentturn.Ask,
// the call on the elicitor's context for agentturn.AskedCallFrom, and
// the person's accept runs the tool while their decline refuses the
// call, both recorded as decided by the decider the answer names, or
// "human" when it names none. Without an elicitor, or
// with no answer, the call is refused with a reason saying it cannot
// be handed to the caller, and the model sees that reason as the
// call's output. The task therefore never goes input-required on a
// call of the agent's own, and a transfer the hook held becomes a
// handoff only when the person lets it run. A stored conversation that
// nonetheless holds a pending call to a tool the agent offered when it
// made the call and the caller does not own, left by an older release
// or seeded, is not the caller's to answer: the call is dropped when
// the conversation is loaded, so the next message goes on without it,
// and a message that answers
// it is refused as invalid params. Which configuration made a call is
// what the conversation up to it starts under, as [WithStart] or the
// route of [WithTransfers] picks it, the executor's own without either;
// a call that configuration did not offer, or whose name the caller
// owns under [WithCallerTools] or its declaration, stays the caller's,
// since a receiver of a handoff without the agent's tool of that name
// offered the caller's and the sender's deferred call to it is the
// caller's whichever agent answers next. The question is put from the
// hook, before any call of the batch runs, so the batch waits on the
// person as it would on any hook; before this, a deferral ended the
// run instead.
//
// # Recording
//
// [WithRecorderFor] attaches a record to each conversation: it is
// handed every task's agent, with the context ID, before the run
// starts, and subscribes what writes the conversation's session. The
// subscriber sees every event in step with the run, before the
// executor relays it, and its failure fails the task; a record that
// cannot be opened fails the send before any task exists. The
// transcript still comes from the [ConversationStore], so the store is
// the conversation's source and the session its record. After a kill,
// Recover of package
// agentturn/session/a2arecord puts the turn that was cut back into a
// [FileStore] from its conversation's session.
//
// # Calls a cut run leaves
//
// A run that fails or is aborted can leave calls without an output. The
// executor answers them through the agent before it stores the
// conversation: [agentturn.OutcomeUnknown]'s words for one that had
// been handed to its tool, and for one that had not, that it did not
// run; behind the outputs, the notes that waited on the calls, that of
// a response cut off among them. The next message reads all of it. It
// does so with a further run of the agent, which calls no model and no
// tool, asks neither BeforeToolCall nor BeforeRelease, and ends at
// once, stopped. Whatever records the conversation or counts runs sees
// that run: the outputs are on its record, each call decided by
// "policy" and no person. The caller sees none of it: the task ends as
// the cut run did. Should the record refuse that run, or hang on it for
// more than a few seconds, the conversation is stored with the same
// outputs all the same, and the record may lack them.
//
// # Authentication
//
// The package ships no authentication: the program's [Authenticator]
// decides who sent a request, from credentials it issues, and names the
// scheme the card declares. [WithAuthenticator] names a principal on
// every call and makes each task and conversation its creator's. [Executor.Interceptor], which
// [Executor.RequestHandler] installs, authenticates every call of the
// A2A handler from its metadata, on every method and transport, and
// refuses one it does not accept before it reaches the executor or the
// task store, so an unauthenticated message naming a task leaves that
// task as it was. It refuses, as task not found, a call about a task or
// conversation another principal owns, or a stored conversation whose
// owner was lost, and it does not serve tasks/list. The executor runs no
// task for a call that did not pass the interceptor. Each task's run is prompted under the trigger
// {Kind: "a2a", Ref: principal}, so the record says who asked. With no
// authenticator it is {Kind: "a2a"}: a message over A2A is never a person's
// by the context its handler is called with, and a host that knows a caller
// to be the person's own client puts another trigger on the context its
// [RecorderFor] returns, for the runs a message starts.
// [Executor.Handler] answers an HTTP request early with 401;
// [Executor.Secure] declares the scheme on the card, which is served
// apart, unauthenticated, so a caller can learn it. TLS is the
// deployment's.
//
// # Escalation
//
// [WithEscalation], which requires [WithAuthenticator], changes who
// answers the agent's own policy: a call of the agent's own tool its
// BeforeToolCall defers is put to the caller, not to
// Config.ToolElicitor. The task enters input-required with the call
// among the status message's data parts and the policy's reason as text
// and under [MetaEscalatedCalls], and the caller answers with an
// [Approval] data part on a message for the same task, beside the
// outputs of any calls to its own tools. Only the calls the policy
// deferred in that task may be approved, and an approval runs the call
// as the policy decided it, its rewrite of the arguments, which the
// question shows, and its note included, unless the agent's
// Config.BeforeRelease, which reads the rules in force when the answer
// arrives, says it may no longer run. A call the policy held only
// beside an asked one is not put to the caller; the policy releases it
// with the caller's answers, whatever they are: a refusal refuses the
// call asked about alone and the calls held beside it run, as they do
// when a person declines in the primary's loop (a plain refusal there
// refuses its own call only; an answer that ends the turn refuses the
// rest, and a caller's refusal does not). The executor holds a call
// so itself when the policy does not: a hook that decides each call
// alone lets a call run that the model made after one the caller is
// asked about, in the same response, and that call would run ahead of
// the one before it. The hold is for that order, not for the caller's
// answer: the call is released with the answers whether the caller
// accepted the asked call or refused it, and refused only when an
// answer ends the turn. Such a call, which the hook allowed or did not
// decide, waits beside the asked one with the decision the hook gave
// it, its rewrite and its note kept. A call allowed before the asked one in the response runs
// at once, a blocked call is blocked at once, and a nested call is
// never held. The run the answer resumes is under the caller's principal,
// and the caller's note reaches the model as the caller's words, in the
// user's voice, never as the serving side's instructions. Who decided
// is recorded as nobody, unless the host lets the principal name a
// decider with [WithChosenBy], when [Approval.By] is taken and a rule's
// or another model's note is a developer message; an approval naming a
// decider otherwise is refused. It is for a headless agent nobody
// watches, whose caller's human plane should decide; without it each
// system's policy is its own.
//
// # Cancel
//
// tasks/cancel on a task with a run in flight aborts the run, and the
// task ends canceled. A task its last run left input-required has no
// run (an agent kept parked for it, below, has its tasks ended and its
// record let go of first): its calls are pending in the conversation, the caller's own and
// those put to it under [WithEscalation], and a caller that gives the
// task up no longer asks for them. The cancel settles them before the
// task ends canceled, while the conversation waits on the task
// ([WaitingStore]): each call the task's status message listed is
// refused with agentturn.Refuse, its output saying "the caller
// <principal> canceled the task, so this call was not run", and the
// answer's reason the same. The refusal is a run of the conversation's
// agent, which what [WithRecorderFor] attached records, under the
// caller's trigger {Kind: "a2a", Ref: principal} and naming nobody as
// the decider, as an [Approval]'s refusal does, so a session recorder
// writes each as the caller's refusal of the held call, with that
// reason. The run ends without calling the model, since nobody asks for
// the work; a call the policy held beside an asked one does not run.
// The [ConversationStore] then holds no unanswered call, the calls put
// to the caller are forgotten, and the conversation's next message
// starts clean, the model reading the refusals with it. A late answer
// to a settled call is refused as invalid params. A failure to record
// fails the cancel, as it fails a task. The settlement does not depend
// on the cancel's request, so a caller that sends the cancel and hangs
// up still has the calls settled.
//
// A run lets go of its record and of the conversation before it writes
// the task's final status, so a cancel sent as soon as the caller sees
// input-required finds no run and settles; a cancel that comes before
// the status reaches the SDK settles too, since the conversation waits
// on the task by then. One that comes earlier still, once the run stopped
// for the caller's answer and before it let go, marks the task canceled,
// waits for the run and settles what it left. Once the run has ended with an
// answer the task completes, though it may not say so yet: the cancel comes
// too late, and its caller gets a2a.ErrTaskNotCancelable. One that came as the
// run was answering stands: the task is canceled, and the answer, which the
// record has, stays in the conversation. a2a-go v0.3.15 hands a cancel
// that arrives while it holds the finished execution to that execution, whose
// result is already input-required (the TODO in its local manager's
// handleCancelWithConcurrentRun), and answers a2a.ErrTaskNotCancelable for a
// task that still waits: the handler [Executor.RequestHandler] builds then
// asks it again, so the task ends canceled. One built with a2asrv.NewHandler
// does not, and its caller has to send the cancel again; use RequestHandler.
// The settlement needs nothing the process held, so a cancel after a restart
// settles the task the old process left, from the task the
// [ConversationStore] names as waited on ([WaitingStore]) or, under a
// store that keeps none, from the calls the task's status listed. A
// cancel from a principal that does not own the task, or may not write its
// conversation, is refused as not found and writes nothing. A second
// cancel finds the task canceled and settles nothing. The cancel holds
// the conversation as a task does, so it never settles while a task
// runs: when another task is in flight on the conversation, that task
// answers the calls or lists them as its own, and the cancel settles
// nothing. Nor does it when a later task has moved the conversation on:
// a message that answered the calls, or one that answered none of them
// and so listed them again under its own task, leaves them that task's
// to answer or cancel. A message on the task that was on its way when
// the cancel came, let through before the task was canceled, does not
// run: the task stays canceled. One that comes while the cancel settles the
// calls waits for it, and ends the same way.
//
// # One task per conversation
//
// A context ID runs one task at a time, so a conversation's store and
// its record never see two runs at once. A message on a context ID
// with a task in flight is refused at once with [ErrConversationBusy],
// wrapped with a2a.ErrInvalidRequest and naming the task
// ([DetailBusyTask]), rather than queued: the caller
// sends again once the task has ended, the answers to an
// input-required task among them, and a served agent whose tool sends
// to its own conversation gets the error rather than waiting on
// itself.
//
// [WithDeliverWhileBusy] lets a caller steer a working task: a message
// that names the task, which [Executor.RequestHandler]'s handler hands
// to the running agent as a delivery under the caller's trigger, its
// text and files only, answering with the task, which runs on until
// the delivery is taken. A message naming only the context is still
// refused, and the conversation still runs one task at a time.
// tools/a2a's Steer sends one.
//
// # The agent's tasks
//
// Under a configuration that takes tasks (agentturn.Config.Tasks,
// agenttool RFC 0002) a call may answer at once and hand back work that
// ends later, whose end the agent delivers as a late result, starting a
// run of its own when it is idle. The executor makes an agent for each
// A2A task and lets go of it when that task ends (a task that stops for
// input may keep it, below), so the A2A task is what waits: after a run that ended with an answer it stays working
// while the agent's tasks are in motion (agentturn's
// Agent.WaitForTasks), each run a late result starts is the task's,
// relayed, recorded and stored as the first, and the last run's answer
// is the task's. While it waits the task's status says so: a working
// status whose message carries [MetaHeld], with how many tasks it waits
// on, so a caller can wait, cancel, or, as tools/a2a does where its
// harness takes tasks, return from its own call and follow the task in
// the background. The status is written again after each run a late
// result starts that ends while other tasks of the agent remain, the
// run's answer already in the task's artifacts, also when several
// results arrive together and their runs end at once: each such status
// ends one answer of the agent, so a caller that follows the task reads
// the answers as they come, as tools/a2a does, and not only the task's
// last. A cancel of the task ends the wait and aborts a run in
// flight, and under [WithDeliverWhileBusy] a steer delivered meanwhile
// is taken at once, by a run of the task, which then waits again. Work
// that never ends, a server a tool started, holds the task working
// until the caller cancels it.
//
// Under [WithHoldForWatches] a watched source whose events may start a
// run (agentturn's Agent.Watch, with consent) holds the task the same way
// (Agent.WaitForWatches): the run an event starts is the task's, its
// answer in the task's artifacts, and a new held status follows it, its
// [MetaHeld] counting what is watched. The task ends once the agent's
// tasks and those watches have, and its completed status's text is then a
// line saying which watches ended and why, marked [MetaWatchEnded], the
// answer being in the artifacts. An event handed over before the
// message's own run, by a source [RecorderFor] watched, starts none, under
// the option or not (agentturn.WithHostFirstRun): that run reads it. A
// host ends the watches with Agent.EndWatches; a cancel of the task ends
// them as it ends the tasks. The task does not wait on the watches after a
// terminating result nobody handed off from, since the agent starts no run
// for an event after one. A task that stops input-required with such
// a watch open is parked as one with tasks running is, the events that
// arrive meanwhile read by the answer's run; when it is not parked, or
// the park ends, so do its watches.
//
// When the task ends completed, canceled, failed or rejected, the
// agent's tasks are closed (agentturn's Agent.CloseTasksFunc): one still
// running is cancelled with the reason "session closed", which its record
// says, and one of another owner, a server's, is left running unless
// [WithEndedTasks] names it, as work given an agent of the agent's own is
// to be. No late result is delivered for either, since the agent goes with
// the task. An abort leaves the agent's tasks to that close,
// whatever the configuration's KeepTasksOnAbort says, so none of them
// queues a late result for a run the agent never has.
//
// A task that stops input-required has not ended, and the work a call
// started beside the one put to the caller goes on. While the agent has
// tasks running, or late results still to deliver, it is parked under
// the A2A task: kept with its tasks, its record and its run's context,
// and no run starts, a late result waiting for the one that answers.
// The message that answers the task resumes that agent, under its own
// trigger and principal and with the tools it declares; [RecorderFor]
// is not called again. The agent keeps its configuration, what
// RecorderFor set on it included, and the run keeps the values of the
// first request's context, and of the one RecorderFor returned: only
// the trigger and the principal are the answering message's. A host
// that needs fresh credentials reads them elsewhere, and a change of
// model, or of what [WithStart] picks, made in between applies to the
// next task. That context carries no deadline of a request.
//
// A message that does not answer the pending calls, or that is refused,
// leaves the agent parked, whichever task it names. The park ends,
// closing the tasks as above and then letting go of the record, at a
// cancel of the task, when a message of another task of the
// conversation is taken, or a cancel of one settles its calls, when the
// context [RecorderFor] returned ends, after the bound [WithParkedFor]
// sets ([DefaultParkedFor] when not given), counted from the question,
// or at [Executor.Close]. A cancel of the task waits for a conversation
// that another holds, so as to end its own park, and a message that
// comes while the bound, the context or Close is ending a park waits
// for it to finish. After it the conversation still waits on the answer,
// which a new agent takes from the stored conversation, as after a
// restart. A task whose work finishes while its agent is parked has its
// result read by the answer's run; when the park ends any other way the
// result is lost.
//
// The parked agent is held in memory and does not survive a restart, and
// with several replicas the answer must reach the one that asked:
// another answers it as after a restart, while the park runs to its
// bound. No agent is kept with nothing in motion, with [WithParkedFor]
// under 0, with as many parked as [WithMaxParked] allows, or once the
// executor is closed: what the calls started is then closed with the
// question.
//
// # Telling the caller
//
// A tool of the served agent says something to its caller in the middle of
// the work with [Tell], and the agent goes on: the message is on a working
// status marked [MetaMessage], which tools/a2a delivers as an event of its
// own. It is no part of the answer and is not stored in the conversation. An
// OutputGuard does not see it, since it is a tool call's arguments and not the
// model's output: the host's tool policy decides what may be sent. A status
// replaces the one before it, so a caller that polls may miss a message
// replaced by a later status before it looked.
//
// # Durability
//
// What the caller says, with an approval too, is to the agent what a person's
// words are to the one they talk to: a fold keeps it word for word, under compact's bound and
// total for a person's (agentturn.PersonMessages), over the tasks of the
// conversation and through a hand-off. The executor marks the messages itself
// and remembers them by hash while it lives, so what it holds grows with the
// conversations it serves. After a restart the record says
// which they were: agentturn/session's Recorder.Attach names them to the agent,
// and a [RecorderFor] that records another way gives the agent what
// session.TranscriptMarks reads (Agent.SetPersonMessages).
//
// Two stores keep what a conversation needs, and both are the host's;
// [OpenFileStore] opens one that is both, in files of one directory.
// The [ConversationStore] holds the transcript, with the calls the last
// task left pending, and the executor loads it for every message; the
// default, [MemoryStore], ends with the process. The SDK's task store
// holds the tasks themselves, their status and history, and is given
// with the request handler: RequestHandler(a2asrv.WithTaskStore(s));
// without one the SDK keeps them in memory, unless the conversations' store
// has one, as [FileStore] does. A durable task store lets a caller
// answer or cancel an input-required task after a restart, as it
// would before. A2A asks for no durability: Get Task may answer
// TaskNotFound for a task that is invalid, expired, or completed and
// purged (§3.3.2). A task the task store has lost cannot be read,
// answered or canceled: a message naming it is refused. The
// conversation does not stall on it, since the transcript says what it
// waits on: the next message on the same context ID, with no task ID,
// lists the calls the lost task left pending again, under a task of its
// own, and the caller answers them there, as it would have on the lost
// one. A pending call is never answerable only through a task the
// executor no longer knows. A host keeps its tasks as long as the
// conversations that refer to them, or tells its callers to answer a
// lost task on the context.
package a2a
