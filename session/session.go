// Package session records a live agentturn run into an agentsession
// store. It is the subscriber the session format was designed around:
// every item the loop appends becomes an item entry as soon as its
// item_end is delivered, every model call becomes a response entry
// carrying the hash of the exact request sent, config deltas track the
// settings between calls, a fold by the compact transform becomes a
// compaction entry, a child run made through tools/agent becomes a
// linked subsession written live, and the record entries of format 0.2,
// run, dispatch and decision, say why each run started, how it ended,
// which calls reached their tools and what was decided about them.
//
// Because the [agentturn.Agent] delivers events as barriers, a
// [Recorder] returns from each event only after the store's Append has
// returned under its sync policy, so tool preflight for a turn cannot
// start before the assistant items that requested it are durable, and
// a dispatch entry is durable before its tool runs.
//
//	store, _ := jsonl.Open(root)
//	rec, s, _ := session.Start(ctx, store, agentsession.Header{CWD: cwd})
//	defer rec.Attach(agent)()
//
// [Start] creates the session and [Resume] reopens one; both return
// the recorder and the session, and the caller keeps the store, which
// [Recorder.Store] also returns, for Sync, Release and Close. A host
// resuming after a restart seeds the agent with [AgentOptions], which
// says what the record knows of each pending call, and answers the
// calls nobody holds with [ReplayAnswers]:
//
//	rec, s, _ := session.Resume(ctx, store, id)
//	opts, _ := session.AgentOptions(s, rec.ReadOptions()...)
//	agent := agentturn.New(cfg, opts...)
//	defer rec.Attach(agent)()
//	answers, _ := session.ReplayAnswers(ctx, s, cfg.ResolveTools(ctx), rec.ReadOptions()...)
//	end, err := agent.Resume(ctx, answers...) // with the held calls' answers
//
// A call that handed its work to a task (experimental, agenttool RFC
// 0002) is not run again: [ReplayAnswers] answers it with an output
// saying the task's result follows when the task ends, marked interim,
// and [OpenTasks] lists the tasks the path leaves open, which the host
// resumes or ends as lost. A host that records passes
// [Recorder.Redeliver] as the agent's Config.RedeliverLate, so a task's
// end queued for a later run is written before the agent holds it. A task
// the record ends whose result it does not hold is told of by [Resume].
//
// An event the agent takes in (agenttool RFC 0002, Part II) is an item
// entry of type agenttool:event, and a gap in the events one of type
// agenttool:event_gap, each with the producer's trigger as its source,
// so a presentation names them and the context the path builds holds
// them. What the model reads of them is their frame, which an adapter
// reports as a presentation, recorded and handed back as any other; the
// agent derives the frame from where it knows the item came from, which
// is the trigger the entry holds as its source, so [AgentOptions] gives
// it to a resumed agent (agentturn.WithItemTriggers) and a frame built
// after a restart is the bytes it was before, when the entry recorded its
// source and the event's ID is not one two producers used.
//
// The task's end is the call's late output (agentsession RFC 0001,
// format 0.26): an item entry holding the function_call_output, marked
// late, whose source is the call's callee trigger, on the same path as
// the call's interim output. What the model was sent in its place, for
// an adapter whose provider takes one output per call, is a presentation
// entry: the recorder writes the presentations a response reports
// before that response's entry, and a host passes
// [Recorder.PresentRequest] as the agent's Config.PresentRequest so each
// request carries the ones in force back to the adapter
// ([openresponses.WithPresentations]), at the positions their entries
// stand at in it. A presentation is a record entry: it is outside the
// context the path builds and outside the request hash, and
// [agentsession.Presented] rebuilds what was sent. A response cut off
// before it arrives (a stream that failed, or a run aborted mid-call)
// reports no presentations, so none is recorded for that request: the
// next request of the item carries the presentation in force, or none,
// and its response records what its adapter sent then.
//
// The package is named session, not agentsession, because a consumer
// imports both side by side: agentsession to open a store, session to
// attach a run to it.
//
// # What is written
//
//   - run_start: a run entry with phase start, the source the loop
//     reports (input, or resume for a run that answers pending calls),
//     the [agentturn.Trigger] on the context joined as ref and in its
//     parts as trigger, the trigger's Extra as members of the trigger
//     beside kind, ref and source, refused with agentturn.ErrTriggerExtra
//     when one names one of the three, and, when the recorder knows
//     the agent's configuration ([Recorder.Attach] and [WithConfig]
//     give it one), the hash of its base request as
//     [ConfigBaseMember]; then, with [WithEnv], for the recorder's own
//     session, the env entry it supplies when it differs from the last
//     one on the path, members the library does not define included,
//     and for a child session that holds none, the entry the function
//     returns for the child's context, or for nil a copy of the env in
//     force in its parent's; then, with a configuration, a full config
//     entry before the first item, so a root starts with one as the
//     format recommends, and a delta when the configuration
//     changed since the last run, so the items a new configuration's
//     BeforeTurn appends are filed under it. A recorder seeded from a
//     path, by [Resume], a [Start] on a based header,
//     [Recorder.Rebase], [Continue] or a child session
//     reopened under the same call, compares its first run with the
//     base the path's last run start recorded, or, on a path that
//     recorded none, with the settings at the leaf.
//   - turn_start: a config entry when the settings in force changed
//     since the last call (a full one first if none was written, deltas
//     after, a tool list change as tools_added and tools_removed), so
//     the stored path replays to the request's settings. With
//     [WithInstructionsParts] the instructions are written as the parts
//     they are composed of, a delta naming only the parts that moved,
//     and what the host left out as instructions_omitted when it
//     changed, since the list stays in force until a config changes
//     it, each run of parts unchanged in it a keep. A part whose text
//     the path holds, in force or not, is named by its hash, and a run
//     of an omitted list an earlier entry wrote is a keep naming that
//     entry with of, when either is shorter, as format 0.11 lets a
//     hand-back be; a compaction starts both afresh. A config entry
//     that changes the model, when the context holds reasoning another
//     model produced, also carries the omit setting
//     [agentsession.OmitOtherModels], which says a request leaves that
//     reasoning out, as the loop does of its own accord. The rule stays
//     in force, so each request after is hashed against the context
//     it rebuilds, a model switch, a Plan-to-Act switch or a handoff
//     across models included, and a switch back is covered too.
//   - model_retry: a custom entry in the [ModelRetryNS] namespace
//     saying which attempt failed, why, how long the loop waited and
//     whether Retry.Revise changed the request; and the settings of the
//     request the next attempt will send, in place of the ones the
//     attempt that failed carried, since that attempt answered nothing.
//     A Retry.Revise that moves the turn to another model is then a
//     config delta, and the path names the model that answered.
//   - model_blocked: the config settle for the request that was built,
//     then a response entry with status failed, the hook's error and
//     the request hash, so a call a BeforeModelCall hook refused is on
//     the record and distinct from one that was made and failed; for a
//     guard's stop, an error wrapping agentturn.ErrGuard, a custom
//     entry in [ModelBlockedNS] carrying the same, since the run was
//     stopped rather than failed.
//   - item_end: an item entry; an item streamed by the model carries its
//     response ID, and an item the caller marked with agentturn.Hidden
//     carries visible false, the format's word for an item that is part
//     of the model context and that a renderer should hide. An item the
//     run was prompted with carries the run's trigger as its source,
//     other than an output Agent.Resume appends for a pending call,
//     whose decision says who gave it, and a queued input the trigger
//     it was queued with, Extra and all. An item the host marked with
//     agentturn.WithProvenance carries its layers as instructions_part,
//     its trust as trust and its source as source, over the run's
//     trigger. A function call the loop gave
//     an ID of its own, since the model's repeated one in the session,
//     carries the model's in a [ModelCallIDMember] member beside the
//     item, as the format asks. An
//     item the filter in force would hide from the model, an app-only
//     extension item, is written as a custom entry
//     instead so the path rebuilds exactly the input that was sent,
//     marked with a [ResponseIDMember] member naming the response that
//     produced it, if any, which [MarkedItem] decodes, and [Transcript]
//     puts it back in the agent's transcript on a resume. A
//     function_call_output for a call the path holds no dispatch and no
//     reject for, one the caller answered through Agent.Resume with an
//     output of their own, is preceded by a reject decision carrying
//     the output's text as its reason: a call held by a hold decision
//     is the common case, and a call seeded from a branch that left its
//     dispatch behind is the same thing to a reader. A call the loop
//     refused itself, for a name no tool has or arguments that are not
//     an object, is the same shape with policy as the decider. An
//     output the caller wrote for a call that may have run, one an
//     earlier run dispatched, one a path without dispatch records
//     cannot say about, or one with no dispatch on the path and one on
//     a branch a rebase left, a held one included, such as the
//     [agentturn.OutcomeUnknown] answer to a call in flight at a crash,
//     is preceded by an answer
//     decision, the format's verdict for a call ended without running
//     again, whose by is Answer.By and whose reason is Answer.Reason;
//     the absence of a second dispatch says the tool did not run
//     again. One that repeats the output a child session produced on
//     the branch left, which [ReplayAnswers] marks with Answer.Origin,
//     is preceded as well by the subsession link for the call, naming
//     that child, so the new branch ties the output to the session
//     that did the work. A call the path shows answered already, its output lost
//     to a crash between the two or to a write that failed after the
//     answer, gets its output alone; only an output answers it, and
//     [Pending] reads it as [agentturn.PendingAnswered]. A second
//     output for a call whose output is on the path is refused with
//     agentsession.ErrCallCompleted, since the context would hold two.
//   - tool_start: the call's decision when there is one to record. A
//     BeforeToolCall that blocked the call is a reject decision with
//     its reason, or an answer decision for a call that may have run,
//     since the format keeps reject for a call no dispatch reached; a
//     call a reject or an answer already ended gets nothing, since only
//     its output may follow, and one with its output is refused with
//     agentsession.ErrCallCompleted, since the output ended it and a
//     loop deciding on it again has lost track of it; one that deferred it is a hold carrying the same
//     reason, the rule that raised the prompt; one that rewrote the
//     arguments, one that allowed the call and gave a reason, such as
//     the grant that allowed it, or an approval through Agent.Resume of
//     a held call, is a proceed decision carrying the arguments the
//     tool ran with when they differ from the model's and the reason
//     when there is one. The decision's by is
//     ToolDecision.By, which Answer.By sets for an approval, and policy
//     for a hook's decision about a call nothing was holding; an answer
//     that names nobody is written with no by, since a policy engine
//     answers through Resume as often as a person does. A call an
//     earlier run dispatched that goes to its tool again always gets a
//     proceed, since running it again is a decision, with no by when
//     the approval names nobody. An approval's Answer.Reason is the
//     proceed's reason, which is how a call run again after a restart
//     says why: Agent.Resume and [ReplayAnswers] give "run again: safe"
//     or "run again: keyed" when the answer gives none, and a driver
//     that gives none gets "run again", written before the dispatch.
//   - tool_dispatch: the call's dispatch, written as the loop hands the
//     call to its tool and not before, so a call the cut reached first,
//     one waiting for a slot in the bound or its turn in a serial batch,
//     has none and reads as never started. The loop raises it on the
//     call's own goroutine and the barrier holds it there, so the
//     dispatch is durable before the tool runs, and a write that fails
//     stops the call. It carries the idempotency key the tool receives
//     as idempotency_key. A call run again after a restart gets a
//     second dispatch carrying the key of the one it repeats, so the
//     path holds one per hand-off to the tool, and a reader counts the
//     times it may have run. A dispatch for a call whose output is on
//     the path is refused with agentsession.ErrCallCompleted, so the
//     tool does not run again as the same call, and so is one for a
//     call the path holds no function_call entry for, other than one
//     the filter kept from the model, so no tool runs unrecorded. Every
//     decision and dispatch names its call's function_call entry as
//     target.
//   - response_end: the response entry with status, usage, error and the
//     request hash, after the items it produced and before any tool
//     output of the turn; for a call Retry tried again, attempts, the
//     calls it took with the one that answered.
//   - run_end: a response entry with status failed, the error, the
//     request hash, attempts as on response_end, an abort during a
//     retry's backoff counting the attempt that was due, and the ID of
//     the response the stream had named,
//     when a call was still in flight because the model failed or the
//     run was aborted before the stream produced a response; the ID
//     names the response the call was cut out of, so the items it
//     appended are that entry's output and not part of its own request,
//     while the requests after it hold them as the agent's transcript
//     does; then the run entry with
//     phase end, the reason in the
//     format's terms and the IDs of the run's calls left without an
//     output, an earlier run's call this run wrote a decision or a
//     dispatch for among them, as the format counts it. The loop's reasons map onto the format's cascade: done
//     and input_required as they are, error with the error as ref,
//     aborted as interrupted with the context error as ref, since the
//     host asked for the stop, and stopped as stopped when the last
//     response requested tools, as done when it did not, and, when the
//     run made no model call of its own, as stopped when it answered a
//     call an earlier one made and left nothing pending and as aborted
//     otherwise, with the stop's cause as ref in every case, followed
//     for a guard's stop by the guard's error.
//   - queued: a queued entry for each input [agentturn.Agent] accepted
//     into a queue, with its mode and the trigger it was queued with,
//     before anything appends it; the item entry that appends it names
//     the queued entry in queued_from and carries the trigger as
//     source. A run end closes the queued entries of the inputs the run
//     did not append, and since the agent still holds them the recorder
//     writes them again after the end, so the path says what is owed.
//     [Resume] writes again, after the end it gives a cut run, what
//     that run owed, and [Recorder.Requeue] hands it back to the agent;
//     an input nobody takes up is closed by the next run end, which is
//     how a host declines one. A rewind or a fork into a run leaves
//     what that run owed behind. An input the agent accepted while idle
//     with calls pending is reported, and so written, at once, and one
//     accepted with nothing pending at the start of the next run; a
//     host that must not lose one, or that wants the write's error,
//     queues it through [Recorder.Queue], which writes it first. An
//     input the filter keeps from the model is a custom entry, which
//     cannot name its queued entry; the run's end closes that one.
//   - a fold reported through [Recorder.Fold]: a compaction entry whose
//     first_kept is the entry of the first item the transform kept, with
//     the summary and the settings in force, the request that wrote the
//     summary, which a reader rebuilds from the path and checks with
//     Session.Verify (format 0.28; it has no hash when the path cannot
//     rebuild it, and the log says why), and a fold member naming the
//     fold's own model call by response ID, model and the hash of the
//     request as sent, so a replay can recognise the call. A fold that pinned
//     items, compact.WithPin, writes them to the entry's pinned member,
//     where the context algorithm places them after the summary as the
//     request carries them, so the calls after such a fold keep their
//     hashes and the pinned items are in the context a resume seeds
//     from. A fold that failed is
//     a custom entry in the agentturn:compaction_failed namespace
//     carrying the error and what the fold's calls did (the number of
//     attempts, the last one's request hash, response ID, usage and
//     output item types), so an abort or a failure during the fold
//     leaves a trace that says what the model answered. One the
//     transform backs off from also carries its split and prefix hash,
//     which [CompactOptions], and [Recorder.CompactOptions] for a
//     recorder seeded from the path, seed a transform in another
//     process with.
//   - a child run observed through [Recorder.Observe]: a session of its
//     own whose ID is derived from the parent's and the call's as the
//     format recommends, with parent_session, spawned_by and the same
//     records promise set, the child's configuration, items, responses,
//     records and folds written as they happen, and a link entry with
//     rel subsession and the call ID in the parent written when the
//     child starts, at dispatch. A child of a child nests the same way.
//   - tool_end with a tools/agent ChildInfo whose run was not observed:
//     a session holding only the child's items, with no records
//     promise, and the link; wire Observe to get the full record.
//   - tool_start, tool_dispatch and tool_end of a call a tool made
//     through agentturn.Invoke: a custom entry in the [NestedCallNS]
//     namespace for each, carrying the parent call, the name, the
//     arguments and what a hook decided, then the key it was handed
//     over with, then the outcome, none for a call given its recorded
//     result again. A nested call has no
//     function_call item for a dispatch or a decision to name, so until
//     the format has a word for one these carry what a reader needs to
//     count the calls a turn ran.
//   - tool_end whose Result.Details implements agenttool.Recordable: a
//     custom entry in the namespace the value names, carrying its JSON,
//     between the call's dispatch and its output, with call_id naming
//     the call.
//   - a record a tool writes while it runs, through [Recorder.RecordFunc],
//     and a question it asks the user, through [Recorder.Elicitor]: a
//     custom entry at the leaf whose call_id names the call that wrote
//     it, or for a nested call the call whose tool made it, so the
//     records of a parallel batch say whose each one is. This is how a tool
//     keeps what its output does not carry, the full bytes of a
//     truncated result for one, in the session without the recorder
//     knowing its type. A question is two entries, the question before
//     it is put and the answer after, naming the call it is about when
//     the asker said, so a run cut while a person was deciding shows
//     the open question. Details for in-process subscribers alone are
//     not recorded.
//   - a record of the agent a call reached over A2A, through either of
//     those, of a tool [WithCalleeTools] names: tools/a2a's, in the
//     agentturn:a2a_callee namespace, or a2a-mcp's, in a2a-mcp:reached. It
//     is a link entry of the call in place of the custom entry, naming the
//     URL, task and context, the subsession link
//     agentsession.NewCalleeSubsessionLink builds for relation
//     subsession and the peer link for peer; and one for a cancel that was
//     sent, agentturn:a2a_cancel or a2a-mcp's with cancel sent, is the
//     cancel notice naming the
//     latest link of the call to the same URL and task on the path, or, for
//     a2a-mcp's, whose agent_cancel is a call of its own, of any call. The
//     recorder reads their JSON and imports neither their modules nor
//     a2a-go. A record it cannot write as a link stays the custom entry
//     it was: one of a tool the host did not name, since any MCP server may
//     send one; one that does not decode, carries a member the link has
//     no place for, names another relation or none, or names no URL or
//     no call the session holds; one a nested call wrote, through
//     agentturn.Invoke, whose callee is that call's and not the one
//     the session holds; and a cancel whose callee's link is not on
//     the path. A call dispatched again reaches a new task and gets a
//     link of its own. An output answered on a new branch with the one
//     the call returned on a branch left, which [ReplayAnswers] gives,
//     brings the links of the callees that dispatch reached with it, as
//     it brings a child's link, each copied whole, members the library
//     does not define included, and each cancel notice written again
//     naming the copy, since a notice names its link by entry ID; a
//     copy cut short is finished, not written again. The copies come
//     before the answer decision, so [agentsession.Callees] reads each
//     as belonging to no dispatch of the new branch and not answered:
//     the output is the harness's answer, and the answer's reason ties
//     it to the branch left. A fork copies none, as it copies no
//     child's link: the fork started none of that work.
//   - where an agent the host made wrote the words a call returned, or its
//     event brought: the origins of a2a-mcp's record, or of the "record"
//     member of an event's trigger, are written as the parents of the output,
//     the late output or the event's item, and of its queued entry. Only for
//     a tool [WithCalleeTools] names, and only an entry of a session a spawn
//     link on the path names, by the link's own word since a fork's prefix
//     holds its origin's. That session must also hold an input whose trigger,
//     of kind a2a, says this session sent it ("session") and by which call
//     ("call"), as front/a2a writes for a connection its host made (its
//     WithOrigins): the call the record is of, or one with a link on the path
//     to the record's URL and task, both named. So an agent elsewhere that
//     learned the IDs has not its words read as a made agent's. Any other
//     origin stays in a custom entry of the call, in the a2a-mcp:reached
//     namespace with no relation: a claim nobody verified. So does one that is
//     true of an agent the host sent to with no such trigger, and of a task
//     that a fork's origin began. An event of a watched source names no call,
//     and its record is taken as one of the call linked to the record's URL
//     and task: a host that watches a source takes a record from it only where
//     it would name its tools (mcpclient's WithRecords).
//   - whose words an event gives, or the output of a call that reached no
//     agent itself, such as a read or a cancel of the task another call began:
//     the item's from_link names the link on the path to the URL and task of
//     a2a-mcp's record (format 0.28), under the same conditions and whether or
//     not the record has origins and they are accepted. So the words of an
//     agent elsewhere, which gives none, lead to its link, where the trail
//     ends. The trigger of a queued input names the URL and the task as its
//     member "callee", so one owed across a restart names the link too. A
//     record that says no more is not written. One whose agent has no link
//     stays the custom entry it was, where the trail ends.
//   - a peer's late result: an input that arrived under
//     agentturn.CalleeTrigger, a detached tools/a2a call's answer the
//     host delivered, is written with from_link naming
//     the latest peer link of that call on the path, to the task the
//     trigger names when it names one, and none when there is no such
//     link. The trigger rides on the queued entry, so an input owed
//     across a restart names the link too.
//
// # Header
//
// [Start] promises the run, dispatch and decision records in the
// header unless the caller set Records, so a reader takes a call with
// no dispatch as never started and a run with no end entry as cut off.
// The promise is kept by the barrier: the recorder returns from
// tool_dispatch only after the dispatch is appended, and the executor
// does not run the tool before then.
//
// # Child runs
//
// A tools/agent child runs inside a tool call, so its events reach the
// parent's recorder only through the tool's observer:
//
//	specialist := agent.New(childCfg, agent.WithObserver(rec.Observe))
//
// Observe finds the parent run through the run ID the loop attaches to
// every tool call's context, and the call through agenttool.CallFrom,
// so the same function serves every level of nesting: a child's child
// is linked from the child's session. The child's session inherits the
// parent's working directory, so a store that buckets sessions by
// directory files it with its parent. A second run under the same call
// is written where the run's context says: a run marked with
// agent.ContextWithRetry, which tools/agent puts on every run its
// Execute starts, since each builds a fresh agent that holds nothing of
// an earlier run, opens a new root in the child's session, so a
// cut-off call run again through Agent.Resume rebuilds every response
// and leaves the first attempt's open call off the leaf; a run that is
// not marked, a host prompting again the agent it kept through
// agent.WithSpawn, continues the session at its leaf, since a subagent
// that is messaged again answers from its own context.
//
// [Recorder.ChildContext] puts the child's session ID on the context
// the child run is given, so a layer inside the child that attributes
// its writes to a session names the child's rather than the parent's:
//
//	specialist := agent.New(childCfg,
//		agent.WithObserver(rec.Observe),
//		agent.WithRunContext(rec.ChildContext))
//
// The host does the same for its own runs with
// [ContextWithSessionID](ctx, rec.SessionID()); [SessionIDFromContext]
// reads whichever is in force. [Recorder.SessionOf] answers for any
// context, a child built with WithObserver alone included: the session
// a record made with the context is written to, the run's while it is
// written, the child's after its run ended, and what the context names
// or the recorder's own otherwise.
//
// A child the host starts itself, not through a model's function call,
// such as a pass that consolidates memory after a turn, is a
// subsession too, linked by a spawn ID in place of a call's:
// [Recorder.StartChild] writes the link and returns the context to
// prompt the child with, and Observe writes the run it starts to the
// session the link names. [Recorder.ForkChild] starts such a child as a
// fork of the parent's session at an entry of its path: the child's
// session opens with the parent's path to there, so an agent seeded
// from it holds the parent's conversation and its requests carry
// hashes, and [OwnPath] is what the child itself wrote.
//
// # Request hashes and compaction
//
// The hash recorded on a response is computed from the request as sent,
// in the canonical form [Canonical] defines, and is written only when
// the recorder can stand behind it: when the request's input is what
// the stored path rebuilds, which the recorder checks against the items
// it wrote, the fold it last recorded and the filter in force. A
// request whose input a Transform or a BeforeModelCall changed in a way
// the record does not describe, or that carries items the recorder
// never wrote, such as a seed transcript given a child of StartChild
// rather than forked with ForkChild, is recorded without
// a hash, and Session.Verify reports it with agentsession.ErrNoHash
// rather than as a mismatch. A host that gates on the record therefore
// tells "nothing was checked" from "checked and correct" with
// errors.Is and not with err == nil. The record says why: before the
// first response it leaves without a hash for a cause, the recorder
// writes a custom entry in the [UnhashedNS] namespace naming the
// reason and the first item at which the request's input and the one
// the path rebuilds part, and writes another only when the cause
// changes or after a response that carried a hash, so a reader tells a
// recorder that declined from one that never hashed, and knows from
// which response on. For the compact transform,
// [Recorder.Fold] writes the
// compaction entry that describes the change, so its requests keep
// their hashes:
//
//	c := compact.NewLocal(model, compact.WithOnFold(rec.Fold))
//	cfg.Transform = c.Transform
//
// The recorder keeps the entry ID and the value of every item it wrote,
// aligned with the agent's working transcript, and names the entry at
// the fold's split as first_kept. [Resume] seeds that alignment from
// the transcript at the leaf, [Transcript], so an agent resumed from it
// or from Context.Items records folds too; an agent seeded with a transcript the recorder did
// not write and did not resume from cannot, and Fold returns an error,
// which fails the turn rather than let the record drift.
//
// # Following the agent
//
// [Recorder.Attach] follows the agent: at every run_start the recorder
// takes the agent's configuration again, so Agent.SetConfig needs no
// consumer action, and the filter that decides which items the model
// saw is the configuration's. [WithFilter] serves [Recorder.Handle]
// used without an agent, and a configuration whose Filter is nil.
//
// # Branching, continuing and annotating
//
// A session branches by moving its leaf; a recorder writing it has to
// be told, or it keeps writing deltas against the branch it left.
// [Recorder.Rebase] moves the leaf and reseeds the recorder from the
// context there, as [Resume] seeds it from the leaf at open; it appends
// nothing and refuses while a run is active. Rebase with the empty
// entry ID is the reset a /clear makes: the next entry starts a new
// root, and the recorder forgets the items and the settings of the
// branch it left, so the root opens with a full config and its
// responses carry hashes. A conversation that
// outgrows its file rolls over with [Continue], which creates the
// successor with agentsession.Continue and returns a recorder seeded
// from it; the successor's context begins with the summary, and the
// agent that continues it is seeded with that context. A link is never
// a context edge: a subsession runs on a fresh transcript and its
// session is self-contained, a conversation continuing under new
// settings within one session is a config entry, and a rollover is a
// successor whose first entries carry what it needs.
//
// A path on which a run is open that no recorder is running, because a
// crash cut it off or a rewind or a fork branched into it, is closed
// by the recorder that continues it before anything else is written,
// as the format has it: [Resume] closes a cut run with reason error,
// and [Recorder.Rebase] and a [Start] on a base inside a run close it
// interrupted, each with a ref saying why.
//
// [Recorder.Annotate] appends a custom entry at the current leaf of the
// session of the run on the context, the recorder's own when none is,
// so a consumer records its own state, a render manifest or a policy's
// verdict, next to the turn it describes without reproducing the
// recorder's parenting. An annotation made from a subscriber during
// turn_start lands before that turn's config entry, whatever the
// subscriber's registration order: the recorder holds the settle it
// computed on turn_start until the next event of the turn.
package session

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/agentturn/tools/agent"
	"github.com/ChristopherDavenport/openresponses"
)

// FailedFoldNS is the namespace of the custom entry written for a fold
// that failed. Its data is a [FailedFold].
const FailedFoldNS = "agentturn:compaction_failed"

// FailedFold is the data of a [FailedFoldNS] custom entry. Beyond the
// error and the estimate that triggered the fold, it carries what the
// fold's model calls did, as far as they got: how many there were, the
// usage of them all summed, and for the last one the members a
// compaction entry's [FoldMember] carries (request_hash, response_id,
// model, budget) and the types of the items it answered, so a reader can tell
// a model that answered with no text, or with too much, from a call
// that never completed. For a fold the transform backs off from, it
// carries the split and the prefix hash the transform remembers, which
// [LastFailedFold] reads back so a transform in another process backs
// off too.
type FailedFold struct {
	Error        string `json:"error"`
	TokensBefore int    `json:"tokens_before,omitempty"`
	Attempts     int    `json:"attempts,omitempty"`
	// Split is the fold's compact.Fold.Split, and PrefixHash its
	// compact.Fold.PrefixHash, set only for a fold the transform backs
	// off from: compact.PrefixHash of the transcript's first Split
	// items, as the transform was given them.
	Split      int    `json:"split,omitempty"`
	PrefixHash string `json:"prefix_hash,omitempty"`
	// Requested and Instructions are the fold's compact.Fold.Requested
	// and Instructions, in the members a compaction entry has them
	// (format 0.21): a fold a host or a person asked for that failed
	// still says it was asked for, and with what instructions (#306).
	Requested    bool   `json:"requested,omitempty"`
	Instructions string `json:"instructions,omitempty"`
	FoldCall
	Usage       *openresponses.Usage `json:"usage,omitempty"`
	OutputTypes []string             `json:"output_types,omitempty"`
}

// UnplacedFoldNS is the namespace of the custom entry written for a fold
// the recorder cannot place on the path: its first kept item is not
// one entry the recorder wrote, after a transform chained before the
// fold replaced the items, or when one item value was appended twice.
// Its data is an [UnplacedFold]. The requests after it carry no hash,
// since the path does not rebuild what they sent.
const UnplacedFoldNS = "agentturn:compaction_unplaced"

// UnplacedFold is the data of an [UnplacedFoldNS] custom entry.
type UnplacedFold struct {
	Reason       string `json:"reason"`
	TokensBefore int    `json:"tokens_before,omitempty"`
	ResponseID   string `json:"response_id,omitempty"`
	// Model and Budget are the fold's, as [FoldCall] has them (#318).
	Model  string `json:"model,omitempty"`
	Budget *int   `json:"budget,omitempty"`
}

// FoldMember is the member a compaction entry carries, beyond those the
// format defines, naming the fold's own model call and the budget it
// was made under. Its value is a [FoldCall]. Readers of the format preserve
// members they do not define, and Session.Verify never reads it: what it
// checks is the entry's own request, which says how the path rebuilds the
// one the fold sent.
const FoldMember = "fold"

// ConfigBaseMember is the member a run start entry carries, beyond
// those the format defines, when the recorder knows the configuration
// the run starts under: the request hash of that configuration's
// canonical base request, its tool provider's tools left out. A
// recorder seeded from a path compares its first run's configuration
// with it, as it compares a later run's with the one before, so a
// configuration that did not change writes nothing at run_start. It
// is a hash of settings the recorder compares, not of a request that
// was sent, and Session.Verify never reads it.
const ConfigBaseMember = "config_base"

// FoldCall names the model call a fold made.
type FoldCall struct {
	// RequestHash is the hash, in the format's canonical form, of the
	// request the fold sent, for the local summary fold; empty for the
	// compaction endpoint. In a sidecar session it differs from the one
	// the entry's request carries, which is of the media as recorded.
	RequestHash string `json:"request_hash,omitempty"`
	// ResponseID is the ID of the response the call produced.
	ResponseID string `json:"response_id,omitempty"`
	// Model is the model the fold's request named, compact.Fold.Model:
	// the summary request's, or the compaction request's, which has
	// no hash; empty when it named none.
	Model string `json:"model,omitempty"`
	// Budget is the budget the fold was made under, compact.Fold.Budget,
	// 0 for no budget. It is nil in a record written before v0.0.41,
	// which did not say (RFC 0001 The record; #318).
	Budget *int `json:"budget,omitempty"`
}

// NestedCallNS is the namespace of the custom entries written for a
// call a tool made through [agentturn.Invoke]. Its data is a
// [NestedCall]: one entry with phase start when it is decided,
// carrying the name, the arguments and what a hook decided, one with
// phase dispatch when it is handed to its tool, carrying the key it
// runs under, durable before the tool runs, and one with phase end
// carrying the outcome. A call run again, its parent run again after a
// restart, gets a dispatch and an end entry each time; one whose
// recorded result is given again ([agentturn.ToolEnd.Replayed]) gets
// none, since it did not run. [Pending] reads them into
// [agentturn.PendingCall.Nested], so the call keeps its ID and its key.
//
// A nested call has no function_call item in the transcript, because it
// is the work of the call that made it, and the format's dispatch and
// decision entries name the entry holding the call. These entries carry
// what the format has no word for yet, so a reader that counts the
// calls a turn ran, or an auditor asking what a code-execution tool did
// with the agent's other tools, has the same facts the model's own
// calls leave behind.
const NestedCallNS = "agentturn:nested_call"

// NestedCall is the data of a [NestedCallNS] custom entry.
type NestedCall struct {
	// Phase is start before the call runs and end after it.
	Phase string `json:"phase"`
	// CallID is the ID the loop minted for the nested call and Parent
	// the call whose tool made it.
	CallID string `json:"call_id"`
	Parent string `json:"parent"`
	Name   string `json:"name"`
	// Args are the arguments the tool ran with, on the start entry.
	Args json.RawMessage `json:"args,omitempty"`
	// Invoked are the arguments the invoking tool gave, on the start
	// entry when a decision rewrote them into Args: what the call is
	// matched on when its parent runs again.
	Invoked json.RawMessage `json:"invoked,omitempty"`
	// IdempotencyKey is the key the call was handed to its tool with,
	// on the dispatch entry.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// Verdict, Reason and By are what a hook decided about the call,
	// or the user it deferred the call to through the elicitor, in the
	// format's terms, on the start entry, and Reason the refusal's again
	// on the end entry of a call refused: proceed for a call allowed
	// with rewritten arguments or a reason, reject for one refused.
	Verdict string `json:"verdict,omitempty"`
	Reason  string `json:"reason,omitempty"`
	By      string `json:"by,omitempty"`
	// Output is the text the caller received, Parts the output's parts
	// when it has parts rather than text, and Error the failure, on the
	// end entry.
	Output string                 `json:"output,omitempty"`
	Parts  openresponses.Contents `json:"parts,omitempty"`
	Error  string                 `json:"error,omitempty"`
	// Terminate is the result's terminate hint, Blocked says a decision
	// refused the call, with Reason its reason, and Details is the
	// result's agenttool.Recordable details, on the end entry: what a
	// replayed result gives back beside the output and the error.
	Terminate bool           `json:"terminate,omitempty"`
	Blocked   bool           `json:"blocked,omitempty"`
	Details   *NestedDetails `json:"details,omitempty"`
	// Cut says, on the end entry, that the call was cut off before it
	// had a result of its own, and Withdrawn that a consumer refused its
	// hand-off, so its tool never ran: neither is an end of the call's
	// own, and a call run again is not given it.
	Cut       bool `json:"cut,omitempty"`
	Withdrawn bool `json:"withdrawn,omitempty"`
}

// NestedDetails is a nested call's recordable details on its end
// entry: the namespace and the JSON agenttool.RecordOf gives.
type NestedDetails struct {
	NS   string          `json:"ns"`
	Data json.RawMessage `json:"data"`
}

// nestedDispatch is the phase of the [NestedCallNS] entry written when
// a nested call is handed to its tool.
const nestedDispatch = "dispatch"

// ModelRetryNS is the namespace of the custom entry written for each
// failed attempt of a model call that [agentturn.Retry] tries again.
// Its data is a [ModelRetry]. It is appended where the next entry
// goes, before the response of the attempt that answered, whose
// response entry carries the count as attempts, so a reader counting
// calls reads that and needs no knowledge of this namespace; the entry
// is what the count cannot say, each failure, its delay and its model,
// and whether Retry.Revise changed the request. It lands
// before the config entry of the turn, which is written with the first
// entry of the attempt that answers, so only that attempt's settings
// are on the path; on a fresh session with no configuration to settle
// at run_start, that can put it before the first config entry.
const ModelRetryNS = "agentturn:model_retry"

// ModelRetry is the data of a [ModelRetryNS] custom entry.
type ModelRetry struct {
	// Attempt is the number of the attempt that failed, from 1.
	Attempt int `json:"attempt"`
	// Error is the failure's text.
	Error string `json:"error,omitempty"`
	// DelayMS is how long the loop waited before the next attempt.
	DelayMS int64 `json:"delay_ms"`
	// Model is the model the failed attempt named.
	Model string `json:"model,omitempty"`
	// Revised is set when Retry.Revise changed the request the next
	// attempt sends; the change itself is on the path as the config
	// delta the next settle writes.
	Revised bool `json:"revised,omitempty"`
}

// ModelBlockedNS is the namespace of the custom entry written for a
// request a BeforeModelCall guard refused with an error wrapping
// agentturn.ErrGuard, a policy stopping the run before the call. Its
// data is a [ModelBlocked]. A hook's other errors are a failed
// response entry, as a call that was refused for failing; a guard's
// stop is not a failure, and a failed response would make the run's
// end read as one.
const ModelBlockedNS = "agentturn:model_blocked"

// ModelBlocked is the data of a [ModelBlockedNS] custom entry.
type ModelBlocked struct {
	// Error is the guard's error.
	Error string `json:"error"`
	// RequestHash is the hash of the request that was refused, when the
	// path rebuilds its input, and Model the model it named.
	RequestHash string `json:"request_hash,omitempty"`
	Model       string `json:"model,omitempty"`
	// Usage is what the provider reported for a call the model's guard
	// refused after it was sent, absent for one never sent.
	Usage *openresponses.Usage `json:"usage,omitempty"`
}

// ElicitationNS is the namespace of the custom entry written for a
// question a tool asked the user mid-call, through the elicitor
// [Recorder.Elicitor] wraps. Its data is an [Elicitation], and its
// call_id names the call that asked when the session holds it: the
// call on the asking tool's context, the invoking call for a question
// about a nested call, or, when the context carries no call the
// session holds, the call the question is about.
//
// Each question is two entries: one with phase ask, written before the
// question is put, so a run cut while a person was deciding shows what
// it was waiting on, and one with phase answer after it is answered,
// naming the ask entry in asked. A reader of a cut run that finds an
// ask under an in-flight call with no answer naming it after it takes
// the question as still open at the cut. An entry with no phase was
// written by an earlier release, question and answer in one.
const ElicitationNS = "agentturn:elicitation"

// ElicitationAsk and ElicitationAnswer are the phases of an
// [Elicitation]: the question as it is put, and the answer once given.
const (
	ElicitationAsk    = "ask"
	ElicitationAnswer = "answer"
)

// Elicitation is the data of an [ElicitationNS] custom entry: a
// question as it is put to the user, or what became of it.
type Elicitation struct {
	// Phase is [ElicitationAsk] on the entry written before the
	// question is put and [ElicitationAnswer] on the one written after
	// it is answered; empty on an entry an earlier release wrote,
	// which holds question and answer in one.
	Phase string `json:"phase,omitempty"`
	// Call is the ID of the call the question is about, when the asker
	// put one on the context as agentturn.AskedCall: a nested call the
	// hook deferred, or the model's call a front asks about. Tool is
	// its name and Parent the call whose tool made it, for a nested
	// one. All three are empty for a question a tool asks of its own,
	// which is about the call on the entry's call_id.
	Call   string `json:"call,omitempty"`
	Tool   string `json:"tool,omitempty"`
	Parent string `json:"parent,omitempty"`
	// Asked, on the answer entry, is the ID of the ask entry it answers.
	Asked string `json:"asked,omitempty"`
	// Message, Schema and URL are the question, on both entries.
	Message string          `json:"message,omitempty"`
	Schema  json.RawMessage `json:"schema,omitempty"`
	URL     string          `json:"url,omitempty"`
	// Action is accept, decline or cancel, on the answer entry; empty
	// when Error is set.
	Action  string          `json:"action,omitempty"`
	Content json.RawMessage `json:"content,omitempty"`
	// Note is what the person said with the answer, on the answer
	// entry: a refusal's reason, or what to bear in mind on an accept.
	Note string `json:"note,omitempty"`
	// By is who answered, in the session format's terms; empty when
	// nobody was asked or the asking failed.
	By string `json:"by,omitempty"`
	// Source, on the answer entry, names who answered: the answerer the
	// replier put on agentturn's Agent.Reply context with
	// agentturn.ContextWithAnswerer, such as front/control's principal.
	// It is written in the session format's trigger form, but it is not
	// the run's trigger, which names who prompted. nil when the replier
	// named nobody.
	Source *agentsession.Trigger `json:"source,omitempty"`
	// Error is the harness's failure to ask, which the tool sees as an
	// error rather than an answer, on the answer entry.
	Error string `json:"error,omitempty"`
}

// ModelCallIDMember is the member of an item entry, beside its item,
// that keeps the call ID the model gave a function call the loop gave
// an ID of its own (agentturn.ItemEnd.ModelCallID): the format asks a
// writer that replaces a repeated ID to keep the native one there.
const ModelCallIDMember = "agentturn:model_call_id"

// SubjectMember is the member of a hold decision, beside its reason,
// that keeps the part of the call the deferral is about
// ([agentturn.ToolDecision.Subject]), such as one command of a compound
// shell line. [Pending] reads it back onto the call's Decision.
const SubjectMember = "agentturn:subject"

// HeldMember is the member of a hold decision that marks a call
// deferred only because another call of its batch waits on someone
// ([agentturn.ToolDecision.Held]); it is true when present. [Pending]
// reads it back onto the call's Decision.
const HeldMember = "agentturn:held"

// DeclineTextMember is the member of a hold decision that keeps the
// host's text for a declined question about the call
// ([agentturn.ToolDecision.DeclineText]), which the asking model reads
// in place of the loop's own, and which a call held beside it reads
// when an answer that ended the turn refuses its batch. [Pending] reads it back onto the call's
// Decision.
const DeclineTextMember = "agentturn:decline_text"

// VisibleMember, TrustMember and InstructionsPartMember are the
// members of a queued entry in which agentturn v0.0.37 kept what the
// host marked the input with, before agentsession RFC 0001's queued
// entry had members of its own for them: false for an input marked
// agentturn.Hidden, and the trust and the instruction layers of its
// agentturn.Provenance, each in the form the member of the same name
// has on an item entry.
//
// Deprecated: format 0.21 defines visible, trust and instructions_part
// on a queued entry (agentsession#278), and the recorder writes those.
// It still reads these members when it seeds its inbox from a session
// v0.0.37 wrote, so an input owed across that upgrade is handed back
// marked as it was queued, and a run end that queues such an input
// again writes its marks in 0.21's members and drops these. They are
// kept for a reader of such a session.
const (
	VisibleMember          = "agentturn:visible"
	TrustMember            = "agentturn:trust"
	InstructionsPartMember = "agentturn:instructions_part"
)

// NoteMember is the member of a hold decision that keeps the deferring
// decision's own note ([agentturn.ToolDecision.Note]), which the loop
// says as a developer message when an approval releases the call.
// [Pending] reads it back onto the call's Decision.
const NoteMember = "agentturn:note"

// ForkBaseMember is the member of a subsession link [Recorder.ForkChild]
// wrote that names the entry of the parent the child forks at: the base
// of the child's header. [Recorder.ContinueChild] reads it to make a
// fork a stop cut off between the link and the child's header.
const ForkBaseMember = "agentturn:fork_base"

// UnhashedNS is the namespace of the custom entry written when the
// recorder declines to hash a request because its input is not what
// the recorded path rebuilds: a Transform or a BeforeModelCall changed
// it in a way the record does not describe, it carries items the
// recorder never wrote, such as a child's seed transcript, or it
// leaves out items the path holds that no setting of the format
// describes. The loop leaving another model's reasoning out of the
// request is described, by the omit setting the recorder writes with
// the model change, and is not a cause; a host that sends the reasoning
// the setting says it leaves out, or leaves out more, is. Its data is an [Unhashed]. It
// is written before the first response entry left without a hash for
// that cause, and again only when the cause changes, its reason or the
// item the path rebuilds where the inputs part, or after a response
// that carried a hash, so each response with no hash that follows one
// has the cause it names; a recorder seeded from a path, by [Resume] or
// [Recorder.Rebase], takes up the cause the path last named. A
// response whose stream never named it, whose items then read as its
// input, gets one too, with a reason of its own. The failed response
// written for one a process died recording has no hash and no such
// entry: its error says why. The entry never contributes an item, and
// Session.Verify never reads it.
const UnhashedNS = "agentturn:unhashed"

// Unhashed is the data of an [UnhashedNS] custom entry.
type Unhashed struct {
	// Reason says why the request was not hashed.
	Reason string `json:"reason"`
	// Index is the position, in the request's input, of the first item
	// that differs from the input the path rebuilds.
	Index int `json:"index"`
	// Sent names the item the request carries at Index, and Recorded
	// the one the path rebuilds there; either is nil where its input
	// ends before Index.
	Sent     *UnhashedItem `json:"sent,omitempty"`
	Recorded *UnhashedItem `json:"recorded,omitempty"`
}

// UnhashedItem names an item of an [Unhashed] by its type and, where
// it has them, its ID and its call ID.
type UnhashedItem struct {
	Type   string `json:"type"`
	ID     string `json:"id,omitempty"`
	CallID string `json:"call_id,omitempty"`
}

// unhashedReason is the reason of an [Unhashed] for a request whose
// input differs from the input the path rebuilds.
const unhashedReason = "the request's input differs from the input the recorded path rebuilds"

// unnamedReason is the reason of an [Unhashed] for a response whose
// stream never named it, so its items read as its input.
const unnamedReason = "the response named no ID, so the items it produced read as its input"

// cutResponseError is the error of the failed response entry written
// for a response whose process stopped before recording it.
const cutResponseError = "the process ended while the response was being recorded"

// ResponseIDMember is the member of a custom entry, beside the item
// that is its data, that marks an item of the agent's transcript the
// filter in force kept from the model, written as a custom entry in the
// namespace of its type so the path rebuilds the input that was sent
// and the requests after it keep their hashes: an app-only input, or a
// model's output item, such as an adapter's extension item kept from
// other adapters. Its value names the response that produced the item,
// "" for an input or for an output whose stream never named its
// response. The context leaves the item out and [Transcript] puts it
// back; an entry written before the member was, by v0.0.14 or earlier,
// is not put back.
const ResponseIDMember = "agentturn:response_id"

// MarkedItem decodes a custom entry written for an item of the agent's
// transcript the filter kept from the model, an app-only input or a
// model output item, marked with [ResponseIDMember]: the item, the ID
// of the response that produced it, "" for an input or an output whose
// stream never named its response, and true; or false for any other
// entry, one without the member, one whose data does not decode as an
// item and one whose item is not of the entry's namespace included,
// which the transcript leaves out as it does today. [Transcript] and a
// replay that rebuilds a response's output from the path share this
// rule.
func MarkedItem(c *agentsession.CustomEntry) (openresponses.Item, string, bool) {
	raw, ok := c.Unknown[ResponseIDMember]
	if !ok {
		return nil, "", false
	}
	item, err := openresponses.UnmarshalItem(c.Data)
	if err != nil || item.ItemType() != c.NS {
		return nil, "", false
	}
	var id string
	_ = json.Unmarshal(raw, &id)
	return item, id, true
}

// ErrRunActive is returned by [Recorder.Rebase] while a run is being
// written.
var ErrRunActive = errors.New("session: a run is active")

// ErrSessionReplaced is returned by [Recorder.Rebase] given a session
// other than the one the store holds, the one its Open returns. Most
// often an append the store reported with Reopen
// (agentsession.Result) left that session out of step, and the store
// appends at the leaf of the one it opened again, which [WithReopened]
// was handed; a session the host released, or a copy read with
// agentsession.Reader, is refused the same way.
var ErrSessionReplaced = errors.New("session: the store replaced this session")

// sessionTrigger returns the trigger object for t, its Extra as
// members of its own, or nil when t names nothing. The agent refuses
// an Extra that cannot be written where the trigger enters; this
// refuses it again, with [agentturn.ErrTriggerExtra], for a trigger
// that reached the recorder some other way, such as through [Handle],
// before anything of it is written.
func sessionTrigger(t agentturn.Trigger) (*agentsession.Trigger, error) {
	if t.IsZero() {
		return nil, nil
	}
	if err := t.Validate(); err != nil {
		return nil, err
	}
	out := &agentsession.Trigger{Kind: t.Kind, Ref: t.Ref, Source: t.Source}
	for name, v := range t.Extra {
		if err := out.SetMember(name, v); err != nil {
			return nil, fmt.Errorf("%w: %w", agentturn.ErrTriggerExtra, err)
		}
	}
	return out, nil
}

// agentTrigger is the agentturn trigger for a trigger object read back
// from the path, its members of its own as Extra.
func agentTrigger(t *agentsession.Trigger) agentturn.Trigger {
	out := agentturn.Trigger{Kind: t.Kind, Ref: t.Ref, Source: t.Source}
	for name, raw := range t.Unknown {
		if out.Extra == nil {
			out.Extra = make(map[string]any, len(t.Unknown))
		}
		out.Extra[name] = raw
	}
	return out
}

// Recorder is an agentturn subscriber that writes one session, and the
// sessions of the child runs it observes. It is safe to attach to one
// agent at a time; events of a run arrive from one goroutine, and
// Observe may be called from the goroutines of parallel child tools.
type Recorder struct {
	store    agentsession.Store
	filter   func(agentturn.Transcript) agentturn.Transcript
	harness  *agentsession.Harness
	children bool
	env      func(context.Context) (*agentsession.EnvEntry, error)
	parts    func(context.Context, openresponses.Request) ([]agentsession.InstructionPart, []agentsession.OmittedPart)
	reopened func(*agentsession.Session)
	now      func() time.Time
	// calleeTools are the tools [WithCalleeTools] names.
	calleeTools map[string]bool
	// converging holds, by session and call, whose words the call's next
	// output gives ([writer.converge]).
	converging map[[2]string]words
	// blobs is the writer [WithMedia] names, nil for the store's; stored
	// holds the hash of each blob put, so a blob is stored once however
	// many items name it.
	blobs  agentsession.BlobWriter
	stored map[string]bool
	// agent is the agent Attach subscribed to, whose configuration is
	// taken again at every run_start.
	agent *agentturn.Agent

	// mu serialises Handle, Observe and Fold with Attach and Resume.
	// Events of a run arrive from one goroutine, so holding it across
	// every Append is not contention; it is what keeps entries in event
	// order when the recorder is attached to a second agent or observes
	// parallel children.
	mu sync.Mutex
	// root is the session this recorder was made for.
	root *writer
	// runs maps a run ID to the writer of its session: the root's
	// current run and every observed child run until its link is
	// written.
	runs    map[string]*writer
	rootRun string
	// ended maps the ID of each child run whose writer was released to
	// the ID of its session, so a record a job the child started
	// writes after the run ended, with the run's context, is filed in
	// the child's session whether or not the host put the session's ID
	// on that context.
	ended map[string]string
	// quarantined holds, by session, what the record of a child whose
	// writer was released says is quarantined, as that writer held it:
	// the child's agent's own items beside their record form, which a
	// writer reopened from the store does not have, for a spawn made
	// from the child after its run ended.
	quarantined map[string]*agentturn.QuarantineSet
	// newSpawnID draws the spawn ID of a run a host's child starts with
	// its context and no call; agentsession.NewSpawnID, a test's own.
	newSpawnID func() string
	// heldQueued holds, by the call the child runs under or the spawn
	// that started it, the queued reports of an observed child that
	// named no run: inputs accepted while it was idle, for the run that
	// takes them. One for a child that has a session already is written
	// there when it is reported, so it is on the record whether or not
	// the child runs again; one for a child with none yet is written at
	// the start of the run that takes it.
	heldQueued map[childKey][]*heldReport
	// handedBack holds, by child session, the inputs [Recorder.ChildRecord]
	// handed back to a child it continues, which the child's record
	// owes under entries it holds already: the child's report of each,
	// made before the run that takes it, writes nothing and names that
	// entry.
	handedBack map[string][]*inboxItem
	// childIDs holds the ID of every child session the recorder has
	// written, so a record naming one by [SessionIDFromContext] after
	// its run ended is filed there rather than at the root.
	childIDs map[string]bool
	// attempts is the child session of a call that is not the call's
	// own, agentsession.SubsessionID: the attempt [Recorder.ForkCall]
	// made last for it, or the one [Recorder.ChildRecord] read from its
	// link, by the session holding the call and the call's ID. A run of
	// the call's child is filed in it ([Recorder.callChild]).
	attempts map[[2]string]string
	// compactOpts seeds a compact transform with the path the recorder
	// was seeded from, as [CompactOptions] does for the session: set
	// wherever the root writer is seeded, nil on a fresh session.
	compactOpts []compact.Option
	// current is the root session the store holds as the recorder last
	// learned it: from a reopen, or from the Open a rebase checks its
	// session against. nil until either.
	current *agentsession.Session
	// closed is set by [Recorder.Close], after which nothing is written.
	closed bool
}

// ErrRecorderClosed is what every write through a recorder fails with once
// [Recorder.Close] has been called.
var ErrRecorderClosed = errors.New("session: the recorder is closed")

// Close ends the recorder's writing, for a host that opens a recorder for a
// turn and lets the session go after it: what kept the turn's context, a
// task still at work among it, then writes no more into a session the host
// no longer holds. After Close every write through the recorder, of its
// session or a child's, fails with [ErrRecorderClosed] and nothing reaches
// the store: an entry, a blob, a child session. A question put to its
// [Recorder.Elicitor] is then not asked, since it cannot be recorded.
//
// A write under way finishes first, and Close waits for it: it takes no
// context and gives up at no time, so a store that hangs on a write holds
// Close for as long. Close writes nothing and does not release the store,
// which is the host's to do after it; reading stays allowed. It is safe to
// call again. It must not be called from a function the recorder calls while
// it writes, which would wait on itself: [WithEnv]'s, [WithReopened]'s,
// [agentturn.Config]'s Filter and the blob writer [WithMedia] gives among
// them.
//
// A run in progress is not ended for it. The agent's own fails at its next
// event, a tool not yet handed its call is not run, and the run's end is not
// written, so the next [Resume] closes it as cut. A child's run is not
// failed, since nothing observing a child can fail it: its tools can still
// run with nothing on the record, as with a store that fails, so a host ends
// its children before it closes.
func (r *Recorder) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
}

// writer is the state of one session being written.
type writer struct {
	rec *Recorder
	id  string
	cfg *agentturn.Config
	// reopenOwed is set when the store reported an append with Reopen
	// and the session has not been opened again since.
	reopenOwed bool
	// heldNotes is the data of the last [HeldNotesNS] entry written, nil
	// until one is or the seeded set is read; seededNotes are the notes
	// the path's last such entry held when the writer was seeded.
	heldNotes   json.RawMessage
	seededNotes []agentturn.Note
	// cwd is the working directory the session's header names, which a
	// child session inherits: a child runs in its parent's process and
	// its parent's directory, and a store buckets sessions by it.
	cwd string
	// media is the media form the session's header names, which a child
	// session takes too: its parent's blobs and its own live together.
	media string
	// typed holds the hash of each blob the session has named, given
	// its media type, so the type is given, and the blob put for the
	// session, once.
	typed map[string]bool

	settings agentsession.Settings
	// wroteConfig is set once a config entry is on the path, written by
	// this writer or replayed by Resume, so settle writes deltas.
	wroteConfig bool
	// settleReq is the request whose settings the next entry must
	// follow: turn_start computes it and the next event of the turn
	// writes it, so an annotation made during turn_start lands first.
	settleReq *openresponses.Request
	// settleOmit is the omit setting settleReq is hashed under, which
	// its settle writes: the one in force, or one that describes how
	// the request's input differs from what the path holds.
	settleOmit agentsession.Omit
	// inFlight is set from turn_start to the response; pending is the
	// hash of the request in flight, empty when the recorder cannot
	// stand behind it; started is when it was sent; inFlightID is the
	// ID of the response streaming it, learned from every item event
	// the stream raises, an item the attempt held and never committed
	// included, so a call that never reached its response entry is
	// still written naming the response it was cut out of.
	inFlight   bool
	pending    string
	started    time.Time
	inFlightID string
	// sentIDs is the ID of the item entry each position of the input of
	// the request in flight stands for, "" for one that stands for none:
	// the entries a presentation the response reports names, from the
	// positions it names. hashes is the last request's hashing, kept for
	// the request the loop built once: the hand-back and turn_start take
	// the same one.
	sentIDs []string
	// sentItems is that input, which says what stands at a position that
	// stands for no entry.
	sentItems openresponses.Items
	hashes    *hashMemo
	// appends counts the entries the writer appended, which a memo of
	// the path's state is good only until.
	appends int
	// forced holds the presentations in force on the path, each with the
	// items as the agent sends them: written by this writer, or found
	// by a seed, the path's own order.
	forced []*forcedPresentation
	// unhashed is why the request in flight has no hash, nil when it
	// has one; noted is the cause the last [UnhashedNS] entry named,
	// nil once a response carried a hash, so the entry is written once
	// for each run of responses with no hash for one cause.
	unhashed *Unhashed
	noted    *Unhashed
	// unnamed holds, in order, the items the call in flight completed
	// before its stream named the response: a stream that sends no
	// response.created or response.in_progress names it first on its
	// terminal event. Entries are append-only, so each is written once
	// the ID is known, before the entry of the event that brought it:
	// the next item event that names the response, the response_end,
	// or the run's end; an item entry without the ID would read as an
	// input and leave its response's request unrebuildable.
	unnamed []unnamedItem
	// items holds the ID of the entry contributing each item of the
	// agent's working transcript, in order, so a fold's split index
	// names the first kept entry; values holds the items themselves and
	// custom says which were written as custom entries, outside the
	// context, so the input the path rebuilds can be compared with a
	// request's.
	items  []string
	values openresponses.Items
	custom []bool
	// meta holds, beside each item, what the writer knows of its entry
	// beyond the item: whether a fold contributed it.
	meta []itemMeta
	// models holds, beside each item, the model in force when a
	// reasoning item a response produced was written, "" for every other
	// item: what the omit rule [agentsession.OmitOtherModels] compares
	// with the model of a request.
	models []string
	// foldSet says the last fold recorded replaces the first foldSplit
	// items with foldSummary in the rebuilt context; foldPinned are the
	// items of the folded prefix that fold kept verbatim, which follow
	// the summary there as they do on the request.
	foldSet     bool
	foldSplit   int
	foldSummary openresponses.Item
	foldPinned  openresponses.Items
	// foldRecorded is the summary and the pins as the compaction entry
	// holds them, which differ from foldSummary and foldPinned in a
	// sidecar session.
	foldRecorded openresponses.Items
	// foldCanon holds the canonical JSON of each of foldRecorded, as
	// itemMeta.canon does an item's.
	foldCanon [][]byte
	// calls maps a call ID to what the path holds for it, for the calls
	// this writer wrote or Resume found pending.
	calls map[string]*callRecord
	// linked marks the calls whose subsession link is written.
	linked map[string]bool
	// callees holds the links on the path naming a callee in another
	// system, each with its entry ID, in order: a cancel notice names
	// the one it is about by that ID. cancelled holds the IDs of those
	// a cancel notice on the path names.
	callees   []*agentsession.LinkEntry
	cancelled map[string]bool
	// spawns holds the sessions the spawn links on the path name.
	spawns map[string]bool
	// callers is [callersOf] the path the writer was seeded with.
	callers map[string]bool
	// copied holds the IDs of the copied calls on the path: calls
	// another session made, which this one holds as context alone and
	// writes no decision, dispatch or result for (format 0.15).
	copied map[string]bool
	// parentSession is the session of the call that spawned this one,
	// opened for the trust of the entries a copied item names.
	parentSession *agentsession.Session
	// parents maps a nested call, one a tool made through
	// agentturn.Invoke, to the call whose tool made it, so a record the
	// nested call writes names a call the path holds.
	parents map[string]string
	// appOnly holds the call IDs of function calls the filter kept from
	// the model, written as custom entries: a dispatch for one has no
	// entry to name and is not written, and a dispatch for any other
	// call the writer does not know is refused.
	appOnly map[string]bool
	// unsettled holds the model calls of the run's batch that have had
	// their tool_start and not their tool_end. A call that settles while
	// one is left has an output that cannot join the path until the
	// batch is in, so its result is recorded at its tool_end.
	unsettled map[string]bool
	// detached is set for a child whose call returned while its run went
	// on, so the writer is released at that run's end rather than at the
	// call's.
	detached bool
	// spawned is set for the writer of a run of a child the host
	// started ([Recorder.StartChild]), which no call's end releases: it
	// is released at the run's end, and a later run seeds a writer of
	// its own from the session's leaf.
	spawned bool
	// replay is set while a transcript is being copied into a session
	// rather than written from a live run, so the outputs in it answer
	// calls that ran inside that run and no decision is written for
	// them.
	replay bool
	// env is the last env entry on the path, written or found there,
	// so the next is written only when it differs.
	env *agentsession.EnvEntry
	// parent is the writer of the session a child's was created under,
	// and parentID that session's ID, which is all a writer reopened
	// from the store knows of it: a child with no env entry of its own
	// is under the env in force in its parent's.
	parent   *writer
	parentID string
	// base is the request hash of the canonical base request of the
	// configuration the last run started under, from this writer's run
	// or the [ConfigBaseMember] of the last run start on a seeded path,
	// so a run whose configuration changed settles it before any of its
	// items.
	base string
	// attempt is the request of the model call in flight less its
	// input, encoded when it was reported and before a retry policy
	// could edit its maps in place, and attemptInput its input, so a
	// retry can say whether Revise changed it without encoding the
	// whole transcript at every turn (#282): a policy that changes the
	// input builds a new one.
	attempt      []byte
	attemptInput openresponses.Items
	// attemptModel is the model that request named.
	attemptModel string
	// retries is the number of attempts of the call in flight that
	// failed and were tried again, so its response entry says how many
	// calls it took.
	retries int
	// inbox lists, in the order they were accepted, the inputs that no
	// item has drained yet: the ones the agent holds, which a queued
	// event reported or Requeue handed back, and the ones a resumed or
	// forked path owes that nobody has taken up. The agent's own
	// outlive a rebase, since the agent still holds them.
	inbox []*inboxItem
	// dropsAhead holds the inputs whose drop [Recorder.Control]'s
	// DropQueued wrote before the agent's [agentturn.QueueDropped]
	// report of it arrived: the report then writes nothing for them,
	// and an equal input queued again in between stays. One still
	// awaiting its queued event writes nothing for that either.
	dropsAhead []*inboxItem

	// run is the ID of the run being written, "" between runs; open
	// lists, in order, the calls of that run with no output yet;
	// responses counts its model calls and lastCalls says whether the
	// last one requested tools, which is what the end reason turns on;
	// answeredCall says the run wrote an output or a decision, which is
	// how the format reads a run that answered a call an earlier one's
	// model call made; withheld says an OutputGuard withheld the last
	// response, written incomplete with content_filter; incomplete is
	// the reason the last response ended incomplete, a withheld one's
	// included, and empty when it completed or failed.
	run          string
	open         []string
	responses    int
	lastCalls    bool
	answeredCall bool
	withheld     bool
	incomplete   openresponses.IncompleteReason
}

// itemMeta is what a writer knows of an item's entry beyond the item.
type itemMeta struct {
	// folded marks an item a compaction contributes, its summary or a
	// pin, on a path the writer was seeded from: no item entry, so no
	// omit reaches it.
	folded bool
	// recorded is the item as its entry holds it when that is not the
	// item the loop holds: in a sidecar session, with its media as
	// sidecar references. nil when they are the same.
	recorded openresponses.Item
	// canon is the canonical JSON of the item as the path holds it,
	// encoded the first time a request is compared with or hashed over
	// it.
	canon []byte
}

// unnamedItem is an item_end of the call in flight that named no
// response, held until the response is known.
type unnamedItem struct {
	item        openresponses.Item
	modelCallID string
}

// inboxItem is one input accepted into a queue and not appended yet.
type inboxItem struct {
	item    openresponses.Item
	mode    string
	trigger *agentsession.Trigger
	// parents are the entries of another session the input's words were
	// written in, which its queued entry and the item that drains it name.
	parents []agentsession.EntryRef
	// deliver says the input arrived as a delivery, which its queued
	// entry carries as deliver, so one owed after a restart is handed
	// back as one.
	deliver bool
	// noRun is set for a lost result [Resume] queued, a delivery Requeue
	// does not report as one a run is owed for.
	noRun bool
	// entry is the ID of the queued entry holding the input on the
	// current path, "" when a run end or a rewind has closed the one
	// that did.
	entry string
	// repeats is the ID of the entry a run end or a rewind closed, which
	// the next one written for the input names ([requeuesMember]).
	repeats string
	// held says the agent holds the input: its queued event was seen,
	// or Requeue handed it back. An input the path owes and nobody has
	// taken up is not held, and the next run end drops it, since the
	// format reads the end as closing it.
	held bool
	// awaiting is set while an input Requeue handed back waits for its
	// queued event, which then writes nothing: the path holds it.
	awaiting bool
	// requeued is set once Requeue has handed the input to holder: what
	// the path held is then holder's, so [Recorder.Redeliver] of it to
	// holder queues nothing, whether or not holder has reported it yet,
	// which an agent waiting on an approval does at once.
	requeued bool
	// holder is the agent Requeue or Redeliver handed the input to,
	// nil when nothing did.
	holder *agentturn.Agent
	// declined is set for an input whose entry was written and which
	// the agent then refused: nobody holds it, Requeue does not hand it
	// back, and the next run end drops it.
	declined bool
	// hidden and prov are what the host marked the input with,
	// agentturn.Hidden and agentturn.WithProvenance, which its queued
	// entry keeps in format 0.21's visible, trust and instructions_part
	// and Requeue hands back.
	hidden bool
	prov   *agentturn.Provenance
	// copied says the host marked the input agentturn.Copied, and from
	// is where the copy was taken from, resolved as it was queued, so
	// its queued entry carries the trust the item that drains it does;
	// nil in a session with no parent. The format's queued entry has no
	// member for the mark: an input owed across a restart is handed
	// back with the trust and trigger its entry holds, unmarked.
	copied bool
	from   *copySource
}

// markFrom sets on in the marks item carries.
func (in *inboxItem) markFrom(item openresponses.Item) *inboxItem {
	_, in.hidden = agentturn.Unhide(item)
	in.copied = agentturn.IsCopied(item)
	if p, ok := agentturn.ProvenanceOf(item); ok {
		in.prov = &p
	}
	return in
}

// resolveCopy resolves where a copied input was taken from, once, for
// its queued entry and the item that drains it.
func (w *writer) resolveCopy(ctx context.Context, in *inboxItem) error {
	if !in.copied || in.from != nil {
		return nil
	}
	from, err := w.copiedFrom(ctx, in.item)
	if err != nil {
		return err
	}
	in.from = from
	return nil
}

// heldCopy is where the held input item was copied from, as its queued
// entry was written, nil when no held input is item or none was copied.
func (w *writer) heldCopy(item openresponses.Item) *copySource {
	for _, in := range w.inbox {
		if in.held && in.item == item {
			return in.from
		}
	}
	return nil
}

// marked is the input marked as it was queued, for the agent. Layers
// read back in a form the provenance rules refuse, as a redaction that
// rewrote an instruction file's id leaves them, are dropped alone: the
// display flag and the trust still say the input is not the person's
// visible words.
func (in *inboxItem) marked() openresponses.Item {
	item := in.item
	if in.prov != nil {
		m, err := agentturn.WithProvenance(item, *in.prov)
		if err != nil && len(in.prov.Layers) > 0 {
			p := *in.prov
			p.Layers = nil
			m, err = agentturn.WithProvenance(item, p)
		}
		if err == nil {
			item = m
		}
	}
	if in.hidden {
		item = agentturn.Hidden(item)
	}
	return item
}

// setQueuedMarks writes the input's marks on its queued entry, in
// format 0.21's visible, trust and instructions_part (agentsession#278),
// in the forms an item entry has them, so the item that drains the
// input carries them as written.
func setQueuedMarks(q *agentsession.QueuedEntry, hidden bool, prov *agentturn.Provenance) {
	if hidden {
		visible := false
		q.Visible = &visible
	}
	if prov == nil {
		return
	}
	if prov.Trust != nil {
		reads := make([]string, len(prov.Trust.Reads))
		for i, l := range prov.Trust.Reads {
			reads[i] = string(l)
		}
		q.Trust = &agentsession.Trust{Reads: reads}
	}
	if _, ok := q.Item.(*openresponses.Message); ok && len(prov.Layers) > 0 {
		layers := make([]agentsession.LayerRef, len(prov.Layers))
		for i, l := range prov.Layers {
			layers[i] = agentsession.LayerRef{ID: l.ID, Source: l.Source}
		}
		if len(layers) == 1 {
			q.InstructionsPart = &layers[0]
		} else {
			q.InstructionsLayers = layers
		}
	}
}

// queuedMarks reads back the marks on a queued entry: format 0.21's
// visible, trust and instructions_part, and, for each the entry does
// not carry, the interim member agentturn v0.0.37 wrote for it
// ([VisibleMember]). A member in another form is read as absent.
func queuedMarks(q *agentsession.QueuedEntry) (hidden bool, prov *agentturn.Provenance) {
	if q.Visible != nil {
		hidden = !*q.Visible
	} else if v, ok := legacyVisible(q); ok {
		hidden = !v
	}
	var p agentturn.Provenance
	t := q.Trust
	if t == nil {
		t = legacyTrust(q)
	}
	if t != nil {
		p.Trust = &agentturn.Trust{Reads: make([]agenttool.Label, len(t.Reads))}
		for i, l := range t.Reads {
			p.Trust.Reads[i] = agenttool.Label(l)
		}
	}
	layers := q.Layers()
	if layers == nil {
		layers = legacyLayers(q)
	}
	for _, l := range layers {
		p.Layers = append(p.Layers, agentturn.Layer{ID: l.ID, Source: l.Source})
	}
	if p.Trust == nil && len(p.Layers) == 0 {
		return hidden, nil
	}
	return hidden, &p
}

// legacyVisible reads [VisibleMember], as agentturn v0.0.37 wrote it.
func legacyVisible(q *agentsession.QueuedEntry) (visible, ok bool) {
	raw, ok := q.Unknown[VisibleMember]
	if !ok || json.Unmarshal(raw, &visible) != nil {
		return false, false
	}
	return visible, true
}

// legacyTrust reads [TrustMember], as agentturn v0.0.37 wrote it.
func legacyTrust(q *agentsession.QueuedEntry) *agentsession.Trust {
	raw, ok := q.Unknown[TrustMember]
	if !ok {
		return nil
	}
	var t agentsession.Trust
	if json.Unmarshal(raw, &t) != nil {
		return nil
	}
	return &t
}

// legacyLayers reads [InstructionsPartMember], one object or a list,
// as agentturn v0.0.37 wrote it.
func legacyLayers(q *agentsession.QueuedEntry) []agentsession.LayerRef {
	raw, ok := q.Unknown[InstructionsPartMember]
	if !ok {
		return nil
	}
	var one agentsession.LayerRef
	var many []agentsession.LayerRef
	if json.Unmarshal(raw, &one) == nil && one.Source != "" {
		return []agentsession.LayerRef{one}
	}
	if json.Unmarshal(raw, &many) != nil {
		return nil
	}
	return many
}

// upgradeQueuedMarks moves the marks agentturn v0.0.37 wrote on a
// queued entry in its interim members into format 0.21's, on the entry
// that queues the input again: each it reads takes the member 0.21
// defines, where the entry does not already carry it, and the interim
// member goes. One it cannot read stays as written, as data.
func upgradeQueuedMarks(q *agentsession.QueuedEntry) {
	if v, ok := legacyVisible(q); ok {
		if q.Visible == nil {
			q.Visible = &v
		}
		delete(q.Unknown, VisibleMember)
	}
	if t := legacyTrust(q); t != nil {
		if q.Trust == nil {
			q.Trust = t
		}
		delete(q.Unknown, TrustMember)
	}
	if _, isMessage := q.Item.(*openresponses.Message); isMessage {
		if layers := legacyLayers(q); layers != nil {
			if q.Layers() == nil {
				if len(layers) == 1 {
					q.InstructionsPart = &layers[0]
				} else {
					q.InstructionsLayers = layers
				}
			}
			delete(q.Unknown, InstructionsPartMember)
		}
	}
	if len(q.Unknown) == 0 {
		q.Unknown = nil
	}
}

// childKey names an observed child by the call it runs under, or by
// the spawn ID of the link [Recorder.StartChild] wrote for it and the
// session that link names, since a spawn ID is unique only within its
// parent; neither for a tool run outside a loop with no call on its
// context.
type childKey struct {
	call, spawn, id string
	// fresh marks a run the host's spawned child's hook or tool started
	// with the child's context and no call: the recorder links it from
	// the session it hangs from by a spawn ID of its own at its run's
	// start, as a host's child is linked, so it is counted.
	fresh bool
}

// spawnRef is what the context [Recorder.StartChild] or
// [Recorder.ContinueChild] returned says of the child the host
// started: the session holding the link, the link's spawn ID, the
// session it names, and the call on the context it was made with, if
// any. It is all a recorder needs to file the child's runs, whichever
// recorder wrote the link, a resumed one included.
type spawnRef struct {
	parent, spawnID, child, call string
}

// heldReport is a queued report of an observed child that named no
// run, and, when it was written to the child's session as it was
// reported, that session and the entry.
type heldReport struct {
	q       *agentturn.Queued
	session string
	entry   string
	// written is the input as the entry holds it.
	written *inboxItem
}

// inbox is the input the report's entry holds, for the run that takes
// it up.
func (h *heldReport) inbox() *inboxItem {
	in := *h.written
	in.item, in.held, in.awaiting = h.q.Item, true, false
	return &in
}

// callRecord is what the path holds for one function call.
type callRecord struct {
	// entry is the ID of the item entry holding the call, and name the
	// tool it calls.
	entry, name string
	// args are the arguments as the model wrote them, and decided those
	// the last decision on the path that rewrote them gave it, "" when
	// none did.
	args    string
	decided string
	// held is set while the latest decision is a hold that nothing has
	// answered; dispatched once a dispatch is written; rejected once a
	// reject is; ended once an answer decision is, which only the
	// output may follow; answered once an output for it is on the
	// path, which is what the format reads as a call that is no longer
	// pending. unknown marks a call seeded from a path whose header
	// does not promise dispatch records, which may have run without
	// one, or from a path that holds no dispatch for a call another
	// branch dispatched. dispatchRun is the run the last dispatch was written in, ""
	// for one on the path the writer was seeded from, so a call an
	// earlier run dispatched and this one runs again gets a dispatch
	// of its own. again holds who approved such a call, when nothing
	// has been written for the approval yet, so its dispatch writes the
	// proceed first.
	held        bool
	dispatched  bool
	rejected    bool
	ended       bool
	answered    bool
	unknown     bool
	dispatchRun string
	again       *string
	// settledRun is the run whose tool_end ended the call without a
	// dispatch: the loop refused it itself, for a name no tool has or
	// arguments that are not an object, or a cut ended it before it
	// was handed over. An output arriving in that run is then the
	// loop's own refusal rather than a caller's answer.
	settledRun string
	// ranEntry, for a call with no dispatch on the path and one off
	// it, is the entry of the output that follows that dispatch on its
	// branch, the output [Pending] gives as Ran, and childOff the child
	// session that branch links to the call, when it holds a link: an
	// output answered now with ranEntry as its origin repeats that
	// child's work, and the link comes with it. calleesOff are the
	// links that branch holds naming the callees in another system the
	// dispatch reached, which come with it the same way.
	ranEntry string
	// ranParents are the parents of ranEntry, when it is this session's.
	ranParents []agentsession.EntryRef
	// ranLink is its from_link.
	ranLink    string
	childOff   string
	calleesOff []agentsession.CalleeLink
	// ranSession is the session holding ranEntry when it is not this
	// one, a fork's origin, and ranTrust that entry's trust: an output
	// answered with ranEntry as its origin is written copied from it.
	ranSession   string
	ranTrust     *agentsession.Trust
	ranPathTrust *agentsession.Trust
	ranItem      openresponses.Item
	// dispatchEntry is the ID of the last dispatch entry written or
	// seeded for the call, and lastWithdrawn says it was withdrawn.
	// handedOff counts the call's hand-offs on the path, those its tool
	// may have run on. A withdrawal, the format's reject carrying
	// withdrawn, takes its dispatch off the path as a reader sees it, so
	// the recorder puts the call back as it was before that dispatch,
	// which before is. A path written by agentturn v0.0.34 or earlier
	// marks a withdrawal with a [WithdrawnNS] entry instead, which the
	// format does not know: such a call keeps its dispatches for the
	// format's sake, a decision that ends it is an answer, and when
	// every one was withdrawn it never ran and is not run again. A live
	// recorder and one seeded from the path count alike, so both write
	// the same decisions.
	dispatchEntry string
	lastWithdrawn bool
	handedOff     int
	// before is the dispatch state the last dispatch this writer wrote
	// replaced, which a withdrawal of it restores.
	before *dispatchState
	// failed is set when the call's tool_end carried the tool's error
	// for a hand-off of this writer's run, so the output it appends is
	// marked failed. A refusal, the loop's or a hook's, is not a
	// failure: its reject records it.
	failed bool
	// result is the result entry a call seeded from the path returned
	// with, its tool done and its output not yet on the path: the
	// output that appends it is the call's own, with no decision, as
	// the format has it, and only an output that differs from it is an
	// answer.
	result *agentsession.ResultEntry
}

// dispatchState is what a dispatch changes in a callRecord.
type dispatchState struct {
	dispatched, unknown bool
	run, entry          string
	handedOff           int
}

// withdraw puts the call back as it was before its last dispatch, which
// a withdrawal takes off the path as a reader sees it.
func (c *callRecord) withdraw() {
	if b := c.before; b != nil {
		c.dispatched, c.unknown, c.dispatchRun, c.dispatchEntry, c.handedOff = b.dispatched, b.unknown, b.run, b.entry, b.handedOff
		c.before = nil
	}
	c.lastWithdrawn = true
}

// neverRan reports whether every dispatch the call has was withdrawn,
// which only a [WithdrawnNS] entry leaves on the path.
func (c *callRecord) neverRan() bool { return c.dispatched && c.handedOff == 0 }

// WithdrawnNS is the namespace of the custom entry agentturn v0.0.34
// and earlier wrote after a dispatch the loop withdrew
// (agentturn.ToolEnd.Withdrawn): a subscriber called after the
// recorder failed on the call's tool_dispatch, so the tool never ran.
// Its call_id is the call's and its data a [Withdrawn], which names the
// one dispatch it withdraws. The recorder now writes the format's
// withdrawal, a reject carrying withdrawn (format 0.14), and reads
// these entries only on paths that hold them: [Pending] reads a call
// whose every dispatch on the path is withdrawn as
// agentturn.PendingUndispatched, which the loop knew it to be, rather
// than as one that may have run.
const WithdrawnNS = "agentturn:withdrawn"

// HeldNotesNS is the namespace of the custom entry the recorder writes
// for the notes waiting on the pending calls' outputs
// (agentturn.PendingCall.Notes) or owed after outputs a failed run
// appended (agentturn.RunEnd.Notes): the whole set, each time
// agentturn.NotesHeld reports it changed, an empty set included, and at
// the run's end when it differs from the last written. Its call_id is
// the call the last note is about and its data a [HeldNotes]. The last
// such entry on the path is what waits, less the leading notes whose
// items the path already holds after it: [Pending] puts the rest on the
// last pending call, and when nothing is pending [OwedNotes] gives
// those whose call's output is on the path, which [AgentOptions] seeds
// with agentturn.WithNotes. The loop reports a note held before the
// first output it waits on is appended and gone only after its own item
// is, so the record holds every note from before its outputs until after
// its item: a process that dies anywhere between, with no run end, loses
// nothing a person said, and one that dies after the item does not say
// it twice.
const HeldNotesNS = "agentturn:held_notes"

// DroppedNS is the namespace of the custom entry the recorder writes
// when agentturn.Agent.DropQueued takes queued input out of the agent's
// queues, a front's cancel withdrawing what a person queued behind the
// run: its data is a [Dropped], naming the queued entries withdrawn.
// The format has no withdrawal of a queued entry, only a run end
// closing it, and a path whose run is still open owes its queued
// entries to a resume, which would hand the dropped input back; the
// recorder skips the entries a DroppedNS entry on the path names
// wherever it reads the input a path owes. It is interim, as the
// agentturn: members are: agentsession may define a withdrawal of
// queued input, which the recorder would then write instead.
const DroppedNS = "agentturn:dropped"

// Dropped is the data of a [DroppedNS] custom entry.
type Dropped struct {
	// Queued is the IDs of the queued entries withdrawn, in the order
	// the agent held their inputs.
	Queued []string `json:"queued"`
}

// owedMember is the member a run end carries, a JSON array of entry
// IDs, naming the queued entries of the inputs the run had not appended
// that the recorder writes again after it. The end closes a queued
// entry, so a process that stops between the end and the copy would
// otherwise leave the input looking declined. [owedQueued] reads the
// ones missing and [Resume] writes them. A declined or dropped input is
// not named, and the member is absent when there is none. A run closed for
// a process that stopped inside it names every input waiting then,
// since the record does not say which an agent declined. It is interim,
// as [DroppedNS] is, until the format defines this.
const owedMember = "agentturn:owed"

// requeuesMember is the member a queued entry carries, a JSON string,
// when it repeats one a run end or a rewind closed: the ID of that
// entry, so the two are known to be one input. Inputs are matched by
// it, never by their content. It is interim, as [DroppedNS] is.
const requeuesMember = "agentturn:requeues"

// owedQueued returns the queued entries holding the inputs s owes at its
// leaf, in the order they were accepted. It is
// agentsession.Session.PendingQueued, less the inputs a [DroppedNS]
// entry withdraws, and with the ones the last run end on the path names
// in [owedMember] whose copy was never written: the process stopped
// between the two. Those are the closed entries, so an item draining one
// would follow the end that closed it; [Resume] writes their copies
// first. Only the last run end is read, an older one having been passed
// over, and not one in a fork's prefix, whose inputs are its origin's. An
// entry copied or appended anywhere in the session, on a branch a rewind
// left too, is not missing.
func owedQueued(s *agentsession.Session) ([]*agentsession.QueuedEntry, error) {
	if s.Leaf() == "" {
		return nil, nil
	}
	waiting, err := queuedWaiting(s)
	if err != nil {
		return nil, err
	}
	lost := lostQueued(s)
	if len(lost) == 0 {
		return waiting, nil
	}
	// The copies written before the process stopped come first, then the
	// ones missing, then anything accepted since.
	n := 0
	for n < len(waiting) && waiting[n].Unknown[requeuesMember] != nil {
		n++
	}
	return slices.Concat(waiting[:n], lost, waiting[n:]), nil
}

// lostQueued returns the entries the last run end on the path to s's
// leaf names in [owedMember] that nothing in the session copies or
// appends, less the dropped ones.
func lostQueued(s *agentsession.Session) []*agentsession.QueuedEntry {
	path := s.Path(s.Leaf())
	var end *agentsession.RunEntry
	for i := len(path) - 1; i >= 0 && end == nil; i-- {
		if r, ok := path[i].(*agentsession.RunEntry); ok && r.IsEnd() {
			end = r
		}
	}
	if end == nil || s.Prefix(end.ID) {
		return nil
	}
	var ids []string
	if json.Unmarshal(end.Unknown[owedMember], &ids) != nil || len(ids) == 0 {
		return nil
	}
	gone := droppedQueued(path)
	for _, e := range s.Entries() {
		switch v := e.(type) {
		case *agentsession.ItemEntry:
			gone[v.QueuedFrom] = true
		case *agentsession.QueuedEntry:
			var id string
			if json.Unmarshal(v.Unknown[requeuesMember], &id) == nil {
				gone[id] = true
			}
		}
	}
	var out []*agentsession.QueuedEntry
	for _, id := range ids {
		if gone[id] {
			continue
		}
		if e, ok := s.Entry(id); ok {
			if q, ok := e.(*agentsession.QueuedEntry); ok {
				out = append(out, q)
			}
		}
	}
	return out
}

// queuedWaiting returns the queued entries on the path to s's leaf
// still waiting, as agentsession.Session.PendingQueued does, less the
// ones a [DroppedNS] entry on the path withdraws.
func queuedWaiting(s *agentsession.Session) ([]*agentsession.QueuedEntry, error) {
	owed, err := s.PendingQueued(s.Leaf())
	if err != nil || len(owed) == 0 {
		return owed, err
	}
	dropped := droppedQueued(s.Path(s.Leaf()))
	return slices.DeleteFunc(owed, func(q *agentsession.QueuedEntry) bool { return dropped[q.ID] }), nil
}

// droppedQueued returns the IDs of the queued entries the [DroppedNS]
// entries on path withdraw.
func droppedQueued(path []agentsession.Entry) map[string]bool {
	dropped := map[string]bool{}
	for _, e := range path {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != DroppedNS {
			continue
		}
		var d Dropped
		if json.Unmarshal(c.Data, &d) != nil {
			continue
		}
		for _, id := range d.Queued {
			dropped[id] = true
		}
	}
	return dropped
}

// repeatQueued writes the input of q again, as it was: a delivery stays
// one, and its ref, its marks and the members the format does not define
// go with it; marks agentturn v0.0.37 kept in interim members are
// written in format 0.21's ([VisibleMember]). The copy names q in
// [requeuesMember].
func (w *writer) repeatQueued(ctx context.Context, q *agentsession.QueuedEntry) error {
	again := q.Requeue()
	upgradeQueuedMarks(again)
	again.Parents = q.Parents
	setRequeues(again, q.ID)
	_, err := w.append(ctx, again)
	return err
}

// repeatOwed writes the copies a process stopped before writing, after a
// run end that names them ([owedMember]).
func (w *writer) repeatOwed(ctx context.Context, s *agentsession.Session) error {
	if s.Leaf() == "" {
		return nil
	}
	for _, q := range lostQueued(s) {
		if err := w.repeatQueued(ctx, q); err != nil {
			return fmt.Errorf("session: queue again %s: %w", q.ID, err)
		}
	}
	return nil
}

// setRequeues names the entry q repeats.
func setRequeues(q *agentsession.QueuedEntry, id string) {
	raw, _ := json.Marshal(id)
	setMember(&q.EntryBase, requeuesMember, raw)
}

// setOwed names on a run end the queued entries written again after it.
func setOwed(end *agentsession.RunEntry, ids []string) {
	if len(ids) == 0 {
		return
	}
	raw, _ := json.Marshal(ids)
	setMember(&end.EntryBase, owedMember, raw)
}

// HeldNotes is the data of a [HeldNotesNS] custom entry.
type HeldNotes struct {
	// Notes are the notes, in the order they are appended.
	Notes []HeldNote `json:"notes"`
}

// HeldNote is one agentturn.Note as the record keeps it: its item, how
// it arrives, the trigger its item_end carries, and the call it is
// about, so an agent restored from the record appends it as the one
// that held it would have, and says it once.
type HeldNote struct {
	Item    json.RawMessage       `json:"item"`
	Mode    string                `json:"mode,omitempty"`
	Trigger *agentsession.Trigger `json:"trigger,omitempty"`
	CallID  string                `json:"call_id,omitempty"`
}

// heldNotesData is the entry data for notes.
func heldNotesData(notes []agentturn.Note) (json.RawMessage, error) {
	h := HeldNotes{Notes: []HeldNote{}}
	for _, n := range notes {
		if n.Item == nil {
			continue
		}
		item, err := json.Marshal(n.Item)
		if err != nil {
			return nil, fmt.Errorf("session: held note: %w", err)
		}
		t, err := sessionTrigger(n.Trigger)
		if err != nil {
			return nil, err
		}
		h.Notes = append(h.Notes, HeldNote{Item: item, Mode: string(n.Mode), Trigger: t, CallID: n.CallID})
	}
	return json.Marshal(h)
}

// lastHeldNotes returns the notes of the last [HeldNotesNS] entry on
// path, nil when there is none or it holds none.
func lastHeldNotes(path []agentsession.Entry) []agentturn.Note {
	for i := len(path) - 1; i >= 0; i-- {
		c, ok := path[i].(*agentsession.CustomEntry)
		if !ok || c.NS != HeldNotesNS {
			continue
		}
		var h HeldNotes
		if json.Unmarshal(c.Data, &h) != nil {
			return nil
		}
		var out []agentturn.Note
		for _, n := range h.Notes {
			item, err := openresponses.UnmarshalItem(n.Item)
			if err != nil || item == nil {
				continue
			}
			note := agentturn.Note{Item: item, Mode: agentturn.InputMode(n.Mode), CallID: n.CallID}
			if n.Trigger != nil {
				note.Trigger = agentTrigger(n.Trigger)
			}
			out = append(out, note)
		}
		return out[appendedSince(path[i+1:], out):]
	}
	return nil
}

// appendedSince counts the leading notes whose items the entries after
// their [HeldNotesNS] entry already hold, in order: notes are appended
// in the order they are held, so those were said, by a run whose report
// of it the path does not hold (a process that died, a flush cut part
// way, a rebase to an entry in between), and are not owed again.
func appendedSince(after []agentsession.Entry, notes []agentturn.Note) int {
	k := 0
	for _, e := range after {
		if k == len(notes) {
			break
		}
		if it, ok := e.(*agentsession.ItemEntry); ok && sameNoteItem(it.Item, notes[k].Item) {
			k++
		}
	}
	return k
}

// sameNoteItem reports whether an item on the path says what a note
// says: a message by its role and text, as the loop compares notes, and
// any other item by its JSON, as it is or, since a held note keeps its
// media inline, with its media as a sidecar session's path names it.
func sameNoteItem(a, b openresponses.Item) bool {
	am, aok := a.(*openresponses.Message)
	bm, bok := b.(*openresponses.Message)
	if aok && bok {
		return am.Role == bm.Role && am.Text() == bm.Text()
	}
	if equalJSON(a, b) {
		return true
	}
	conv, blobs := sidecarForm(b)
	return len(blobs) > 0 && equalJSON(a, conv)
}

// OwedNotes returns the notes the session owes after outputs already on
// its path, with no call pending to wait on: those of the last
// [HeldNotesNS] entry whose call's output is on the path, or that name
// no call, which a failed
// run could not append. [AgentOptions] seeds an agent with them; with
// calls pending, [Pending] puts the notes on the last of them instead.
func OwedNotes(s *agentsession.Session, opts ...ReadOption) ([]agentturn.Note, error) {
	if s.Leaf() == "" {
		return nil, nil
	}
	path := s.Path(s.Leaf())
	pending, kept, err := unansweredAt(s, path)
	if err != nil {
		return nil, err
	}
	if len(pending) > 0 || len(kept) > 0 {
		return nil, nil
	}
	answered := map[string]bool{}
	for _, e := range path {
		if out, ok := itemAt(e).(*openresponses.FunctionCallOutput); ok {
			answered[out.CallID] = true
		}
	}
	var out []agentturn.Note
	m := resolverFor(s, opts)
	for _, n := range lastHeldNotes(path) {
		if n.CallID == "" || answered[n.CallID] {
			if n.Item, err = m.item(s.ID(), n.Item); err != nil {
				return nil, err
			}
			out = append(out, n)
		}
	}
	return out, nil
}

// Withdrawn is the data of a [WithdrawnNS] custom entry, which the
// recorder no longer writes.
type Withdrawn struct {
	// Dispatch is the ID of the dispatch entry withdrawn.
	Dispatch string `json:"dispatch"`
	// Reason is the failure that withdrew it.
	Reason string `json:"reason,omitempty"`
}

// withdrawnDispatches returns the IDs of the dispatch entries a
// [WithdrawnNS] entry on path withdraws.
func withdrawnDispatches(path []agentsession.Entry) map[string]bool {
	var out map[string]bool
	for _, e := range path {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != WithdrawnNS {
			continue
		}
		var w Withdrawn
		if json.Unmarshal(c.Data, &w) != nil || w.Dispatch == "" {
			continue
		}
		if out == nil {
			out = map[string]bool{}
		}
		out[w.Dispatch] = true
	}
	return out
}

// lastDispatch is the ID of the call's last dispatch on the path, ""
// when it has none.
func lastDispatch(c *agentsession.Call) string {
	if len(c.Dispatches) == 0 {
		return ""
	}
	return c.Dispatches[len(c.Dispatches)-1].Base().ID
}

// allWithdrawn reports whether the call has dispatches on the path and
// withdrawn holds every one of them, so its tool never ran there.
func allWithdrawn(c *agentsession.Call, withdrawn map[string]bool) bool {
	if len(c.Dispatches) == 0 || len(withdrawn) == 0 {
		return false
	}
	for _, d := range c.Dispatches {
		if !withdrawn[d.Base().ID] {
			return false
		}
	}
	return true
}

// Option configures a Recorder.
type Option func(*Recorder)

// WithFilter sets the filter that decides which items the model saw
// when the recorder has no configuration to take it from: [Handle]
// without an agent, or a configuration whose Filter is nil. Items it
// drops are written as custom entries rather than item entries. The
// default is agentturn.DefaultFilter. A recorder attached to an agent
// takes the filter from the agent's configuration at every run.
func WithFilter(f func(agentturn.Transcript) agentturn.Transcript) Option {
	return func(r *Recorder) { r.filter = f }
}

// WithHarness names the writer in the header of every session the
// recorder creates: the root a [Start] creates when its header names
// no harness, and each child session.
func WithHarness(name, version string) Option {
	return func(r *Recorder) { r.harness = &agentsession.Harness{Name: name, Version: version} }
}

// WithConfig gives the recorder the agent's configuration so the first
// entry it writes on a fresh session is a full config, before any item.
// [Recorder.Attach] sets it from the agent.
func WithConfig(cfg agentturn.Config) Option {
	return func(r *Recorder) { r.root.cfg = &cfg }
}

// WithoutChildSessions disables recording tools/agent child runs as
// linked sessions: Observe ignores every event and a ChildInfo on a
// tool_end writes nothing.
func WithoutChildSessions() Option {
	return func(r *Recorder) { r.children = false }
}

// WithEnv sets a function the recorder calls on each run_start, and
// whenever [Recorder.Env] asks between the calls of a run, for the
// environment the run works in: the working directory, the version
// control state, file hashes, tool versions, the workspace, with
// whatever tells one file system from another, a container's host or
// instance, inside it through
// agentsession.Workspace.SetMember rather than beside it, where the
// format's substitution rule does not look. The entry is written when
// it differs from the last one written, or found on the path by
// [Resume], its workspace compared by that rule, so a run in an
// unchanged environment adds nothing; a nil entry writes nothing. The
// recorder gathers nothing itself: what the host knows about its
// environment is the host's to supply, and the recorder stays free of
// the file system. An error at run_start fails the run; at a child's
// run start, which an observer cannot fail, it ends the record of that
// child where it is, as a store failure there does. A run's start asks
// for the environment in the recorder's own session, and at a child
// session's first run start, when the session holds no env entry, with
// the child's context: the context the observer receives, the call's,
// which carries what the host put on it for the child, a sandbox of
// the child's own among them. The entry the function returns is the
// child's first, with nothing to compare against, since a child given
// a workspace of its own never ran where its parent is; for nil the
// child is where its parent is, and a copy of the env in force in its
// parent's at that moment is written instead, since the format does
// not read an environment through parent_session. Either way the
// child's file then names the workspace it ran in, a move it makes is
// a later entry of its own, and [Recorder.Env] compares with the
// child's entry, not its parent's. A workspace
// that can move while a run goes on, a sandbox in a pool that
// reschedules it, is recorded only as far as the host calls
// [Recorder.Env] when it moves: the start of the next run reads the
// move one run late.
func WithEnv(fn func(context.Context) (*agentsession.EnvEntry, error)) Option {
	return func(r *Recorder) { r.env = fn }
}

// WithInstructionsParts names the parts a request's instructions are
// composed of, and the parts that were considered and left out, so the
// recorder's config entries carry instructions_parts and
// instructions_omitted rather than one string: a change to one layer,
// a memory block or a skill catalogue, is then a delta naming that
// part, each run of unchanged parts around it a keep, rather than the
// whole prompt again. fn is called with the canonical request whenever the
// recorder settles the settings, which is with the request about to be
// sent, after BeforeModelCall has rewritten it, so a product that edits
// its instructions in a hook takes its parts from what the hook left.
//
// fn is called for every session the recorder writes, a child run's
// included, with the run's context carrying the ID of the session being
// settled, so a host whose child agents compose prompts of their own
// routes by [SessionIDFromContext]; one that knows nothing of a
// session returns no parts, and that session keeps the string.
//
// Parts are used only when their texts, joined as the format joins
// them, equal the request's instructions; otherwise the entry carries
// the string as it does without this option, since the record must
// describe what the model was sent and must not fail the run over how
// a product composed it; so are parts the format refuses, one with no
// ID, two sharing one, or one whose hash is not that of its text. A
// part carrying its text and also a keep, or a hash of that text, which
// only a delta carries, is recorded with the keep and the hash cleared,
// its source and trust kept. The recorder has no log of its own: a
// fallback shows in the record as the string, and the parts it was
// given are not written. The omitted parts stay in force until a later
// config changes them, so they are written on a config entry only
// when they differ from the list in force, on an entry of their own
// when the settings did not move, and as an empty list when nothing is
// omitted any more. A delta writes the list as
// [agentsession.Settings.OmittedDelta] does, each run of parts
// unchanged and in the order they are in force a keep, so a part
// crossing a memory's budget costs that part and not the list; a
// replace, which clears the list, carries it whole whenever it is
// non-empty, since a keep would count over the list it discards. A
// session written before
// the option was set has the joined string on its path, and the first
// entry under the option carries the text of every part, once.
func WithInstructionsParts(fn func(ctx context.Context, req openresponses.Request) ([]agentsession.InstructionPart, []agentsession.OmittedPart)) Option {
	return func(r *Recorder) { r.parts = fn }
}

// WithReopened is called with the root session when the store has
// replaced it: an append the store reported with Reopen
// (agentsession.Result) is durable, but the session the host holds
// could not be brought in step with it, and the recorder has opened
// the session again. The host uses the session fn is handed from then
// on; [Recorder.Rebase] refuses the one it replaced. The store's Open
// returns the same session, for a host that learns of a reopen some
// other way, such as one reported to an append of its own.
//
// fn runs on the goroutine writing the entry, with the recorder's lock
// held: in the agent's event delivery, or in the call of the host's
// that wrote it, [Recorder.Rebase], Queue, Fold or Requeue among them.
// It must not call the recorder, nor wait on a lock the host holds
// while it calls the recorder. It can run inside [Start], [Resume] and
// [Continue], whose appends a store can report with Reopen too; the
// session they return is then the one fn was handed.
func WithReopened(fn func(*agentsession.Session)) Option {
	return func(r *Recorder) { r.reopened = fn }
}

// New returns a recorder writing to the session with the given ID in
// store. The session must exist; [Start] creates one and [Resume]
// reopens one with its settings replayed, which New does not do.
func New(store agentsession.Store, sessionID string, opts ...Option) *Recorder {
	r := &Recorder{
		store:      store,
		filter:     agentturn.DefaultFilter,
		children:   true,
		now:        time.Now,
		runs:       map[string]*writer{},
		ended:      map[string]string{},
		stored:     map[string]bool{},
		newSpawnID: agentsession.NewSpawnID,
	}
	r.root = newWriter(r, sessionID)
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// forcedPresentation is a presentation in force: its entry, and the
// items it sent in the form the agent holds them, with media resolved.
type forcedPresentation struct {
	entry *agentsession.PresentationEntry
	items openresponses.Items
}

// hashMemo is the hashing of one request: valid for the same input, the
// same settings and the same state of the path.
type hashMemo struct {
	first    *openresponses.Item
	n        int
	settings []byte
	appends  int
	res      hashResult
}

func newWriter(r *Recorder, id string) *writer {
	return &writer{rec: r, id: id, calls: map[string]*callRecord{}, linked: map[string]bool{}, cancelled: map[string]bool{}, spawns: map[string]bool{}, parents: map[string]string{}, appOnly: map[string]bool{}, copied: map[string]bool{}}
}

// Start creates a session from h and returns a recorder for it. When
// h.Records is nil the header promises the run, dispatch, decision,
// queued and result records, which this recorder writes whenever their
// event occurs: a result for every call whose output settles while the
// rest of its batch runs. A header with no harness takes the one [WithHarness] names,
// so the root names its writer as every child does; child sessions
// name h.Harness as their writer unless [WithHarness] says otherwise.
// The caller keeps store for Sync, Release and Close.
//
// A header with a Base forks the session that holds it: the store
// writes the prefix, and the recorder is seeded from the context at
// the base, as [Resume] seeds one at the leaf, so an agent seeded with
// [Transcript](s) records requests that carry hashes. A base inside
// a run leaves that run open on the fork, as a rewind does, and Start
// closes it, interrupted, with a ref naming the fork, before it
// returns; what that run had queued and not appended is closed with
// it, as a rewind leaves it. Inputs the prefix owes after a run's end
// are the fork's to take up with [Recorder.Requeue]. A call in the
// prefix has its dispatch, if any, in the session forked: the recorder
// reads it there when the store is an agentsession.Reader, and a host
// seeding the fork's agent passes [Recorder.ReadOptions] to
// [AgentOptions] and [ReplayAnswers] so they read it too.
func Start(ctx context.Context, store agentsession.Store, h agentsession.Header, opts ...Option) (*Recorder, *agentsession.Session, error) {
	if h.Records == nil {
		h.Records = append(append([]string(nil), agentsession.AllRecords...), agentsession.TypeQueued, agentsession.TypeResult)
	}
	r := New(store, "", opts...)
	if h.Harness == nil {
		// The root names the recorder's harness, as each child does.
		h.Harness = r.harness
	}
	s, err := store.Create(ctx, h)
	if err != nil {
		return nil, nil, fmt.Errorf("session: create: %w", err)
	}
	r.root.id = s.ID()
	if r.harness == nil {
		r.harness = s.Header().Harness
	}
	r.root.cwd = s.Header().CWD
	r.root.media = s.Header().Media
	if s.Header().Base != "" {
		if err := r.root.closeOpenRun(ctx, s, agentsession.ReasonInterrupted, "fork at "+s.Header().Base, false); err != nil {
			return nil, nil, err
		}
		if s, err = r.held(ctx, s); err != nil {
			return nil, nil, err
		}
		if err := r.root.seed(ctx, s, true); err != nil {
			return nil, nil, err
		}
		if err := r.seedCompact(s); err != nil {
			return nil, nil, err
		}
	}
	return r, s, nil
}

// seedCompact remembers what seeds a compact transform with the path
// at the session's leaf, for [Recorder.CompactOptions].
func (r *Recorder) seedCompact(s *agentsession.Session) error {
	opts, err := CompactOptions(s)
	if err != nil {
		return err
	}
	r.compactOpts = opts
	return nil
}

// CompactOptions returns the options that seed a compact transform
// with the session this recorder was seeded from, as [CompactOptions]
// does for the session: compact.WithFailedFold with the last failed
// fold on the path at the leaf the recorder started writing at, by
// [Resume], [Continue], a [Start] on a based header or
// [Recorder.Rebase]. It is what a host that is handed the recorder
// rather than the session passes to compact.NewLocal beside
// compact.WithOnFold(rec.Fold). nil for a recorder on a fresh session
// or one whose path holds no such fold.
func (r *Recorder) CompactOptions() []compact.Option {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.compactOpts)
}

// Resume opens the session with the given ID and returns a recorder
// that continues it at its leaf. The recorder starts from the settings
// in force there, so the first config entry it writes is the delta
// from them, or nothing when the agent's configuration matches, rather
// than a full copy on every resume; from the transcript there,
// [Transcript], so an agent seeded with it can record folds and its
// requests carry hashes; from the calls pending there, so their
// dispatches and decisions anchor to the entries that hold them; and
// from the last env entry on the path. [Recorder.ReadOptions] gives
// [AgentOptions] and [ReplayAnswers] the recorder's reading of a
// fork's prefix calls. Child sessions name the
// header's harness unless [WithHarness] says otherwise.
//
// A run with no end at the leaf was cut off: the process died inside
// it, since a recorder that is running one holds it. The recorder owns
// that run now, and closes it before it returns, as the format has it:
// a run end with reason error and a ref naming the cut, whose pending
// list is the segment's. A response whose items the run holds with no
// response entry after them, the process having stopped between the
// two, first gets the failed one a live failure leaves, with no request
// hash; its items stay in the transcript and its calls pending. Where it
// made calls, the record cannot say whether it had asked for more, so a
// note saying so is held behind the last of them, as the loop holds one
// for a stream that broke: the model reads it after their outputs. A
// response cut after a message and before its first call gets none, and
// that case is not covered. The inputs queued on the path and not yet
// appended are queued again after it, so the run end does not close
// them; [Recorder.Requeue] hands them to the agent. Resume is for the
// one process continuing the session: a second one writing it while the
// first still runs would close a run that is not cut off.
//
// Of a task whose tool resumes tasks, the agent writes the ended record
// once the late output is on the record. Where the session holds the
// output and no record ends the task, the process having stopped between
// the two, Resume writes the ended record, with the output's late status
// as its reason; the output is not delivered again, and [OpenTasks] does
// not list the task.
//
// Of any other task, the agent's own among them, the ended record comes
// before the result, which a process that dies between the two never
// writes, nor one that dies while the result waits in memory, as it does
// after a terminating result. For each such task of a call on the path, Resume queues, once, a
// late output saying that the task ended, with the record's reason, and
// that its result did not reach the conversation; its late status is the
// one the reason names. It is queued as a delivery that starts no run.
// The record says no more, so it is queued too where nothing died: for a
// result the host dropped before it was ever written, which one waiting
// on a pending call is not, for a task whose owner answered the close's cancel as failed or lost, and for one a host
// ended with a record of its own. It is not for a task the close cancelled
// ("cancelled: session closed"), for one whose result the call's output
// holds or a late output does, anywhere in the session, or for one that
// ended in the session a fork was made from. It reads sessions recorded
// since agentturn v0.0.56, whose interim outputs name their task, and of an
// older one only the calls that have no output.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func Resume(ctx context.Context, store agentsession.Store, sessionID string, opts ...Option) (*Recorder, *agentsession.Session, error) {
	s, err := store.Open(ctx, sessionID)
	if err != nil {
		return nil, nil, fmt.Errorf("session: open: %w", err)
	}
	return resume(ctx, s, store, opts)
}

// Pending returns the calls pending at the session's leaf as the agent
// lists them, with the reason the record gives each: a call held by a
// hold decision is [agentturn.PendingDeferred], Dispatched when the
// hold follows its dispatch, with that hold as its Decision (the rule
// that raised the question, who held it, the part of the call it is
// about, whether the call is held only beside another, the
// decision's own note and the host's decline text, from
// [SubjectMember], [HeldMember], [NoteMember] and
// [DeclineTextMember]); one in flight when the record stopped
// may have run and is [agentturn.PendingAborted], as is one with no
// dispatch on the path that has one on a branch a rebase to before it
// left, a held one of which is Dispatched; one whose every dispatch
// was withdrawn, by the format's withdrawal or, on a path agentturn
// v0.0.34 or earlier wrote, a [WithdrawnNS] entry, never reached its
// tool and is [agentturn.PendingUndispatched]; one an answer
// decision ended before its output was written is
// [agentturn.PendingAnswered], owed that output and nothing else; one
// a reject decision refused before its output was written is
// [agentturn.PendingRejected], owed that refusal and nothing else; one
// with no dispatch, when the header promises dispatch records, never
// started and is [agentturn.PendingUndispatched]; and one the file
// cannot say about is [agentturn.PendingUnknown]. A call that may have
// run carries the key of its last dispatch and the arguments that
// dispatch ran with, the pair a run of it again repeats, the last
// dispatch in the session when none is on the path, and one the
// file cannot say about the arguments a decision gave it. A call whose
// dispatch off the path, on the branch a rebase left or in the session
// this one forks, is followed there by its output ran there, and
// carries that output as Ran and where it ran as RanWhere, "ran on a
// branch the rebase left" or "ran in the session this one forks": the
// answer [ReplayAnswers] gives it, and the one a host answering the
// call itself should give rather than running the call again or
// telling the model its outcome is unknown. It is what
// [agentturn.WithPending] seeds an agent with beside the context's
// items, so the agent's Resume knows which calls never started and
// which ran elsewhere; [AgentOptions] gives both.
//
// A call in a fork's prefix has its dispatch, if any, in the session
// the fork was made from, which s does not hold: the file cannot say
// about it, and it is [agentturn.PendingUnknown] with no key. Given
// [WithOrigins], Pending reads that session's dispatches for it, and
// reads a call it finds dispatched there as one dispatched on a branch
// a rebase left. [Recorder.ReadOptions] gives the options that read a
// session as the recorder writing it does.
//
// A withdrawn dispatch is read on the path only: a call with a dispatch
// on a branch the path left, read as dispatched there, is not checked
// for a withdrawal on that branch, which errs on the side of a call
// that may have run.
//
// A call a question was asked under that nothing answered, a run cut
// while a person decided, carries that question as its Question. The
// notes waiting on the pending calls, which the recorder keeps as
// [HeldNotesNS] entries, are on the last pending call as its Notes, each
// with its mode, trigger and call, so an agent seeded with them
// ([AgentOptions]) appends them after the outputs that answer the calls,
// and says once a note an answer brings again.
//
// A call a filter kept from the model, which the recorder writes as a
// custom entry, is pending while the path holds no output for it and no
// compaction has folded it out of the transcript, and a call whose
// output was kept is not. The record holds no dispatch and no
// decision of a kept call, since each names a function_call item, so a
// kept call is [agentturn.PendingUnknown]: it may have run, and one that
// was held for a person reads no differently.
func Pending(s *agentsession.Session, opts ...ReadOption) ([]agentturn.PendingCall, error) {
	pending, _, err := pendingCalls(s, opts)
	return pending, err
}

// ReadOption configures how [Pending], [AgentOptions],
// [ReplayAnswers], [Transcript], [TranscriptModels] and [OwedNotes] read
// a session. [WithOrigins], [WithBlobs] and [WithContext] make one.
type ReadOption struct {
	apply func(*origins)
}

// WithContext has [Pending] and [AgentOptions] read a fork's origins,
// and a sidecar session's blobs, under ctx, so a deadline or a cancellation on it ends the reads;
// without it they read under context.Background(). [ReplayAnswers]
// takes a context of its own and reads under that one whatever this
// option says.
func WithContext(ctx context.Context) ReadOption {
	return ReadOption{apply: func(o *origins) { o.ctx = ctx }}
}

// WithOrigins has [Pending], [AgentOptions] and [ReplayAnswers] read a
// fork's origin through r, the store that holds it: a call in the
// fork's prefix with no dispatch on the path is read with the
// dispatches the session the fork was made from holds for it, and so
// up a chain of forks, as a call dispatched on a branch a rebase left
// is read. A keyed call dispatched there runs again under its key, and
// one that completed there is answered with its output. An origin r
// does not hold leaves the call as the fork alone reads it; an error
// reading one is returned, and so is [agentsession.ErrOriginChain] for
// a chain of forks that does not end.
func WithOrigins(r agentsession.Reader) ReadOption {
	return ReadOption{apply: func(o *origins) { o.r = r }}
}

// ReadOptions returns the options that have [Pending], [AgentOptions]
// and [ReplayAnswers] read a session as the recorder reads it when it
// is seeded: [WithOrigins] with the recorder's store, when the store
// is an agentsession.Reader, and [WithBlobs] with the reader the
// recorder's blobs are read through, the [WithMedia] writer's when it
// reads and the store's otherwise, so a sidecar session's media comes
// back as data URLs. A caller with a deadline on the reads, a request
// handler for one, adds [WithContext] beside them.
func (r *Recorder) ReadOptions() []ReadOption {
	var opts []ReadOption
	if rd, ok := r.store.(agentsession.Reader); ok {
		opts = append(opts, WithOrigins(rd))
	}
	if br := r.blobReader(); br != nil {
		opts = append(opts, WithBlobs(br))
	}
	return opts
}

// origins reads the sessions a fork was made from. lenient takes an
// origin the reader fails to read, or a chain of forks that does not
// end, as no dispatch found, for a recorder seeding itself, which must
// not fail to open a session over what it reads beside it.
type origins struct {
	ctx     context.Context
	r       agentsession.Reader
	lenient bool
	// blobs reads a sidecar session's blobs, for [WithBlobs].
	blobs agentsession.BlobReader
}

// dispatchOff returns the last dispatch of the call held by the entry
// callEntry that s holds off its path, which a rebase above it leaves,
// and the session holding it: s, or for a call in a fork's prefix with
// none in s, the session the fork was made from, and so up the chain,
// as [agentsession.OriginDispatches] walks it. It returns nil when none
// of them holds one. A dispatch on s's path is the path's to read, a
// withdrawn one included: a withdrawal says that hand-off was never
// made, and the call is what the path says it is.
func (o *origins) dispatchOff(s *agentsession.Session, callEntry string) (*agentsession.Session, *agentsession.DispatchEntry, error) {
	at, ds, err := agentsession.OriginDispatches(o.ctx, o.r, s, callEntry)
	if err != nil {
		if o.lenient {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("session: %w", err)
	}
	if at == s && len(ds) > 0 {
		on := map[string]bool{}
		for _, e := range s.Path(s.Leaf()) {
			on[e.Base().ID] = true
		}
		ds = slices.DeleteFunc(ds, func(d *agentsession.DispatchEntry) bool { return on[d.ID] })
		if len(ds) == 0 && s.Prefix(callEntry) && o.r != nil && s.Header().ParentSession != "" {
			// Every dispatch s holds is on its path, withdrawn: a call
			// in a fork's prefix is then what the session the fork was
			// made from says it is, as for one s never dispatched.
			origin, err := o.r.Read(o.ctx, s.Header().ParentSession)
			if errors.Is(err, agentsession.ErrNoSession) {
				return nil, nil, nil
			}
			if err != nil {
				if o.lenient {
					return nil, nil, nil
				}
				return nil, nil, fmt.Errorf("session: read origin %s: %w", s.Header().ParentSession, err)
			}
			// The origin's own dispatches are off the fork's path, so
			// they are read as they stand.
			if at, ds, err = agentsession.OriginDispatches(o.ctx, o.r, origin, callEntry); err != nil {
				if o.lenient {
					return nil, nil, nil
				}
				return nil, nil, fmt.Errorf("session: %w", err)
			}
		}
	}
	if len(ds) == 0 {
		return nil, nil, nil
	}
	return at, ds[len(ds)-1], nil
}

// pendingCalls is [Pending], with the entry each call's Ran was read
// from by call ID, for the origin of the answer [ReplayAnswers] gives
// it. The origins are read under the context the last [WithContext] in
// opts gives, which [ReplayAnswers] appends its own as, and under
// context.Background() without one.
func pendingCalls(s *agentsession.Session, opts []ReadOption) ([]agentturn.PendingCall, map[string]ranFrom, error) {
	if s.Leaf() == "" {
		return nil, nil, nil
	}
	o := &origins{ctx: context.Background()}
	for _, opt := range opts {
		if opt.apply != nil {
			opt.apply(o)
		}
	}
	path := s.Path(s.Leaf())
	calls, kept, err := unansweredAt(s, path)
	if err != nil {
		return nil, nil, err
	}
	var out []agentturn.PendingCall
	ranAt := map[string]ranFrom{}
	m := resolverFor(s, opts)
	withdrawn := withdrawnDispatches(path)
	open := openQuestions(path)
	nested := nestedRecords(path)
	for _, c := range calls {
		p := agentturn.PendingCall{Call: c.Call, Reason: agentturn.PendingUnknown}
		// ranIn is the session whose path holds the output p.Ran is,
		// whose blobs it names.
		ranIn := s.ID()
		state := c.State(s.Header())
		never := allWithdrawn(c, withdrawn)
		switch state {
		case agentsession.CallHeld:
			p.Reason, p.Dispatched = agentturn.PendingDeferred, len(c.Dispatches) > 0 && !never
			p.Decision = holdDecision(c)
		case agentsession.CallInFlight:
			p.Reason = agentturn.PendingAborted
			if never {
				// Every hand-off was withdrawn before the tool ran.
				p.Reason = agentturn.PendingUndispatched
			}
		case agentsession.CallAnswered:
			p.Reason = agentturn.PendingAnswered
		case agentsession.CallRejected:
			p.Reason = agentturn.PendingRejected
			if p.Refused, err = refusal(s, c.Call.CallID); err != nil {
				return nil, nil, err
			}
		case agentsession.CallNeverStarted:
			p.Reason = agentturn.PendingUndispatched
		case agentsession.CallReturned:
			// Its tool returned before its output joined the path: the
			// result on the path is its outcome, owed as its output, and
			// it is not run again.
			p.Reason = agentturn.PendingReturned
			if out, ok := c.Result.Item.(*openresponses.FunctionCallOutput); ok {
				p.Ran, p.RanWhere = out, returnedReason
				ranAt[p.Call.CallID] = ranFrom{entry: c.Result.ID, failed: c.Result.Failed}
			}
		}
		// A call with no dispatch on the path may have one on a branch
		// a rebase left, or in the session a fork was made from: it was
		// handed to its tool there, so it may have run, and a run of it
		// again repeats that hand-off.
		var off *agentsession.Call
		if len(c.Dispatches) == 0 && (state == agentsession.CallHeld || state == agentsession.CallNeverStarted || state == agentsession.CallUnknown) {
			at, d, err := o.dispatchOff(s, c.Entry.ID)
			if err != nil {
				return nil, nil, err
			}
			if d != nil {
				if off, err = callAt(at, d, c.Entry.ID); err != nil {
					return nil, nil, err
				}
				// The call ran where its dispatch is when its output
				// follows it there: that is its outcome.
				var entry string
				var failed bool
				if p.Ran, entry, failed = outputAfterFailed(at, d, c.Entry.ID); p.Ran != nil {
					ranAt[p.Call.CallID], p.RanWhere = ranFrom{entry: entry, failed: failed}, ranOffReason
					ranIn = at.ID()
					if at != s {
						p.RanWhere = ranInOriginReason
					}
				}
				if state == agentsession.CallHeld {
					p.Dispatched = true
				} else {
					p.Reason = agentturn.PendingAborted
				}
			}
		}
		var args string
		switch {
		case p.Reason == agentturn.PendingDeferred && !p.Dispatched:
			// A held call runs, when approved, with the arguments the
			// decision that held it gave it.
			args = c.Args()
		case p.Reason == agentturn.PendingUndispatched:
			args = approvedArgs(c)
		case !p.MayHaveRun():
		case off != nil:
			p.IdempotencyKey, args = off.IdempotencyKey(), off.DispatchedArgs()
		case len(c.Dispatches) > 0:
			p.IdempotencyKey, args = c.IdempotencyKey(), c.DispatchedArgs()
		default:
			args = c.Args()
		}
		if args != "" && !sameJSON(json.RawMessage(args), c.Call.Arguments) {
			p.Args = json.RawMessage(args)
		}
		p.Question = open[c.Call.CallID]
		p.Nested = nested[c.Call.CallID]
		if p.Ran != nil {
			ran, err := m.item(ranIn, p.Ran)
			if err != nil {
				return nil, nil, err
			}
			p.Ran = ran.(*openresponses.FunctionCallOutput)
		}
		out = append(out, p)
	}
	if len(kept) > 0 {
		for _, call := range kept {
			out = append(out, agentturn.PendingCall{Call: call, Reason: agentturn.PendingUnknown, Question: open[call.CallID], Nested: nested[call.CallID]})
		}
		order := callOrder(path)
		slices.SortStableFunc(out, func(a, b agentturn.PendingCall) int {
			return cmp.Compare(order[a.Call.CallID], order[b.Call.CallID])
		})
	}
	if len(out) > 0 {
		notes := lastHeldNotes(path)
		for i := range notes {
			if notes[i].Item, err = m.item(s.ID(), notes[i].Item); err != nil {
				return nil, nil, err
			}
		}
		out[len(out)-1].Notes = notes
	}
	return out, ranAt, nil
}

// approvedArgs returns the arguments c, a call that has not been handed to
// its tool, was approved with, and "" when the record does not say anyone
// decided on any: those in force when a proceed answered the call's hold,
// and else those a decider other than the policy gave it. A rewrite after
// that, or one of a call nobody was asked about, is a hook's, which it
// makes again.
func approvedArgs(c *agentsession.Call) string {
	cur, approved, held := c.Call.Arguments, "", false
	for _, d := range c.Decisions {
		if len(d.Args) > 0 {
			cur = string(d.Args)
		}
		switch d.Verdict {
		case agentsession.VerdictHold:
			approved, held = "", true
		case agentsession.VerdictProceed:
			if held || len(d.Args) > 0 && d.By != agentsession.ByPolicy {
				approved = cur
			}
			held = false
		}
	}
	return approved
}

// unansweredAt returns the calls on path, the session's path to its leaf,
// that have no output, as an agent holding its transcript reads it: the
// function_call items the format reads as pending, less those whose
// output the filter kept from the model, and the calls it kept that the
// transcript still holds, a compaction folding them away as it does any
// item. The format has neither a call nor an output in a custom entry, so
// it reads a kept call as no call and a kept output as none.
func unansweredAt(s *agentsession.Session, path []agentsession.Entry) (calls []*agentsession.Call, kept []*openresponses.FunctionCall, err error) {
	if calls, err = s.PendingCalls(s.Leaf()); err != nil {
		return nil, nil, fmt.Errorf("session: pending calls at leaf: %w", err)
	}
	// An output answers the last call of its ID before it, and no later
	// one: the ID of a kept call a compaction folded away is not
	// reserved, so a call made after it may take it.
	last := map[string]string{} // the entry of each ID's last call
	answered := map[string]bool{}
	var keptAt []agentsession.Entry
	for _, e := range path {
		switch v := itemAt(e).(type) {
		case *openresponses.FunctionCall:
			last[v.CallID] = e.Base().ID
			if _, ok := e.(*agentsession.CustomEntry); ok {
				keptAt = append(keptAt, e)
			}
		case *openresponses.FunctionCallOutput:
			answered[last[v.CallID]] = true
		}
	}
	calls = slices.DeleteFunc(calls, func(c *agentsession.Call) bool { return answered[c.Entry.ID] })
	keptAt = slices.DeleteFunc(keptAt, func(e agentsession.Entry) bool { return answered[e.Base().ID] })
	if len(keptAt) == 0 {
		return calls, nil, nil
	}
	cx, err := s.Context()
	if err != nil {
		return nil, nil, fmt.Errorf("session: context at leaf: %w", err)
	}
	_, held := agentTranscriptOf(cx)
	for _, e := range keptAt {
		if slices.Contains(held, e.Base().ID) {
			kept = append(kept, itemAt(e).(*openresponses.FunctionCall))
		}
	}
	return calls, kept, nil
}

// itemAt returns the item of the agent's transcript e holds, an item
// entry's or one kept from the model ([MarkedItem]), and nil for any
// other entry.
func itemAt(e agentsession.Entry) openresponses.Item {
	switch v := e.(type) {
	case *agentsession.ItemEntry:
		return v.Item
	case *agentsession.CustomEntry:
		if item, _, ok := MarkedItem(v); ok {
			return item
		}
	}
	return nil
}

// callOrder returns the position on path of each function call, by call
// ID.
func callOrder(path []agentsession.Entry) map[string]int {
	order := map[string]int{}
	for i, e := range path {
		if call, ok := itemAt(e).(*openresponses.FunctionCall); ok {
			order[call.CallID] = i
		}
	}
	return order
}

// nestedRecords reads the [NestedCallNS] entries on path into what
// each call's tool did through agentturn.Invoke, by the call of the
// path the nested calls were made under, whatever their depth, each
// nested call once, in the order the path first names it: its last
// hand-off no consumer withdrew, and how it ended, unless it was cut
// off.
func nestedRecords(path []agentsession.Entry) map[string][]agentturn.NestedRecord {
	type state struct {
		rec  agentturn.NestedRecord
		ran  json.RawMessage
		keys []string
	}
	byID := map[string]*state{}
	var order []string
	for _, e := range path {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != NestedCallNS {
			continue
		}
		var n NestedCall
		if json.Unmarshal(c.Data, &n) != nil || n.CallID == "" {
			continue
		}
		st := byID[n.CallID]
		if st == nil {
			st = &state{rec: agentturn.NestedRecord{CallID: n.CallID, Parent: n.Parent, Name: n.Name}}
			byID[n.CallID] = st
			order = append(order, n.CallID)
		}
		switch n.Phase {
		case agentsession.RunStart:
			if st.rec.Args == nil {
				st.rec.Args = n.Invoked
				if st.rec.Args == nil {
					st.rec.Args = n.Args
				}
			}
			st.ran = n.Args
		case nestedDispatch:
			st.keys = append(st.keys, n.IdempotencyKey)
		case agentsession.RunEnd:
			if n.Withdrawn && len(st.keys) > 0 {
				// The hand-off was withdrawn before the tool ran.
				st.keys = st.keys[:len(st.keys)-1]
			}
			if !n.Cut && !n.Withdrawn {
				st.rec.Ended = true
				st.rec.Result = agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: n.Output, Parts: n.Parts}, Terminate: n.Terminate}
				if n.Details != nil {
					st.rec.Result.Details = agentturn.RecordedDetails{NS: n.Details.NS, Data: n.Details.Data}
				}
				st.rec.Err, st.rec.Blocked, st.rec.Reason = n.Error, n.Blocked, n.Reason
			}
		}
	}
	out := map[string][]agentturn.NestedRecord{}
	for _, id := range order {
		st := byID[id]
		if len(st.keys) > 0 {
			st.rec.Dispatched, st.rec.IdempotencyKey = true, st.keys[len(st.keys)-1]
			if st.ran != nil && !sameJSON(st.ran, string(st.rec.Args)) {
				st.rec.DispatchArgs = st.ran
			}
		}
		root := st.rec.Parent
		for range len(order) {
			up, ok := byID[root]
			if !ok {
				break
			}
			root = up.rec.Parent
		}
		out[root] = append(out[root], st.rec)
	}
	return out
}

// outputAfter is the output of the call held by the entry callEntry
// on a branch through its dispatch d, the last such the session holds,
// and the ID of its entry, or nil and "" when no branch through d
// holds one. An output an answer decision put there is not what the
// call returned but what someone said of it, an outcome unknown among
// them, and is passed over.
func outputAfter(s *agentsession.Session, d *agentsession.DispatchEntry, callEntry string) (*openresponses.FunctionCallOutput, string) {
	out, entry, _ := outputAfterFailed(s, d, callEntry)
	return out, entry
}

// outputAfterFailed is [outputAfter], and whether that output's entry
// is marked failed.
func outputAfterFailed(s *agentsession.Session, d *agentsession.DispatchEntry, callEntry string) (*openresponses.FunctionCallOutput, string, bool) {
	var out *openresponses.FunctionCallOutput
	entry, failed := "", false
	for _, e := range s.Entries() {
		ie, ok := e.(*agentsession.ItemEntry)
		if !ok {
			continue
		}
		if o, ok := ie.Item.(*openresponses.FunctionCallOutput); !ok || o.CallID != d.CallID {
			continue
		}
		for _, c := range agentsession.Calls(s.Path(ie.ID)) {
			if c.Entry.ID == callEntry && c.Output == ie && slices.Contains(c.Dispatches, d) && !c.Answered() {
				out, entry, failed = ie.Item.(*openresponses.FunctionCallOutput), ie.ID, ie.Failed
			}
		}
	}
	return out, entry, failed
}

// subsessionOn is the child session the path to entry links to the
// call callID, through a subsession link, or "" when it holds none. A
// link naming a callee in another system, or a cancel notice, names no
// child of this store and is passed over.
func subsessionOn(s *agentsession.Session, entry, callID string) string {
	child := ""
	for _, e := range s.Path(entry) {
		if l, ok := e.(*agentsession.LinkEntry); ok && l.Rel == agentsession.RelSubsession && l.CallID == callID && l.URL == "" && l.Cancel == "" {
			child = l.Session
		}
	}
	return child
}

// callAt is the call held by the entry callEntry as the path to the
// dispatch d reads it, d its last dispatch.
func callAt(s *agentsession.Session, d *agentsession.DispatchEntry, callEntry string) (*agentsession.Call, error) {
	calls, err := s.Calls(d.ID)
	if err != nil {
		return nil, fmt.Errorf("session: calls at dispatch: %w", err)
	}
	for _, c := range calls {
		if c.Entry.ID == callEntry {
			return c, nil
		}
	}
	return nil, fmt.Errorf("session: dispatch %s names call entry %s, which is not on its path", d.ID, callEntry)
}

// AgentOptions returns the options that seed an agent with the
// session at its leaf: the context's items, the pending calls as
// [Pending] reads them, so the agent's Resume holds only the calls
// that may have run to the replay rule, with the notes waiting on them
// (agentturn.WithPending), the notes owed after outputs already on the
// path as [OwedNotes] reads them (agentturn.WithNotes), and every call
// ID in the
// session as reserved, [CallIDs], so a call the model makes does not
// take the ID of one a compaction folded out of the context or another
// branch holds, which the format refuses. It is what a host resuming a
// session passes to agentturn.New. [WithOrigins] reads a fork's origin
// as [Pending] does. The transcript is [Transcript]'s, its reasoning
// items attributed as [TranscriptModels] attributes them, so the loop
// leaves another model's out of each request after a resume, as it
// does for the items its own runs produced, and the person's own
// messages of it marked as [TranscriptMarks] reads them, so a fold
// after the resume keeps them verbatim as one before it did
// (agentturn.WithPersonMessages; #298). In a sidecar session every
// item it hands the agent carries its media as data URLs, each
// sidecar: reference resolved through [WithBlobs], which
// [Recorder.ReadOptions] carries, and it fails with [ErrNoBlobReader]
// for one it has no reader to resolve.
func AgentOptions(s *agentsession.Session, opts ...ReadOption) ([]agentturn.Option, error) {
	items, models, persons, triggers, pending, owed, ids, err := agentState(s, opts)
	if err != nil {
		return nil, err
	}
	return []agentturn.Option{agentturn.WithTranscript(items), agentturn.WithReasoningModels(models), agentturn.WithPersonMessages(persons), agentturn.WithItemTriggers(triggers), agentturn.WithPending(pending), agentturn.WithNotes(owed), agentturn.WithReservedCallIDs(ids)}, nil
}

// Transcript returns the agent's transcript at the session's leaf: the
// context's items, with each item the filter kept from the model, an
// app-only input or a model's output, which the path holds as a custom
// entry marked with [ResponseIDMember] and the context leaves out, put
// back where it was, as the loop held it, so a transform that reads the
// whole transcript, compact's among them, sees after a resume what it
// saw before. It is the transcript
// [AgentOptions] seeds an agent with, and the one to give
// Agent.SetTranscript after [Recorder.Rebase] or to seed the agent of
// a [Start] on a base with, its media resolved to data URLs in a
// sidecar session as [AgentOptions] resolves it, through [WithBlobs];
// Context.Items differs from it by those
// items, which the filter keeps out of every request anyway, and by
// the reasoning the omit setting's other_models rule leaves out of a
// request to the model at the leaf, which a request to another model
// may hold. The items omit lists, and the outputs and images it sends
// as placeholders, are as the context has them, so a trim the record
// describes holds after a restart (#233). [TranscriptModels] says
// which model produced each reasoning item so the loop leaves out of
// a request what that model must not be sent. Each call decodes those
// items afresh.
func Transcript(s *agentsession.Session, opts ...ReadOption) (openresponses.Items, error) {
	cx, err := s.Context()
	if err != nil {
		return nil, fmt.Errorf("session: context at leaf: %w", err)
	}
	items, _ := agentTranscriptOf(cx)
	if err := resolverFor(s, opts).items(s.ID(), items); err != nil {
		return nil, err
	}
	return items, nil
}

// TranscriptModels returns [Transcript]'s transcript and which model
// produced each of its reasoning items, keyed to those very items: the
// model of the settings in force on the path when the response that
// produced the item was written, which is the request's model, the
// Config.ModelName the loop compares. A reasoning item no response
// produced, or one whose response ran under no recorded model, is left
// out, and the loop sends it to every model. A host seeding an agent
// by hand gives both, the transcript to Agent.SetTranscript or
// agentturn.WithTranscript and the models to
// agentturn.WithReasoningModels or agentturn.ContextWithReasoningModels;
// attribution holds an item by identity, so models attributes no other
// copy of the transcript.
func TranscriptModels(s *agentsession.Session, opts ...ReadOption) (openresponses.Items, agentturn.ReasoningModels, error) {
	items, models, _, err := TranscriptMarks(s, opts...)
	return items, models, err
}

// TranscriptMarks is [TranscriptModels] with, beside it, which messages
// of the transcript whom the agent works for wrote (agentturn.PersonMessages),
// the person or, in the record of an agent front/a2a served, its caller,
// keyed to those very items, for
// agentturn.WithPersonMessages, Agent.SetPersonMessages or
// agentturn.ContextWithPersonMessages, so a transform keeps them after
// a resume as it did before (#298). A message is the person's when its
// entry reads as theirs by agentsession RFC 0001's trigger rule
// (agentsession.WordsOf) and is neither hidden nor copied, which
// agentturn writes without the kind human: a user message whose source
// has the kind human, composed from no instruction layers and
// forwarded from no link. A caller's is the same of a source of the kind
// agentturn.TriggerA2A, and stays no person's words to WordsOf. One a fold
// pinned, which the context holds
// from its compaction entry, is the person's when the path before it
// holds that message, as written, as the person's. The compaction entry
// holds its pinned items by value and names no entry for them, so that
// match is by content: a pinned item byte-identical to a message the
// person wrote earlier on the path, an item [compact.WithPin] kept or
// a short "yes" a host composed the same as the person's, reads as
// the person's too. A record whose writer stamped human on what it
// composed, as one before format 0.21 may have, is read as written.
func TranscriptMarks(s *agentsession.Session, opts ...ReadOption) (openresponses.Items, agentturn.ReasoningModels, agentturn.PersonMessages, error) {
	items, models, persons, _, err := transcriptMarks(s, opts)
	return items, models, persons, err
}

// transcriptMarks is [TranscriptMarks] with, beside the marks, the
// trigger each item arrived under, read from the source of its entry,
// keyed to those very items for agentturn.WithItemTriggers: the origin
// of an event the frame names.
func transcriptMarks(s *agentsession.Session, opts []ReadOption) (openresponses.Items, agentturn.ReasoningModels, agentturn.PersonMessages, agentturn.ItemTriggers, error) {
	cx, err := s.Context()
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("session: context at leaf: %w", err)
	}
	items, entries := agentTranscriptOf(cx)
	path := s.Path(s.Leaf())
	// Whose words each item is, read from the items as the path holds
	// them, before a sidecar's media is resolved.
	theirs := personsOf(path, items, entries)
	if err := resolverFor(s, opts).items(s.ID(), items); err != nil {
		return nil, nil, nil, nil, err
	}
	produced := producedModels(path)
	models := agentturn.ReasoningModels{}
	persons := agentturn.PersonMessages{}
	triggers := agentturn.ItemTriggers{}
	byID := make(map[string]*agentsession.ItemEntry)
	for _, e := range path {
		if ie, ok := e.(*agentsession.ItemEntry); ok && ie.Source != nil {
			byID[ie.ID] = ie
		}
	}
	for i, item := range items {
		if ie := byID[entries[i]]; ie != nil && strings.Contains(item.ItemType(), ":") {
			// The source an entry holds says where the item came from,
			// which the item alone does not: an event's origin.
			triggers[item] = agentTrigger(ie.Source)
		}
		if m, ok := item.(*openresponses.Message); ok && theirs[i] {
			persons[m] = true
		}
		r, ok := item.(*openresponses.ReasoningItem)
		if !ok {
			continue
		}
		if model := produced[entries[i]]; model != "" {
			models[r] = model
		}
	}
	return items, models, persons, triggers, nil
}

// personsOf reports, for each of items, which entries names, whether
// it is a message the person wrote, as [TranscriptMarks] reads it.
func personsOf(path []agentsession.Entry, items openresponses.Items, entries []string) []bool {
	byID := make(map[string]agentsession.Entry, len(path))
	// The person's messages of the path, as written, for a pinned copy
	// of one to be matched with.
	var written [][]byte
	for _, e := range path {
		byID[e.Base().ID] = e
		if ie, ok := e.(*agentsession.ItemEntry); ok && workedFor(ie) {
			if c, ok := canonicalValue(ie.Item); ok {
				written = append(written, c)
			}
		}
	}
	out := make([]bool, len(items))
	for i, item := range items {
		if m, ok := item.(*openresponses.Message); !ok || m.Role != openresponses.RoleUser {
			continue
		}
		switch e := byID[entries[i]].(type) {
		case *agentsession.ItemEntry:
			out[i] = workedFor(e)
		case *agentsession.CompactionEntry:
			// The summary is the compaction's too; a pinned message is
			// told from it by being one the path holds as the person's.
			if c, ok := canonicalValue(item); ok {
				out[i] = slices.ContainsFunc(written, func(w []byte) bool { return bytes.Equal(w, c) })
			}
		}
	}
	return out
}

// workedFor reports whether e holds a message whom the agent works for wrote:
// one agentsession.WordsOf reads as the person's, or a caller's, composed from
// no instruction layers and come from no link, that is neither hidden nor
// copied, which agentturn never writes as the person's (#303).
func workedFor(e *agentsession.ItemEntry) bool {
	if e.CopiedFrom != nil || e.Visible != nil && !*e.Visible {
		return false
	}
	return agentsession.WordsOf(e) == agentsession.WordsPerson || callerEntry(e)
}

// callerEntry reports whether e holds a message front/a2a made of what the
// agent's caller sent, hidden or copied ones aside.
func callerEntry(e *agentsession.ItemEntry) bool {
	m, ok := e.Item.(*openresponses.Message)
	return ok && m.Role == openresponses.RoleUser && e.Source != nil && e.Source.Kind == agentturn.TriggerA2A && e.Layers() == nil && e.FromLink == ""
}

// callersOf returns what the caller's messages on path say, each true, and
// false for one that another user message of the path says too: which of the
// two a copy is, the record does not say.
func callersOf(path []agentsession.Entry) map[string]bool {
	var out map[string]bool
	for _, e := range path {
		ie, ok := e.(*agentsession.ItemEntry)
		if !ok || !callerEntry(ie) || !workedFor(ie) {
			continue
		}
		if c, ok := canonicalValue(ie.Item); ok {
			if out == nil {
				out = map[string]bool{}
			}
			out[string(c)] = true
		}
	}
	for _, e := range path {
		if ie, ok := e.(*agentsession.ItemEntry); ok && len(out) > 0 && !workedFor(ie) {
			if c, ok := canonicalValue(ie.Item); ok && out[string(c)] {
				out[string(c)] = false
			}
		}
	}
	return out
}

// callersIn returns the messages of t that w's record says the agent's caller
// wrote, known by what they say.
func (w *writer) callersIn(t agentturn.Transcript) agentturn.PersonMessages {
	out := agentturn.PersonMessages{}
	for _, item := range t {
		if m, ok := item.(*openresponses.Message); ok && len(w.callers) > 0 && m.Role == openresponses.RoleUser {
			if c, ok := canonicalValue(w.recordForm(m)); ok && w.callers[string(c)] {
				out[m] = true
			}
		}
	}
	return out
}

// producedModels returns, for each entry of path that holds a
// reasoning item a response produced, the model of the settings in
// force when it was written: the ones its request carried, which the
// recorder settles before the response's first item. An entry written
// under no model is left out.
func producedModels(path []agentsession.Entry) map[string]string {
	produced := map[string]string{}
	var settings agentsession.Settings
	for _, e := range path {
		switch v := e.(type) {
		case *agentsession.ConfigEntry:
			settings = settings.Apply(v)
		case *agentsession.ItemEntry:
			if _, ok := v.Item.(*openresponses.ReasoningItem); ok && v.ResponseID != "" && settings.Model != "" {
				produced[v.ID] = settings.Model
			}
		case *agentsession.CustomEntry:
			if _, _, ok := MarkedItem(v); ok && v.NS == openresponses.ItemTypeReasoning && settings.Model != "" {
				produced[v.ID] = settings.Model
			}
		}
	}
	return produced
}

// transcriptOf is the whole of what the path holds for cx's context, as
// a writer seeded there compares requests with it, with
// the ID of the entry contributing each item, and whether that entry
// is a custom entry, outside the context, one [MarkedItem] decodes. The
// items the omit setting leaves out of a request to the model at the
// leaf are in it, where the path holds them, and an item it sends with
// a placeholder in place of an output or an image is in it as the
// path holds it. folded marks the items a compaction contributes.
func transcriptOf(cx agentsession.Context) (items openresponses.Items, entries []string, custom, folded []bool) {
	omitted := make(map[agentsession.Entry]bool, len(cx.OmittedItems))
	for _, o := range cx.OmittedItems {
		omitted[o.Entry] = true
	}
	j := 0
	for _, e := range cx.Entries {
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			if omitted[e] || j < len(cx.ItemEntries) && cx.ItemEntries[j] == e {
				items, entries, custom, folded = append(items, ie.Item), append(entries, ie.ID), append(custom, false), append(folded, false)
			}
			if !omitted[e] && j < len(cx.ItemEntries) && cx.ItemEntries[j] == e {
				j++
			}
			continue
		}
		// A compaction contributes its summary and its pins in a row.
		for ; j < len(cx.ItemEntries) && cx.ItemEntries[j] == e; j++ {
			items, entries, custom, folded = append(items, cx.Items[j]), append(entries, e.Base().ID), append(custom, false), append(folded, true)
		}
		c, ok := e.(*agentsession.CustomEntry)
		if !ok {
			continue
		}
		if item, _, ok := MarkedItem(c); ok {
			items, entries, custom, folded = append(items, item), append(entries, c.ID), append(custom, true), append(folded, false)
		}
	}
	return items, entries, custom, folded
}

// agentTranscriptOf is the transcript an agent continuing cx holds, as
// [Transcript] gives it, with the ID of the entry contributing each
// item: the context's items as the omit in force sends them, so a trim
// the record describes survives a restart rather than coming back
// whole, the item entries omit lists left out and the outputs and
// image parts it reaches as its placeholders, except the reasoning its
// other_models rule leaves out, which the loop leaves out itself by its
// attribution and sends again to the model that produced it; and the
// items the filter kept from the model, from their custom entries.
func agentTranscriptOf(cx agentsession.Context) (items openresponses.Items, entries []string) {
	reasoning := make(map[agentsession.Entry]bool, len(cx.OmittedItems))
	for _, o := range cx.OmittedItems {
		if o.Reason == agentsession.OmitOtherModels {
			reasoning[o.Entry] = true
		}
	}
	j := 0
	for _, e := range cx.Entries {
		if ie, ok := e.(*agentsession.ItemEntry); ok && reasoning[e] {
			items, entries = append(items, ie.Item), append(entries, ie.ID)
			continue
		}
		for ; j < len(cx.ItemEntries) && cx.ItemEntries[j] == e; j++ {
			items, entries = append(items, cx.Items[j]), append(entries, e.Base().ID)
		}
		if c, ok := e.(*agentsession.CustomEntry); ok {
			if item, _, ok := MarkedItem(c); ok {
				items, entries = append(items, item), append(entries, c.ID)
			}
		}
	}
	return items, entries
}

// CallIDs returns the call ID of every function call in the session,
// on every branch, those a compaction folded out of a context included:
// the IDs agentturn.WithReservedCallIDs keeps a call the model makes
// from taking, since the format names one call by a call ID in the
// whole session and refuses one another branch holds. A rewind or a
// fork leaves the calls of the branch it left in the session.
func CallIDs(s *agentsession.Session) ([]string, error) {
	var ids []string
	for _, e := range s.Entries() {
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			if call, ok := ie.Item.(*openresponses.FunctionCall); ok && call.CallID != "" {
				ids = append(ids, call.CallID)
			}
		}
	}
	return ids, nil
}

// ReplayAnswers applies agenttool's rule for running a call again to
// the calls pending at the session's leaf, and returns an answer for
// each that is not held, by policy, in the order of the path. A call
// that never started is approved, and Agent.Resume puts that approval
// to the agent's BeforeToolCall, since nothing has decided the call:
// the policy still rules on it. A call a reject decision refused
// before its output was written is answered with the reject's reason
// as its output, the refusal it is owed. A call that may have run, in flight
// when the record stopped or one the file cannot say about, is
// ambiguous: it is approved when its tool, looked up in tools by name,
// says replay is safe for the arguments its last dispatch ran with,
// or keyed and that dispatch carries a key, and the approval then
// carries those arguments and that key, with the reason "run again:
// safe" or "run again: keyed"; and it is answered with
// [agentturn.OutcomeUnknown] otherwise, including when no tool has its
// name, with a reason saying which: "not run again: no tool", "not run
// again: keyed without a key" or "not run again: replay unknown"; when
// the path holds a question asked under the call that nothing
// answered, an [ElicitationNS] ask with no answer naming it, the call
// was waiting on a person when the run was cut, and the reason goes on
// to name the question and the call it was about. A call that may have
// run whose path holds a started [agenttool.Background] record of kind
// [agenttool.BackgroundKindTask] naming it, ended or not, handed its
// work to a task, which exists whether or not the call's output was
// written: its tool is not asked, since running the call again would
// start the work twice, and it is answered with an output saying the
// task's result follows as a message, with the reason "not run again:
// started as task" and the task's ID; the host resumes the task or
// ends it as lost and delivers its end, and [OpenTasks] lists the ones
// still to do (experimental, agenttool RFC 0002). A
// call that may have run because its only dispatch is on a branch a
// rebase left, and that its tool completed there, ran: it is answered
// with the output that branch holds, with the reason "ran on a branch
// the rebase left", and its tool is not asked; an output an answer put
// there, which says what someone made of the call rather than what it
// returned, leaves the call to the rule above. With [WithOrigins], so is a
// call in a fork's prefix that completed in the session the fork was
// made from, with the reason "ran in the session this one forks". A
// recorder writes either answer as an answer decision before the
// output. Either answer names the entry of the output it repeats as
// its Origin, which the loop carries unread to the run's context, and
// the recorder, finding that the branch of this session holding that
// entry links the call to a child session, a tools/agent child's,
// writes the same subsession link for the call on the new branch
// before the answer, so the record ties the output to the child
// session that produced it rather than to nothing; the links that
// branch holds to callees in another system, which tools/a2a records,
// come with it the same way, each with its cancel notice, if it has
// one, naming the copy. In a fork no link is written, since a
// subsession link names a child of the session that writes it and the
// child is the origin's, and the callees in another system are the
// origin's work, whose cancels the origin sent: the recorder writes the
// output with copied_from naming the origin and the origin's output
// entry, with that entry's trust, and a reader reaches the child
// through the origin's link for the call on the origin's path to that
// entry, which the fork's own prefix lacks when the fork was based at
// the call. A call an answer ended before its output was written gets
// [agentturn.OutcomeUnknown] as that output, since the record holds
// the answer and not the output it gave. A held call is waiting for
// someone and is the caller's to answer, a call held after its
// dispatch included; [Pending] lists it as deferred.
//
// A call a filter kept from the model is answered with
// [agentturn.OutcomeUnknown], with the reason "not run again: kept from
// the model", whatever its tool says of replay: the record holds no
// dispatch and no decision of it, so it may have run, and it may have
// been held for a person, which a run of it now would pass over. One
// that was held and never ran is answered the same way, and the person
// is not asked again.
//
// The answers are what a host passes to Agent.Resume after [Resume],
// with its own for the held calls, once the agent is seeded with
// [AgentOptions]. They are read against what the record says of each
// call: an agent seeded with the context's items alone reads every
// pending call as one that may have run, and holds the approval of a
// call that never started to the replay rule.
func ReplayAnswers(ctx context.Context, s *agentsession.Session, tools []agenttool.Tool, opts ...ReadOption) ([]agentturn.Answer, error) {
	pending, ranAt, err := pendingCalls(s, append(slices.Clone(opts), WithContext(ctx)))
	if err != nil {
		return nil, err
	}
	set := agenttool.Set(tools)
	var tasks map[string]agenttool.Background
	kept := map[string]bool{}
	if len(pending) > 0 && s.Leaf() != "" {
		path := s.Path(s.Leaf())
		tasks = startedTasks(path)
		_, calls, err := unansweredAt(s, path)
		if err != nil {
			return nil, err
		}
		for _, call := range calls {
			kept[call.CallID] = true
		}
	}
	var out []agentturn.Answer
	for _, p := range pending {
		id := p.Call.CallID
		if kept[id] {
			out = append(out, agentturn.OutcomeUnknown(id).WithReason(keptCallReason).WithBy(agentsession.ByPolicy))
			continue
		}
		var ans agentturn.Answer
		switch p.Reason {
		case agentturn.PendingDeferred:
			continue
		case agentturn.PendingUndispatched:
			ans = agentturn.Approve(id)
		case agentturn.PendingAnswered:
			ans = agentturn.OutcomeUnknown(id)
		case agentturn.PendingReturned:
			// The result is the call's outcome; see the default case.
			out := &openresponses.FunctionCallOutput{CallID: id, Status: p.Ran.Status, Output: p.Ran.Output}
			if openresponses.ItemIsError(p.Ran) {
				// The output the run sent said it was an error result.
				out = openresponses.MarkError(out)
			}
			ans = agentturn.Output(out).WithReason(p.RanWhere).WithOrigin(ranAt[id].entry)
			if ranAt[id].failed {
				ans = ans.WithFailed()
			}
		case agentturn.PendingRejected:
			// Marked as the live refusal is, an error result.
			ans = agentturn.Output(openresponses.MarkError(&openresponses.FunctionCallOutput{CallID: id, Output: openresponses.FunctionCallOutputData{Text: p.Refused}}))
		default:
			if p.Ran != nil {
				// The call ran on the branch its dispatch is on, and the
				// session holds what it returned: that is its outcome. One
				// the session a fork was made from holds is given whole,
				// its item ID and members of its own included, since the
				// fork's recorder writes it as a copy of that entry.
				out := &openresponses.FunctionCallOutput{CallID: id, Status: p.Ran.Status, Output: p.Ran.Output}
				if openresponses.ItemIsError(p.Ran) {
					out = openresponses.MarkError(out)
				}
				if p.RanWhere == ranInOriginReason {
					whole := *p.Ran
					out = &whole
				}
				ans = agentturn.Output(out).WithReason(p.RanWhere).WithOrigin(ranAt[id].entry)
				if ranAt[id].failed {
					ans = ans.WithFailed()
				}
				break
			}
			if b, ok := tasks[id]; ok {
				// The call started a task: its work exists, ended or
				// not, and a host may already have ended a lost one.
				ans = startedTaskAnswer(id, b)
				break
			}
			ans = replayAnswer(ctx, set, p)
			if q := p.Question; q != nil && ans.Output != nil {
				// The call was waiting on a person when the run was
				// cut: the answer says so, and what it asked.
				ans = ans.WithReason(ans.Reason + "; " + q.Reason())
			}
		}
		out = append(out, ans.WithBy(agentsession.ByPolicy))
	}
	return out, nil
}

// keptCallReason is the reason of the answer [ReplayAnswers] gives a call
// the filter kept from the model.
const keptCallReason = "not run again: kept from the model"

// openQuestions returns, for each call on path that a question was
// asked under and nothing answered, the last such question, as
// [agentturn.PendingCall.Question] carries it: the [ElicitationNS]
// entries with phase ask that no answer entry after them names in
// asked.
func openQuestions(path []agentsession.Entry) map[string]*agentturn.OpenQuestion {
	type ask struct {
		id, call string
		q        Elicitation
	}
	open := map[string]bool{}
	var asks []ask
	for _, e := range path {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != ElicitationNS || c.CallID == "" {
			continue
		}
		var q Elicitation
		if json.Unmarshal(c.Data, &q) != nil {
			continue
		}
		switch q.Phase {
		case ElicitationAsk:
			open[c.ID] = true
			asks = append(asks, ask{id: c.ID, call: c.CallID, q: q})
		case ElicitationAnswer:
			delete(open, q.Asked)
		}
	}
	var out map[string]*agentturn.OpenQuestion
	for _, a := range asks {
		if !open[a.id] {
			continue
		}
		if out == nil {
			out = map[string]*agentturn.OpenQuestion{}
		}
		q := &agentturn.OpenQuestion{ID: a.id, Message: a.q.Message}
		if a.q.Call != "" {
			q.Call = &agentturn.AskedCall{Parent: a.q.Parent, CallID: a.q.Call, Name: a.q.Tool}
		}
		// The last one asked under the call is the one it waited on.
		out[a.call] = q
	}
	return out
}

// ranOffReason is the reason of the answer [ReplayAnswers] gives a
// call with no dispatch on the path that completed on the branch its
// dispatch is on.
const ranOffReason = "ran on a branch the rebase left"

// ranInOriginReason is the reason of the answer [ReplayAnswers] gives a
// call in a fork's prefix that completed in the session the fork was
// made from.
const ranInOriginReason = "ran in the session this one forks"

// returnedReason is the reason of the answer [ReplayAnswers] gives a
// call whose tool returned, a result on the path, before its output
// joined it.
const returnedReason = "returned before the record stopped"

// ranFrom is the entry a call's Ran was read from, and whether it was
// marked failed.
type ranFrom struct {
	entry  string
	failed bool
}

// refusal is the reason of the last reject decision the session's
// path holds for the call.
func refusal(s *agentsession.Session, callID string) (string, error) {
	calls, err := s.PendingCalls(s.Leaf())
	if err != nil {
		return "", fmt.Errorf("session: pending calls at leaf: %w", err)
	}
	for _, c := range calls {
		if c.Call.CallID != callID {
			continue
		}
		for i := len(c.Decisions) - 1; i >= 0; i-- {
			if c.Decisions[i].Verdict == agentsession.VerdictReject {
				return c.Decisions[i].Reason, nil
			}
		}
	}
	return "", nil
}

// holdDecision is the hook's deferral a held call's latest hold
// decision records: its reason and who held it, as the loop's
// PendingCall.Decision carries them for a call it deferred.
func holdDecision(c *agentsession.Call) *agentturn.ToolDecision {
	for i := len(c.Decisions) - 1; i >= 0; i-- {
		if d := c.Decisions[i]; d.Verdict == agentsession.VerdictHold {
			out := &agentturn.ToolDecision{Action: agentturn.Defer, Reason: d.Reason, By: d.By, Args: d.Args}
			if raw, ok := d.Unknown[SubjectMember]; ok {
				_ = json.Unmarshal(raw, &out.Subject)
			}
			if raw, ok := d.Unknown[HeldMember]; ok {
				_ = json.Unmarshal(raw, &out.Held)
			}
			if raw, ok := d.Unknown[NoteMember]; ok {
				_ = json.Unmarshal(raw, &out.Note)
			}
			if raw, ok := d.Unknown[DeclineTextMember]; ok {
				_ = json.Unmarshal(raw, &out.DeclineText)
			}
			return out
		}
	}
	return nil
}

// holdMembers writes the deferral's [agentturn.ToolDecision.Subject],
// [agentturn.ToolDecision.Held], [agentturn.ToolDecision.Note] and
// [agentturn.ToolDecision.DeclineText] on its hold decision, as
// [SubjectMember], [HeldMember], [NoteMember] and [DeclineTextMember],
// when they are set.
func holdMembers(hold *agentsession.DecisionEntry, d *agentturn.ToolDecision) {
	if d.Subject != "" {
		raw, _ := json.Marshal(d.Subject)
		setMember(&hold.EntryBase, SubjectMember, raw)
	}
	if d.Held {
		setMember(&hold.EntryBase, HeldMember, json.RawMessage("true"))
	}
	if d.Note != "" {
		raw, _ := json.Marshal(d.Note)
		setMember(&hold.EntryBase, NoteMember, raw)
	}
	if d.DeclineText != "" {
		raw, _ := json.Marshal(d.DeclineText)
		setMember(&hold.EntryBase, DeclineTextMember, raw)
	}
}

// setMember sets one member the format does not define on an entry.
func setMember(e *agentsession.EntryBase, name string, raw json.RawMessage) {
	if e.Unknown == nil {
		e.Unknown = make(map[string]json.RawMessage)
	}
	e.Unknown[name] = raw
}

// replayAnswer is the answer to one call that may have run.
func replayAnswer(ctx context.Context, tools agenttool.Set, p agentturn.PendingCall) agentturn.Answer {
	id := p.Call.CallID
	tool, ok := tools.Lookup(p.Call.Name)
	if !ok {
		return agentturn.OutcomeUnknown(id).WithReason("not run again: no tool")
	}
	args := p.Args
	if args == nil {
		args = json.RawMessage(p.Call.Arguments)
	}
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	// The tool is asked under the call it would run as.
	ctx = agenttool.WithCall(ctx, agenttool.Call{ID: id, Args: args, IdempotencyKey: p.IdempotencyKey})
	again := agentturn.ApproveWith(id, p.Args).WithIdempotencyKey(p.IdempotencyKey)
	switch agenttool.ReplayOf(ctx, tool, args) {
	case agenttool.ReplaySafe:
		return again.WithReason(agentturn.RunAgainSafeReason)
	case agenttool.ReplayKeyed:
		if p.IdempotencyKey != "" {
			return again.WithReason(agentturn.RunAgainKeyedReason)
		}
		return agentturn.OutcomeUnknown(id).WithReason("not run again: keyed without a key")
	}
	return agentturn.OutcomeUnknown(id).WithReason("not run again: replay unknown")
}

// Continue rolls the session with the given ID over into a successor
// through agentsession.Continue: a new session with parent_session
// naming the old one, a full config carrying the settings in force at
// the old leaf, summary as its first item when not nil, and a
// continued_in link on the old session, which lists it as superseded.
// It returns a recorder seeded from the successor as [Resume] seeds
// one, and the successor, whose Context().Items is what the agent that
// continues the conversation should be seeded with. The old session's
// recorder, if any, should be detached first; a store that holds the
// old session open may need it released before it can be continued.
func Continue(ctx context.Context, store agentsession.Store, sessionID string, summary openresponses.Item, opts ...Option) (*Recorder, *agentsession.Session, error) {
	next, err := agentsession.Continue(ctx, store, sessionID, summary)
	if err != nil {
		return nil, nil, fmt.Errorf("session: continue: %w", err)
	}
	return resume(ctx, next, store, opts)
}

func resume(ctx context.Context, s *agentsession.Session, store agentsession.Store, opts []Option) (*Recorder, *agentsession.Session, error) {
	r := New(store, s.ID(), opts...)
	if r.harness == nil {
		r.harness = s.Header().Harness
	}
	r.root.cwd = s.Header().CWD
	r.root.media = s.Header().Media
	if err := r.root.closeOpenRun(ctx, s, agentsession.ReasonError, cutOffRef, true); err != nil {
		return nil, nil, err
	}
	s, err := r.held(ctx, s)
	if err != nil {
		return nil, nil, err
	}
	if err := r.root.repeatOwed(ctx, s); err != nil {
		return nil, nil, err
	}
	if s, err = r.held(ctx, s); err != nil {
		return nil, nil, err
	}
	if err := r.root.seed(ctx, s, true); err != nil {
		return nil, nil, err
	}
	if err := r.root.endDelivered(context.WithoutCancel(ctx), s); err != nil {
		return nil, nil, fmt.Errorf("session: end delivered tasks: %w", err)
	}
	if s, err = r.held(ctx, s); err != nil {
		return nil, nil, err
	}
	if err := r.root.queueLostResults(ctx, s); err != nil {
		return nil, nil, fmt.Errorf("session: queue lost results: %w", err)
	}
	if s, err = r.held(ctx, s); err != nil {
		return nil, nil, err
	}
	if err := r.seedCompact(s); err != nil {
		return nil, nil, err
	}
	return r, s, nil
}

// closeOpenRun ends the run open at the session's leaf, if there is
// one, with reason and ref, as the writer that continues the path. cut
// says the run's process stopped inside it, rather than that a rewind
// or a fork left the run behind. A cut run whose last items no response
// entry envelopes first gets the failed one [writer.runEnd] writes for
// a call that fails while the process lives. The end closes the queued
// entries of the inputs the run had not appended; a cut's were accepted
// and never answered, so they are written again after it, and a
// rewind's or a fork's are left behind with the rest of the branch,
// those the agent holds excepted, which [Recorder.Rebase] writes again.
// The end names the ones to be written again ([owedMember]).
func (w *writer) closeOpenRun(ctx context.Context, s *agentsession.Session, reason, ref string, cut bool) error {
	if s.Leaf() == "" {
		return nil
	}
	run, err := s.OpenRun(s.Leaf())
	if err != nil {
		return fmt.Errorf("session: open run at leaf: %w", err)
	}
	if run == nil {
		return nil
	}
	// What is written again after the end: a cut's inputs, by this
	// writer, which is new to the session, and what the agent holds
	// across a rewind, by [Recorder.Rebase].
	var owed []*agentsession.QueuedEntry
	var holds []*inboxItem
	var again []string
	if cut {
		if owed, err = owedQueued(s); err != nil {
			return fmt.Errorf("session: queued inputs at leaf: %w", err)
		}
		for _, q := range owed {
			again = append(again, q.ID)
		}
	} else {
		holds = w.holds()
		again = queuedIDs(holds)
	}
	end, err := s.EndRun(reason, ref)
	if err != nil {
		return fmt.Errorf("session: close run %s: %w", run.RunID(), err)
	}
	setOwed(end, again)
	if cut {
		if id := unrecordedResponse(s.Path(s.Leaf())); id != "" {
			// Before the entry, which is what says the response has been
			// seen to: a process that dies between the two writes both
			// again, and the note once.
			if err := w.holdCutNote(ctx, s.Path(s.Leaf()), id); err != nil {
				return err
			}
			// What the request held is not known here, so the entry
			// carries no hash; its error says why, so no [UnhashedNS]
			// entry does.
			entry := &agentsession.ResponseEntry{
				ResponseID: id,
				Status:     openresponses.ResponseStatusFailed,
				Error:      errorPayload(errors.New(cutResponseError)),
			}
			if _, err := w.append(ctx, entry); err != nil {
				return err
			}
		}
	}
	if _, err := w.append(ctx, end); err != nil {
		return err
	}
	for _, in := range holds {
		in.repeats = in.entry
	}
	for _, q := range owed {
		if err := w.repeatQueued(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// holds returns the inputs of the inbox the agent holds that a queued
// entry records.
func (w *writer) holds() []*inboxItem {
	var out []*inboxItem
	for _, in := range w.inbox {
		if in.held && in.entry != "" {
			out = append(out, in)
		}
	}
	return out
}

// queuedIDs returns the IDs of the queued entries of ins.
func queuedIDs(ins []*inboxItem) []string {
	var out []string
	for _, in := range ins {
		out = append(out, in.entry)
	}
	return out
}

// unrecordedResponse returns the ID of the response whose items end the
// open run of path with no response entry after them, or "" for none.
// The items of a response that never named itself cannot be told from
// input, and a call that completed no item left nothing to find.
func unrecordedResponse(path []agentsession.Entry) string {
	for i := len(path) - 1; i >= 0; i-- {
		switch e := path[i].(type) {
		case *agentsession.ResponseEntry, *agentsession.RunEntry:
			return ""
		case *agentsession.ItemEntry:
			if e.ResponseID != "" {
				return e.ResponseID
			}
		case *agentsession.CustomEntry:
			if _, id, ok := MarkedItem(e); ok && id != "" {
				return id
			}
		}
	}
	return ""
}

// Rebase moves the session's leaf to entryID and reseeds the recorder
// from the context there, as [Resume] seeds it from the leaf at open,
// so the next run records against the settings, items and pending
// calls of the branch it continues rather than the one it left. It
// refuses with [ErrRunActive] while a run is being written, and s must
// be the session the recorder writes, the one the store's Open returns:
// another, such as one the store replaced behind a reopen
// ([WithReopened]), is refused with [ErrSessionReplaced]. That Open
// takes the store's hold of the session again if it was let go, so a
// session another process holds fails with the store's error. The
// agent's transcript is the caller's to set, with Agent.SetTranscript from [Transcript], or from
// [TranscriptModels] with its models on the next run's context through
// agentturn.ContextWithReasoningModels, and
// then Agent.SetPending from [Pending], so a call held on the branch
// is approved as a held call and one that may have run is held to the
// replay rule, with the notes waiting on those calls, and
// Agent.SetNotes from [OwedNotes], the notes the branch owes after
// outputs already on it; [MoveTo] does all of it as one operation that
// no run can interleave with. [Recorder.CompactOptions] gives what seeds a transform
// built for the branch. Rebase reserves every call ID in the session, [CallIDs],
// on the agent [Recorder.Attach] attached, so a call the model makes
// does not take the ID of one the context leaves out or the branch
// left behind holds; a host driving another agent calls
// Agent.ReserveCallIDs with them itself.
//
// A rebase appends nothing of its own, with two exceptions the format
// asks of the writer that continues a path. An entry inside a run, a
// checkpoint the run made, leaves that run open on the new branch, and
// Rebase closes it, interrupted, with a ref naming the rewind; what
// that run had queued and not appended is left behind with the rest
// of the branch. And an input the agent holds, queued and not
// appended, is written as a queued entry on the new branch unless the
// entry that holds it, or one the branch owes that holds the same input
// in the same mode under the same trigger, is pending there, so a move back to where the input
// was queued writes it no second time.
//
// The empty entry ID is the reset a product's /clear makes: the
// session's leaf is reset so the next append starts a new root
// (agentsession.Session.ResetLeaf), and the recorder forgets the
// settings, the items and the calls of the branch it left, so the new
// root opens with a full config entry and the responses on it carry
// hashes again. It is the one rebase that changes what the next entry
// is, which is why it is spelled as the empty ID rather than left to a
// caller to arrange.
func (r *Recorder) Rebase(s *agentsession.Session, entryID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.ID() != r.root.id {
		return fmt.Errorf("session: rebase: session %s is not the recorder's %s", s.ID(), r.root.id)
	}
	if r.root.run != "" {
		return ErrRunActive
	}
	w := r.root
	ctx := context.Background()
	if err := w.reopen(ctx); err != nil {
		return fmt.Errorf("session: rebase: %w", err)
	}
	// The leaf moved has to be the one the store appends at; a session
	// the store replaced, behind a reopen of the recorder's or one of
	// an append of the host's own, holds another.
	opened, err := r.store.Open(ctx, w.id)
	if err != nil {
		return fmt.Errorf("session: rebase: %w", err)
	}
	if s != opened {
		return fmt.Errorf("session: rebase: %w", ErrSessionReplaced)
	}
	r.current = opened
	// Only what the agent holds carries over; an input the old path
	// owed and nobody took up stays with it.
	var held []*inboxItem
	for _, in := range w.inbox {
		if in.held {
			held = append(held, in)
		}
	}
	w.inbox = held
	if entryID == "" {
		s.ResetLeaf()
		w.reset()
		r.compactOpts = nil
		for _, in := range w.inbox {
			in.entry = ""
		}
		if err := w.requeue(ctx); err != nil {
			return err
		}
		s, err := r.held(ctx, s)
		if err != nil {
			return err
		}
		return r.reserve(s)
	}
	if err := s.Branch(entryID); err != nil {
		return fmt.Errorf("session: rebase: %w", err)
	}
	w.reset()
	if err := w.closeOpenRun(ctx, s, agentsession.ReasonInterrupted, "rewind to "+entryID, false); err != nil {
		return err
	}
	if s, err = r.held(ctx, s); err != nil {
		return err
	}
	owed, err := queuedWaiting(s)
	if err != nil {
		return fmt.Errorf("session: queued inputs at leaf: %w", err)
	}
	pending := make(map[string]bool, len(owed))
	for _, q := range owed {
		pending[q.ID] = true
	}
	claimed := map[string]bool{}
	for _, in := range w.inbox {
		if pending[in.entry] {
			claimed[in.entry] = true
		}
	}
	for _, in := range w.inbox {
		if pending[in.entry] {
			continue
		}
		// An entry the new branch owes that holds this very input, in
		// its mode and brought by the same trigger, is its entry there: a move back to a branch the
		// input was queued on before, as an undone rewind makes, writes
		// it no second time.
		in.entry = ""
		rec := w.recordForm(in.item)
		for _, q := range owed {
			if !claimed[q.ID] && q.Mode == in.mode && q.Deliver == in.deliver && equalJSON(q.Trigger, in.trigger) && equalJSON(q.Item, rec) {
				in.entry, in.repeats, claimed[q.ID] = q.ID, "", true
				break
			}
		}
	}
	if err := w.requeue(ctx); err != nil {
		return err
	}
	if s, err = r.held(ctx, s); err != nil {
		return err
	}
	if err := w.seed(ctx, s, false); err != nil {
		return err
	}
	if err := r.seedCompact(s); err != nil {
		return err
	}
	return r.reserve(s)
}

// held is s, or the root session the store replaced it with while the
// recorder wrote to it. A reopen still owed is made first, and its
// failure is returned: s is then out of step and nothing is to be
// seeded from it.
func (r *Recorder) held(ctx context.Context, s *agentsession.Session) (*agentsession.Session, error) {
	if err := r.root.reopen(ctx); err != nil {
		return nil, fmt.Errorf("session: %w", err)
	}
	if r.current != nil {
		return r.current, nil
	}
	return s, nil
}

// reserve reserves every call ID in the session on the attached agent,
// for a rebase.
func (r *Recorder) reserve(s *agentsession.Session) error {
	if r.agent == nil {
		return nil
	}
	ids, err := CallIDs(s)
	if err != nil {
		return err
	}
	if err := r.agent.ReserveCallIDs(ids...); err != nil {
		return fmt.Errorf("session: rebase: %w", err)
	}
	return nil
}

// endInbox closes the inbox at a run end: an input the agent holds is
// written again after it, since the end closed its entry and the agent
// still owes it to the conversation, and one it does not hold is
// dropped, as the format reads the end.
func (w *writer) endInbox(ctx context.Context) error {
	var held []*inboxItem
	for _, in := range w.inbox {
		if in.held {
			in.entry = ""
			held = append(held, in)
		}
	}
	w.inbox = held
	return w.requeue(ctx)
}

// requeue writes a queued entry for each input of the inbox that no
// entry on the current path holds.
func (w *writer) requeue(ctx context.Context) error {
	for _, in := range w.inbox {
		if in.entry != "" {
			continue
		}
		item, err := w.sidecar(ctx, in.item)
		if err != nil {
			return err
		}
		if err := w.arrived(ctx, in); err != nil {
			return err
		}
		q := agentsession.NewQueued(item, in.mode)
		q.Parents = slices.Clone(in.parents)
		q.Deliver = in.deliver && in.mode == agentsession.ModeSteer
		q.Trigger = in.trigger.Clone()
		setQueuedMarks(q, in.hidden, in.prov)
		if in.from != nil {
			// A copy carries the trust of what it copies, with the
			// host's labels merged in, and so does its queued entry.
			e := &agentsession.ItemEntry{Item: item}
			cf, trust := in.from.entryFor(item)
			e.CopiedFrom, e.Trust = &cf, trust
			if err := recordProvenance(e, in.prov); err != nil {
				return err
			}
			q.Trust = e.Trust
		}
		if in.repeats != "" {
			setRequeues(q, in.repeats)
		}
		id, err := w.append(ctx, q)
		if err != nil {
			return err
		}
		in.entry, in.repeats = id, ""
	}
	return nil
}

// Queue queues items into a's queue in mode, as agentturn.Agent.Queue
// does with ctx's trigger, after writing each as a queued entry at the
// session's leaf, durably, before it returns: the way to accept an
// input that must not be lost, whose queued event follows the accept,
// at once while calls are pending and otherwise, with the agent idle, at
// the next run's start. The event then writes nothing. An item whose entry cannot be written is not queued, and
// the error says so; the items before it are.
func (r *Recorder) Queue(ctx context.Context, a *agentturn.Agent, mode agentturn.QueueMode, items ...openresponses.Item) error {
	trigger, err := sessionTrigger(agentturn.TriggerFromContext(ctx))
	if err != nil {
		return err
	}
	for _, item := range items {
		if item == nil {
			continue
		}
		base, _ := agentturn.Unhide(item)
		in := (&inboxItem{item: base, mode: agentsession.ModeFollowUp, held: true, awaiting: true}).markFrom(item)
		if mode == agentturn.QueueSteer {
			in.mode = agentsession.ModeSteer
		}
		if in.trigger, err = itemTrigger(item, trigger); err != nil {
			return err
		}
		r.mu.Lock()
		if err := r.root.resolveCopy(context.WithoutCancel(ctx), in); err != nil {
			r.mu.Unlock()
			return err
		}
		r.root.inbox = append(r.root.inbox, in)
		err := r.root.requeue(context.WithoutCancel(ctx))
		if err != nil {
			r.root.inbox = r.root.inbox[:len(r.root.inbox)-1]
		}
		r.mu.Unlock()
		if err != nil {
			return err
		}
		// The trigger was checked above, so the agent does not refuse
		// it; should it, the input is the caller's again.
		if err := a.Queue(ctx, mode, item); err != nil {
			r.mu.Lock()
			decline([]*inboxItem{in})
			r.mu.Unlock()
			return err
		}
	}
	return nil
}

// Deliver delivers items to a, as agentturn.Agent.Deliver does with
// ctx's trigger, after writing each as a queued entry carrying deliver
// at the session's leaf, durably, before the agent accepts it: the way
// to take a background task's result that must not be lost, one that
// arrives while the agent waits on an approval among them, whose
// queued event would be written only after the accept. The event then
// writes nothing. An item whose entry cannot be written is not
// delivered, and the error says so; nothing is delivered then. It
// returns what Deliver returns.
func (r *Recorder) Deliver(ctx context.Context, a *agentturn.Agent, items ...openresponses.Item) (bool, *agentturn.RunEnd, error) {
	added, err := r.writeDelivery(ctx, a, items)
	if err != nil {
		return false, nil, err
	}
	joined, end, err := a.Deliver(ctx, items...)
	if errors.Is(err, agentturn.ErrHeld) {
		// A hold began after the check: the agent took nothing.
		r.mu.Lock()
		decline(added)
		r.mu.Unlock()
	}
	return joined, end, err
}

// Accept is [Recorder.Deliver] in two steps, as agentturn.Agent.Accept
// is Deliver's: each item's queued entry, carrying deliver, is written
// durably before the agent accepts it (#244), and Accept returns once
// the agent has, with the delivery whose Wait gives what Deliver
// returns (#302). An error means nothing was delivered: an entry that
// could not be written, or the agent's refusal, after which the
// entries written are left to the next run end to drop, as for
// Deliver.
func (r *Recorder) Accept(ctx context.Context, a *agentturn.Agent, items ...openresponses.Item) (*agentturn.Delivery, error) {
	added, err := r.writeDelivery(ctx, a, items)
	if err != nil {
		return nil, err
	}
	d, err := a.Accept(ctx, items...)
	if err != nil {
		// The agent queued nothing, held idle or given no item.
		r.mu.Lock()
		decline(added)
		r.mu.Unlock()
		return nil, err
	}
	return d, nil
}

// writeDelivery writes each item's queued entry, carrying deliver,
// before a delivery hands them to a, and returns the inbox's inputs it
// added. Nothing is written for an agent held idle, which would refuse
// the delivery; an entry that cannot be written leaves none of them
// held.
func (r *Recorder) writeDelivery(ctx context.Context, a *agentturn.Agent, items []openresponses.Item) ([]*inboxItem, error) {
	trigger, err := sessionTrigger(agentturn.TriggerFromContext(ctx))
	if err != nil {
		return nil, err
	}
	if a.State().Held {
		// The agent would refuse it before queueing anything: nothing
		// is written, so nothing is owed for an input nobody took.
		return nil, agentturn.ErrHeld
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := len(r.root.inbox)
	for _, item := range items {
		if item == nil {
			continue
		}
		base, _ := agentturn.Unhide(item)
		t, err := itemTrigger(item, trigger)
		if err != nil {
			r.root.inbox = r.root.inbox[:n]
			return nil, err
		}
		in := (&inboxItem{item: base, mode: agentsession.ModeSteer, deliver: true, held: true, awaiting: true, trigger: t}).markFrom(item)
		if err := r.root.resolveCopy(context.WithoutCancel(ctx), in); err != nil {
			r.root.inbox = r.root.inbox[:n]
			return nil, err
		}
		r.root.inbox = append(r.root.inbox, in)
	}
	added := slices.Clone(r.root.inbox[n:])
	if err := r.root.requeue(context.WithoutCancel(ctx)); err != nil {
		// The entries written stay on the path until the next run end
		// closes them; the agent holds none of the items, and a caller
		// that retries delivers them anew.
		decline(added)
		return nil, err
	}
	return added, nil
}

// Redeliver queues items into a as agentturn.Agent.Redeliver does, a
// steer reaching the turn that takes it as a delivery, with ctx's
// trigger, after writing each as a queued entry carrying deliver at
// the session's leaf, durably: how a front takes a remote party's
// steer into a running agent so it survives a quit, front/a2a's
// WithDeliverWhileBusy through its Redeliverer. Neither waits nor
// starts a run, as Redeliver does not. An item the path already owes
// as a delivery under the same trigger, equal to it, and that nobody
// has taken up, one a task that stopped for input left for the
// message answering its calls, is handed over under that entry rather
// than written again, and one [Recorder.Requeue] already handed back
// to a, which a holds, is not handed over a second time; one Requeue
// handed to another agent is a's to take as a new input. A front
// that may hand over two inputs alike names each in its trigger, as
// front/a2a names the message. An item whose entry cannot be written
// is not queued, and the error says so; the items before it are.
//
// Its signature is that of agentturn's Config.RedeliverLate, which a
// host that records sets to it: the agent then queues through it a
// task's end it delivers without starting a run, an aborted run's
// task's or one lost across a restart, so the late result is on the
// record before the agent holds it (experimental, agenttool RFC 0002).
func (r *Recorder) Redeliver(ctx context.Context, a *agentturn.Agent, items ...openresponses.Item) error {
	trigger, err := sessionTrigger(agentturn.TriggerFromContext(ctx))
	if err != nil {
		return err
	}
	for _, item := range items {
		if item == nil {
			continue
		}
		base, _ := agentturn.Unhide(item)
		t, err := itemTrigger(item, trigger)
		if err != nil {
			return err
		}
		r.mu.Lock()
		in := r.root.owedDelivery(base, t)
		switch {
		case in != nil && in.held && in.holder == a:
			// Requeue already handed it back and this agent holds it:
			// handing it over again would queue it twice.
			r.mu.Unlock()
			continue
		case in != nil && !in.held:
			in.item, in.held, in.awaiting, in.holder = base, true, true, a
			in.markFrom(item)
		default:
			// A new input, or one another agent holds, as when a host
			// reuses one recorder across tasks: this agent gets its own.
			in = (&inboxItem{item: base, mode: agentsession.ModeSteer, deliver: true, held: true, awaiting: true, trigger: t, holder: a}).markFrom(item)
			if err := r.root.resolveCopy(context.WithoutCancel(ctx), in); err != nil {
				r.mu.Unlock()
				return err
			}
			r.root.inbox = append(r.root.inbox, in)
			if err := r.root.requeue(context.WithoutCancel(ctx)); err != nil {
				r.root.inbox = r.root.inbox[:len(r.root.inbox)-1]
				r.mu.Unlock()
				return err
			}
		}
		r.mu.Unlock()
		if err := a.Redeliver(ctx, item); err != nil {
			r.mu.Lock()
			decline([]*inboxItem{in})
			r.mu.Unlock()
			return err
		}
	}
	return nil
}

// owedDelivery is the input of the inbox the path owes as a delivery
// of item under trigger: one nobody has taken up, or one Requeue
// handed back that the agent holds, reported or not; nil when there is
// none.
func (w *writer) owedDelivery(item openresponses.Item, trigger *agentsession.Trigger) *inboxItem {
	for _, in := range w.inbox {
		if in.declined || in.entry == "" || !in.deliver || in.mode != agentsession.ModeSteer || in.held && !in.awaiting && !in.requeued {
			continue
		}
		// An input read back from a sidecar session's path holds its
		// media as resolved, which the host's may have encoded
		// otherwise: the two are compared as the path records them.
		if equalJSON(w.recordForm(in.item), w.recordForm(item)) && equalJSON(in.trigger, trigger) {
			return in
		}
	}
	return nil
}

// RecordedControl is the agentturn.Control a recorder offers for an
// agent it records, with the delivery beside it, in one step and in
// two: what a front serving the agent to remote parties, front/control's
// Handler among them, is given, so input queued or delivered over the
// wire is written before the agent takes it.
type RecordedControl interface {
	agentturn.Control
	agentturn.Deliverer
	agentturn.Accepter
	agentturn.Dropper
}

// Control returns a's Control with its Queue going through
// [Recorder.Queue], its Deliver through [Recorder.Deliver] and its
// Accept through [Recorder.Accept], so an input a remote party hands in
// while the agent is idle or waits on an approval is on the record
// before the agent takes it and survives a quit, and its DropQueued
// writing the drop before it returns, so a resume does not hand the
// dropped input back. Every other method is a's own.
func (r *Recorder) Control(a *agentturn.Agent) RecordedControl {
	return recordedControl{Agent: a, r: r}
}

// recordedControl is [Recorder.Control]'s value.
type recordedControl struct {
	*agentturn.Agent
	r *Recorder
}

// Queue writes each item's queued entry, then queues it.
func (c recordedControl) Queue(ctx context.Context, mode agentturn.QueueMode, items ...openresponses.Item) error {
	return c.r.Queue(ctx, c.Agent, mode, items...)
}

// Deliver writes each item's queued entry, carrying deliver, then
// delivers it.
func (c recordedControl) Deliver(ctx context.Context, items ...openresponses.Item) (bool, *agentturn.RunEnd, error) {
	return c.r.Deliver(ctx, c.Agent, items...)
}

// Accept writes each item's queued entry, carrying deliver, then has
// the agent accept it. Without it the embedded agent's Accept would
// take the items unwritten.
func (c recordedControl) Accept(ctx context.Context, items ...openresponses.Item) (*agentturn.Delivery, error) {
	return c.r.Accept(ctx, c.Agent, items...)
}

// DropQueued has the agent drop its queued input, as
// agentturn.Agent.DropQueued does, and writes a [DroppedNS] entry
// naming the queued entries of what it dropped before it returns, so a
// session resumed after it does not hand the input back. The agent's
// [agentturn.QueueDropped] report, which writes the same when the agent
// drops input otherwise, then writes nothing. An error writing the
// entry is returned with the items: the agent no longer holds them,
// and a resume from the path may hand them back.
//
// The agent drops first and the entry is written second: which queued
// entries to name is known only once the agent's drop has taken them,
// atomically against a run draining the queues. So a crash between the
// two leaves the input gone from the agent but not withdrawn on the
// path, and a session resumed from it hands the input back as queued
// for its next run, as it would without the entry; it never leaves an
// input withdrawn on the path that the agent still runs. A drop made on
// the agent itself has the same window, from the drop to its
// [agentturn.QueueDropped] report.
func (c recordedControl) DropQueued(ctx context.Context) (openresponses.Items, error) {
	items, err := c.Agent.DropQueued(ctx)
	if len(items) == 0 {
		return items, err
	}
	c.r.mu.Lock()
	werr := c.r.root.dropQueued(ctx, items, false)
	c.r.mu.Unlock()
	return items, errors.Join(err, werr)
}

// dropQueued writes a [DroppedNS] entry naming the queued entries of
// the inputs items are, as the agent dropped them, and forgets them.
// An input never written, whose queued report the drop withdrew, writes
// nothing. reported says items come from the agent's
// [agentturn.QueueDropped] report, which skips an input
// [Recorder.Control]'s DropQueued wrote already; that one remembers
// the inputs it wrote for the report, which follows unless the report
// was delivered first.
func (w *writer) dropQueued(ctx context.Context, items openresponses.Items, reported bool) error {
	var ids []string
	var gone []*inboxItem
	for _, item := range items {
		base, _ := agentturn.Unhide(item)
		if reported {
			if i := slices.IndexFunc(w.dropsAhead, func(in *inboxItem) bool { return in.item == base }); i >= 0 {
				w.dropsAhead = slices.Delete(w.dropsAhead, i, i+1)
				continue
			}
		}
		for _, in := range w.inbox {
			if in.held && in.item == base && !slices.Contains(gone, in) {
				gone = append(gone, in)
				if in.entry != "" {
					ids = append(ids, in.entry)
				}
				break
			}
		}
	}
	if len(ids) > 0 {
		raw, err := json.Marshal(Dropped{Queued: ids})
		if err != nil {
			return err
		}
		if _, err := w.append(context.WithoutCancel(ctx), &agentsession.CustomEntry{NS: DroppedNS, Data: raw}); err != nil {
			return err
		}
	}
	w.inbox = slices.DeleteFunc(w.inbox, func(in *inboxItem) bool { return slices.Contains(gone, in) })
	if !reported {
		w.dropsAhead = append(w.dropsAhead, gone...)
	}
	return nil
}

// decline marks inputs whose entries were written and which the agent
// did not take: nobody holds them, Requeue does not hand them back, and
// the next run end drops them. A process that dies before that end
// leaves them owed on the path, which a restart reads as owed.
func decline(ins []*inboxItem) {
	for _, in := range ins {
		in.held, in.awaiting, in.declined = false, false, true
	}
}

// Requeue hands the agent the inputs the session owes, the ones queued
// on the path at [Resume], or at a [Start] on a base, and not yet
// appended, in the order they were accepted and each in its own mode
// and with its trigger, and returns how many, and whether a delivery is
// among them. Each is handed back the way it arrived: a delivery, whose
// entry carries deliver, with agentturn.Agent.Redeliver, so the turn
// that takes it reads it as one, and a steer or a follow-up with Queue.
// An owed delivery must reach the model: when deliver is true and
// nothing else starts a run, the host starts the one that takes it with
// agentturn.Agent.Continue, which runs on queued steered input; while
// calls are pending the resume takes it after its batch. A lost result
// [Resume] has just queued is handed back as a delivery and counted, but
// does not set deliver: it starts no run, and the next one takes it. One a
// process handed back and no run took is an owed delivery to the next, as
// any is. An owed steer waits for the next input. The path already holds
// each, so their queued events write nothing and the item that drains
// each names its entry. Call it after Resume and before the agent's
// first run: an input nobody has taken up when a run ends is closed by
// that end and dropped, which is how a host declines one. An input it
// has handed over is not handed over again, and an input marked hidden
// when it was accepted is queued without the mark, which the queued
// entry does not carry. The trigger's members of its own come back in
// its Extra as json.RawMessage values, as they were written, not as
// the values the host first gave.
func (r *Recorder) Requeue(ctx context.Context, a *agentturn.Agent) (n int, deliver bool) {
	r.mu.Lock()
	var owed []*inboxItem
	for _, in := range r.root.inbox {
		if !in.held && !in.declined && in.entry != "" {
			in.held, in.awaiting, in.requeued, in.holder = true, true, true, a
			owed = append(owed, in)
		}
	}
	r.mu.Unlock()
	for _, in := range owed {
		qctx := ctx
		if in.trigger != nil {
			qctx = agentturn.ContextWithTrigger(ctx, agentTrigger(in.trigger))
		}
		mode := agentturn.QueueFollowUp
		if in.mode == agentsession.ModeSteer {
			mode = agentturn.QueueSteer
		}
		// A trigger read back from the path was written, so the agent
		// does not refuse it.
		if in.deliver {
			_ = a.Redeliver(qctx, in.marked())
			deliver = deliver || !in.noRun
			continue
		}
		// Handed back marked as it was queued, so the item that
		// drains it is recorded hidden, with its layers and trust.
		_ = a.Queue(qctx, mode, in.marked())
	}
	return len(owed), deliver
}

// Annotate appends a custom entry in namespace ns carrying data,
// encoded as JSON, at the current leaf of the session
// [Recorder.SessionOf] names for the context: the session of the run
// on the context while the recorder writes it; after a child run has
// ended, that child's session, reopened at its leaf, so a job the
// child started files what it writes where the child's run is; else
// the child session [SessionIDFromContext] names when that is one of
// this recorder's; or else the recorder's own session. It returns the
// entry's ID, which a
// checkpoint or a rewind can branch to. It never contributes an item
// or a setting, so the context and the request hashes are untouched.
// Made with the context of a tool call, from inside the tool, the
// entry's call_id names the call when the session holds it, so a
// record of one call of a parallel batch says whose it is. Made from a
// subscriber during turn_start, the entry lands before that turn's
// config entry, whatever the order the subscribers were registered in;
// made during any later event of the turn, after it.
func (r *Recorder) Annotate(ctx context.Context, ns string, data any) (string, error) {
	return r.annotate(ctx, ns, data, "")
}

// Judged writes that the session judge judged this one: a link with rel
// judged_by at the leaf of the session [Recorder.SessionOf] names for the
// context, as [Recorder.Annotate] writes there, from beside the run or
// inside it. target is the entry the judgement is about, the call a model
// was asked whether to allow or the last entry of what it read, and "" for
// none: the entry the judge's own outcome names. The judge's session names
// this one as its parent_session, which is its host's to write. It returns
// the link's ID. The link is no part of the context, and its work none of
// this session's cost.
func (r *Recorder) Judged(ctx context.Context, judge, target string) (string, error) {
	if judge == "" {
		return "", errors.New("session: a judge has no session to name")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	w, err := r.spawnWriter(ctx)
	if err != nil {
		return "", err
	}
	return w.append(context.WithoutCancel(ctx), agentsession.NewJudgedByLink(judge, target))
}

// annotate is [Recorder.Annotate] with a call to file the entry under
// when the context carries none the session holds: the call a question
// is about, for [Recorder.Elicitor], which a front asking about a
// model's call puts on the context without a call of its own.
func (r *Recorder) annotate(ctx context.Context, ns string, data any, about string) (string, error) {
	return r.write(ctx, ns, data, about, false)
}

// write is [Recorder.annotate], and with record set what
// [Recorder.RecordFunc] writes: a tool's record, which [writer.record]
// writes as a link where the record names a callee or a cancel.
func (r *Recorder) write(ctx context.Context, ns string, data any, about string, record bool) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.writerOf(ctx)
	if w == r.root {
		cw, err := r.reopen(ctx)
		if err != nil {
			return "", err
		}
		if cw != nil {
			w = cw
		}
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return "", fmt.Errorf("session: encode annotation %s: %w", ns, err)
	}
	callID := w.callOn(ctx)
	if callID == "" && about != "" {
		callID = w.heldCall(about)
	}
	if record {
		// A link names the call that wrote the record, not one whose
		// tool made it through agentturn.Invoke.
		call, ok := agenttool.CallFrom(ctx)
		id, said, err := w.record(context.WithoutCancel(ctx), ns, raw, callID, ok && call.ID == callID)
		w.converge(callID, said)
		return id, err
	}
	return w.append(context.WithoutCancel(ctx), &agentsession.CustomEntry{NS: ns, Data: raw, CallID: callID})
}

// Env asks the function [WithEnv] set for the environment now and
// writes it when it differs from the one in force, as a run's start
// does, so a workspace that moves between two calls of one run puts
// the calls after the move under an entry that names where they ran:
// a sandbox rescheduled onto another node, its disk and its shell
// gone. It is made from a hook or a tool, AfterToolCall after the call
// that saw the move or the tool that moved, with the context it was
// given, and between runs with any. The entry is written where
// [Recorder.Annotate] files its entry: at the current leaf of the
// session [Recorder.SessionOf] names for the context, the session of
// the run on it, a child's after its run ended included, reopened at
// its leaf, so a job a child started that moves the workspace after
// the child's run ended records the move in the child; or else of the
// recorder's own session. It is compared with the env in force in that session: the
// last on its path, the one a child's first run start copied from its
// parent's included, so a job a child started that outlives it is
// compared with where the child ran, not where its parent is now; or,
// for a child with none of its own, one an earlier release wrote or one
// copied from a tool's result, the one in force in its parent's, and
// so up to the recorder's own session. A child or a grandchild writes one only
// when its workspace moved away from the one it is under. Without
// [WithEnv], or for a nil entry, it writes nothing;
// an error from the function or the store is returned, and the run
// goes on unless the caller fails it.
//
// An env entry applies to the dispatches written after it, not to one
// before. An entry written from AfterToolCall lands after the dispatch
// of the call that hook ran for, so that call stays under the earlier
// env, and the move applies from the next dispatch on. So does one a
// tool writes, since the tool's own dispatch is written before it runs.
// The loop dispatches the next call of a chain, a serial batch or the
// calls sharing a resource, only once AfterToolCall has settled the one
// before it, so that call lands under the entry; a call of another
// chain may run alongside the hook, and its dispatch may land on
// either side.
func (r *Recorder) Env(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.env == nil {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	w := r.writerOf(ctx)
	if w == r.root {
		cw, err := r.reopen(ctx)
		if err != nil {
			return err
		}
		if cw != nil {
			w = cw
		}
	}
	have, err := r.envInForce(ctx, w)
	if err != nil {
		return err
	}
	return w.writeEnvOver(ctx, have)
}

// envInForce returns the env in force in w's session: the last one on
// its path, or for a child with none of its own, the one in force in
// its parent's, and so up to the recorder's own session.
func (r *Recorder) envInForce(ctx context.Context, w *writer) (*agentsession.EnvEntry, error) {
	for depth := 0; w != nil && depth < maxEnvDepth; depth++ {
		if w.env != nil || w == r.root {
			return w.env, nil
		}
		next := w.parent
		if next == nil && w.parentID != "" {
			var err error
			if next, err = r.writerByID(ctx, w.parentID); err != nil {
				return nil, err
			}
		}
		w = next
	}
	return nil, nil
}

// maxEnvDepth bounds the walk up a chain of child sessions.
const maxEnvDepth = 64

// writerByID returns a writer of the session id: the recorder's own,
// one a run is being written to, or one of its children reopened at
// its leaf; nil for a session the recorder does not write.
func (r *Recorder) writerByID(ctx context.Context, id string) (*writer, error) {
	if id == r.root.id {
		return r.root, nil
	}
	for _, w := range r.runs {
		if w.id == id {
			return w, nil
		}
	}
	return r.reopenID(ctx, id)
}

// EntryOf returns the ID of the entry the recorder wrote for item, the
// value the loop delivered on item_end, in the session of the run on
// the context, or the recorder's own when the context names none. It
// is false for an item the recorder did not write there, which
// includes an item whose item_end has not reached the recorder yet and
// a model's item held until the stream names its response (see
// [agentturn.ItemEnd]), written at the latest with the response. A
// subscriber that marks a checkpoint asks this rather than reading the
// session's leaf, which moves with every entry: asked on the item's own
// item_end it needs to run after the recorder, and asked on any later
// event, turn_end or run_end, it finds the entry whatever the order.
func (r *Recorder) EntryOf(ctx context.Context, item openresponses.Item) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.writerOf(ctx)
	for i := len(w.values) - 1; i >= 0; i-- {
		if w.values[i] == item {
			return w.items[i], true
		}
	}
	if i := w.customCopy(item); i >= 0 {
		return w.items[i], true
	}
	return "", false
}

// customCopy is the index of the one item the writer holds as a custom
// entry that equals item, or -1. [Transcript] decodes such an item
// afresh at each call, so the agent seeded with it holds a copy of the
// writer's, which is the same item by value alone.
func (w *writer) customCopy(item openresponses.Item) int {
	at := -1
	for i, v := range w.values {
		if w.custom[i] && equalJSON(v, item) {
			if at >= 0 {
				return -1
			}
			at = i
		}
	}
	return at
}

// writerOf returns the writer of the run on the context, or the root.
func (r *Recorder) writerOf(ctx context.Context) *writer {
	if cw, ok := r.runs[agentturn.RunIDFromContext(ctx)]; ok {
		return cw
	}
	return r.root
}

// reopen returns a writer at the leaf of the child session a record
// made with the context is filed in, as [Recorder.SessionOf] resolves
// it, or nil when that is the recorder's own. It is what a record
// written after a child's run ended, by a job the child started, is
// filed with, even while a later run of the child is being written:
// that run's writer knows only the calls pending when it was seeded,
// and the job's call was answered before. The writer knows every call
// on the session's path and the nested calls their tools made, which
// is all callOn asks, and is dropped after the write: the store keeps
// the leaf, and a later run of the child seeds a writer of its own
// from it. The caller holds r.mu, so no live writer of the session
// appends meanwhile.
func (r *Recorder) reopen(ctx context.Context) (*writer, error) {
	id := r.sessionOf(ctx)
	if id == r.root.id {
		return nil, nil
	}
	return r.reopenID(ctx, id)
}

// SessionOf returns the ID of the session a record made with ctx is
// written to, the one [Recorder.Annotate], [Recorder.RecordFunc] and
// [Recorder.Env] write: the session of the run on ctx while the
// recorder writes it, a child's or its own; after a child run has
// ended, that child's session, which the recorder remembers for the
// run; else the child session [ChildContext] put on ctx when it is one
// of this recorder's; else the recorder's own. It is what a layer that
// keys its own state by session, a memory manifest for one, reads
// inside a hook or a tool of a child built with agent.WithObserver
// alone, which [SessionIDFromContext] says nothing about.
func (r *Recorder) SessionOf(ctx context.Context) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sessionOf(ctx)
}

// sessionOf is [Recorder.SessionOf] with r.mu held.
func (r *Recorder) sessionOf(ctx context.Context) string {
	runID := agentturn.RunIDFromContext(ctx)
	if w, ok := r.runs[runID]; ok {
		return w.id
	}
	if id, ok := r.ended[runID]; ok {
		return id
	}
	if id := SessionIDFromContext(ctx); r.childIDs[id] {
		return id
	}
	return r.root.id
}

// reopenID is reopen for the child session id. The writer knows the
// env last written on the path and the session's parent, for
// [Recorder.Env].
func (r *Recorder) reopenID(ctx context.Context, id string) (*writer, error) {
	if !r.childIDs[id] {
		return nil, nil
	}
	s, err := r.store.Open(context.WithoutCancel(ctx), id)
	if err != nil {
		return nil, fmt.Errorf("session: reopen child session %s: %w", id, err)
	}
	calls, err := s.Calls(s.Leaf())
	if err != nil {
		return nil, fmt.Errorf("session: calls of child session %s: %w", id, err)
	}
	w := newWriter(r, id)
	w.parentID = s.Header().ParentSession
	// What a child of this session takes from it, a host's spawn
	// started after its run ended among them.
	w.cwd, w.media = s.Header().CWD, s.Header().Media
	if err := w.seedCalls(ctx, s, calls); err != nil {
		return nil, err
	}
	w.appOnly = appOnlyCalls(s.Path(s.Leaf()))
	w.callees, w.cancelled = calleesOf(s.Path(s.Leaf()))
	w.spawns = spawnsOf(s.Path(s.Leaf()))
	for _, e := range s.Path(s.Leaf()) {
		if env, ok := e.(*agentsession.EnvEntry); ok {
			w.env = env
		}
		if l, ok := e.(*agentsession.LinkEntry); ok && l.Rel == agentsession.RelSubsession && l.CallID != "" && l.URL == "" && l.Cancel == "" {
			// A call child prompted again under it is linked already.
			w.linked[l.CallID] = true
		}
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != NestedCallNS {
			continue
		}
		var n NestedCall
		if json.Unmarshal(c.Data, &n) == nil && n.Parent != "" {
			w.parents[n.CallID] = n.Parent
		}
	}
	return w, nil
}

// callOn returns the ID of the call on the context when the session
// holds its function call, the call whose tool made it for a nested
// call, and "" otherwise: a child run's context carries the parent's
// call, which is not in the child's session.
func (w *writer) callOn(ctx context.Context) string {
	call, ok := agenttool.CallFrom(ctx)
	if !ok {
		return ""
	}
	return w.heldCall(call.ID)
}

// EndOffPath ends, as lost, the background work [OpenOffPath] finds in
// s: work started on a branch the person has since left, which ran
// until the process stopped. Each ended [agenttool.Background] record
// is filed at the session's leaf beside its call, though the call is
// not on the path, which the recorder's other writers file beside only
// a call they know (a custom entry's call_id names a call and need not
// be on its path, agentsession RFC 0001). reason is the ended record's.
// It returns what it ended, and stops at the first record that fails to
// write. A host runs it on resume, with its sweep.
//
// Experimental: part of agenttool RFC 0002 (tasks and events), which is
// a draft; it may change in any release.
func (r *Recorder) EndOffPath(ctx context.Context, s *agentsession.Session, reason string, opts ...ReadOption) ([]OpenTask, error) {
	off, err := OpenOffPath(s, opts...)
	if err != nil || len(off) == 0 {
		return nil, err
	}
	for i, t := range off {
		raw, err := json.Marshal(agenttool.Background{Phase: agenttool.BackgroundEnded, Kind: t.Started.Kind, ID: t.Started.ID, At: time.Now().UTC(), Reason: reason})
		if err != nil {
			return off[:i], err
		}
		if err := r.appendBeside(ctx, agenttool.BackgroundNS, raw, t.CallID); err != nil {
			return off[:i], fmt.Errorf("session: ending %s %q of call %s: %w", t.Started.Kind, t.Started.ID, t.CallID, err)
		}
	}
	return off, nil
}

// appendBeside appends a custom entry of ns with data, naming callID, at
// the leaf the context's writer writes at, as write does.
func (r *Recorder) appendBeside(ctx context.Context, ns string, data json.RawMessage, callID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.writerOf(ctx)
	if w == r.root {
		cw, err := r.reopen(ctx)
		if err != nil {
			return err
		}
		if cw != nil {
			w = cw
		}
	}
	_, err := w.append(context.WithoutCancel(ctx), &agentsession.CustomEntry{NS: ns, Data: data, CallID: callID})
	return err
}

// RecordFunc returns the recorder a tool's agenttool.WriteRecord
// reaches: each record is written as a custom entry in the record's
// namespace, at the leaf of the run on the context, with call_id
// naming the call that wrote it, durably before it returns, as
// [Recorder.Annotate] writes one; the callee and cancel records of a
// tool [WithCalleeTools] names are written as link entries of the call instead, as the
// package documentation says. Only RecordFunc reads them so: a
// recorder that wraps [Recorder.Annotate] writes them as custom
// entries. Set it as
// agentturn.Config.ToolRecorder, or install it with
// agenttool.ContextWithRecorder on the context a run is prompted with.
//
// A record written from agentturn.RunContext after the run it names
// has ended, by a background job that outlived it, finds no run being
// written. It is filed at the leaf of the session [Recorder.SessionOf]
// names for the context: a child's when the run was a child's, which
// the recorder remembers for the run whether or not
// [Recorder.ChildContext] named the session on the context, else the
// one [SessionIDFromContext] names when that is one of this recorder's
// children, and the recorder's own session otherwise, after whatever
// that session holds by then, a later run's entries included; its
// call_id names the job's call when that session holds it. A job
// in a child names its call with agenttool.WithCall(rc, call): the
// child's run context carries the parent's call, which the child's
// session does not hold, so a record without it names no call.
func (r *Recorder) RecordFunc() agenttool.RecordFunc {
	return func(ctx context.Context, rec *agenttool.Record) error {
		_, err := r.write(ctx, rec.NS, json.RawMessage(rec.Data), "", true)
		return err
	}
}

// Elicitor returns an elicitor that puts each question to fn and
// writes it as two [ElicitationNS] custom entries under the call that
// asked: the question, with phase ask, before it is put to fn, and its
// answer, with phase answer and asked naming the first entry, before
// the answer returns to the tool; the answer entry names the decider
// the answer names (agenttool.Answer.By), and by, in the session
// format's terms, when it names none. When fn is an agent's QuestionElicitor answered
// through Reply with a trigger on its context, such as front/control's
// principal, the answer entry names it as its Source
// (agentturn.WatchAnswerer, named by the replier with
// agentturn.ContextWithAnswerer). A question the loop asks about a nested call, or a
// front about a model's call, carries that call's ID, tool and parent
// on both entries, from the agentturn.AskedCall on the context, so
// consecutive questions are tied to the calls they are about by more
// than their order; the entries' call_id stays the call on the
// context, the invoking call for a nested one, and is the call asked
// about when the context carries none the session holds. A run cut
// while a person was deciding, the process killed with the question
// open, leaves the ask and no answer, so a reader of the record knows
// the in-flight call was waiting on a person and what it asked, and
// [ReplayAnswers] names the open question in the reason of the answer
// it gives that call. Set the elicitor as
// agentturn.Config.ToolElicitor, or install it with
// agenttool.ContextWithElicitor on the context a run is prompted with.
// A nil fn answers every question with agenttool.ActionCancel, since
// nobody was asked, and records that. A failure to write the ask entry
// is returned to the tool as the harness failing to ask, and fn is not
// called; a failure to write the answer entry is returned the same
// way, joined with fn's error if it had one.
//
// An agent run from inside a tool served by agenttool's mcpserver
// finds the elicitor that asks the MCP client on the call's context,
// not on its configuration; to record those questions, wrap that one
// and put it on the context the run is prompted with:
//
//	served, _ := agenttool.ElicitorFrom(ctx)
//	ctx = agenttool.ContextWithElicitor(ctx, rec.Elicitor("user", served))
//
// The served elicitor belongs to one call, so a configuration built
// once cannot name it as ToolElicitor. When the client offers no
// elicitation served is nil, and each question is recorded as
// cancelled.
func (r *Recorder) Elicitor(by string, fn agenttool.Elicitor) agenttool.Elicitor {
	return func(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
		data := Elicitation{Phase: ElicitationAsk, Message: q.Message, Schema: q.Schema, URL: q.URL}
		if about, ok := agentturn.AskedCallFrom(ctx); ok {
			data.Call, data.Tool, data.Parent = about.CallID, about.Name, about.Parent
		}
		// The question is on the record before anyone is asked, so a
		// run cut while they decide shows what it was waiting on.
		asked, err := r.annotate(ctx, ElicitationNS, data, data.Call)
		if err != nil {
			return agenttool.Answer{}, err
		}
		ans := agenttool.Answer{Action: agenttool.ActionCancel}
		who := ""
		var source agentturn.Trigger
		if fn != nil {
			actx, answerer := agentturn.WatchAnswerer(ctx)
			ans, err = fn(actx, q)
			// The answer names its decider; by is who answers when
			// it names none.
			who, source = by, answerer()
			if ans.By != "" {
				who = ans.By
			}
		}
		data.Phase, data.Asked = ElicitationAnswer, asked
		if err != nil {
			// Nobody answered: the harness failed to ask.
			data.Error = err.Error()
		} else {
			data.Action, data.Content, data.Note, data.By = string(ans.Action), ans.Content, ans.Note, who
			// Who answered, when the answer named them, is kept
			// beside the answer; a trigger that cannot be written is
			// left out rather than losing the answer.
			if t, terr := sessionTrigger(source); terr == nil {
				data.Source = t
			}
		}
		if _, werr := r.annotate(ctx, ElicitationNS, data, data.Call); werr != nil {
			return agenttool.Answer{}, errors.Join(err, werr)
		}
		return ans, err
	}
}

// reset clears what seed sets, keeping the writer's identity and its
// configuration.
func (w *writer) reset() {
	w.settings = agentsession.Settings{}
	w.wroteConfig = false
	w.settleReq = nil
	w.inFlight, w.pending, w.started, w.inFlightID = false, "", time.Time{}, ""
	w.unhashed, w.noted = nil, nil
	w.unnamed = nil
	w.items, w.values, w.custom, w.models, w.meta = nil, nil, nil, nil, nil
	w.foldSet, w.foldSplit, w.foldSummary, w.foldPinned, w.foldRecorded, w.foldCanon = false, 0, nil, nil, nil, nil
	w.calls = map[string]*callRecord{}
	// The links written are on the branch left: a call whose child is
	// linked there and answered here gets the link again.
	w.linked = map[string]bool{}
	w.callees, w.cancelled, w.spawns = nil, map[string]bool{}, map[string]bool{}
	w.env = nil
	w.base = ""
	w.attempt, w.attemptInput, w.attemptModel, w.retries = nil, nil, "", 0
	w.parents = map[string]string{}
	w.appOnly = map[string]bool{}
	w.heldNotes, w.seededNotes = nil, nil
}

// seed sets the writer's state from the session at its leaf.
func (w *writer) seed(ctx context.Context, s *agentsession.Session, owed bool) error {
	w.forced, w.hashes = nil, nil
	if s.Leaf() == "" {
		return nil
	}
	cx, err := s.Context()
	if err != nil {
		return fmt.Errorf("session: context at leaf: %w", err)
	}
	w.settings = cx.Settings
	// The path says whether a config is on record, not the context: a
	// fold leaves the config entries before it out of the context, and
	// cx.Settings has what they set from the fold's checkpoint.
	w.wroteConfig = hasConfig(s.Path(s.Leaf()))
	var folded []bool
	w.values, w.items, w.custom, folded = transcriptOf(cx)
	produced := producedModels(s.Path(s.Leaf()))
	w.models = make([]string, len(w.items))
	w.meta = make([]itemMeta, len(w.items))
	for i, id := range w.items {
		w.models[i] = produced[id]
		w.meta[i].folded = folded[i]
	}
	w.base = lastConfigBase(s.Path(s.Leaf()))
	w.seededNotes, w.heldNotes = lastHeldNotes(s.Path(s.Leaf())), nil
	w.callees, w.cancelled = calleesOf(s.Path(s.Leaf()))
	w.spawns = spawnsOf(s.Path(s.Leaf()))
	w.callers = callersOf(s.Path(s.Leaf()))
	// The env in force is the last on the path, one a compaction left
	// out of the context included: an env entry contributes nothing to
	// it, and still says where the calls after it ran. So is the cause
	// the last unhashed entry named, until a response with a hash.
	for _, e := range s.Path(s.Leaf()) {
		switch v := e.(type) {
		case *agentsession.EnvEntry:
			w.env = v
		case *agentsession.ResponseEntry:
			if v.RequestHash != "" {
				w.noted = nil
			}
		case *agentsession.CustomEntry:
			if v.NS != UnhashedNS {
				continue
			}
			var why Unhashed
			if json.Unmarshal(v.Data, &why) == nil {
				w.noted = &why
			}
		}
	}
	if owed {
		// The inputs the path still owes, for a recorder new to it:
		// Requeue hands them to the agent.
		queued, err := owedQueued(s)
		if err != nil {
			return fmt.Errorf("session: queued inputs at leaf: %w", err)
		}
		// Requeue hands each to the agent, so its media is resolved
		// as AgentOptions resolves the transcript's.
		m := resolverFor(s, append(w.rec.ReadOptions(), WithContext(ctx)))
		for _, q := range queued {
			item, err := m.item(s.ID(), q.Item)
			if err != nil {
				return fmt.Errorf("session: queued input %s: %w", q.ID, err)
			}
			in := &inboxItem{item: item, mode: q.Mode, trigger: q.Trigger, entry: q.ID, deliver: q.Deliver, parents: q.Parents}
			in.hidden, in.prov = queuedMarks(q)
			w.inbox = append(w.inbox, in)
		}
	}
	// Every call on the path, a call with its output included, so a
	// decision or dispatch for one the path has ended is skipped or
	// refused here rather than by the store.
	calls, err := s.Calls(s.Leaf())
	if err != nil {
		return fmt.Errorf("session: calls at leaf: %w", err)
	}
	if err := w.seedCalls(ctx, s, calls); err != nil {
		return err
	}
	w.appOnly = appOnlyCalls(s.Path(s.Leaf()))
	w.seedPresentations(s, s.Path(s.Leaf()), resolverFor(s, append(w.rec.ReadOptions(), WithContext(ctx))))
	return nil
}

// seedCalls records what the path holds for each of calls. A pending
// call with no dispatch on the path is looked for off it, on a branch a
// rebase left and, when the store can read sessions without holding
// them, in the session a fork was made from, as [WithOrigins] has
// [Pending] look; an origin the store fails to read is taken as one it
// does not hold.
func (w *writer) seedCalls(ctx context.Context, s *agentsession.Session, calls []*agentsession.Call) error {
	o := &origins{ctx: ctx, lenient: true}
	o.r, _ = w.rec.store.(agentsession.Reader)
	withdrawn := withdrawnDispatches(s.Path(s.Leaf()))
	for _, c := range calls {
		if c.Copied() {
			// Another session's call, held as context alone.
			w.copied[c.ID()] = true
			continue
		}
		off := false
		ranSession := ""
		var ranTrust, ranPathTrust *agentsession.Trust
		var ranItem openresponses.Item
		ranEntry, childOff := "", ""
		var calleesOff []agentsession.CalleeLink
		var ranParents []agentsession.EntryRef
		ranLink := ""
		if c.Output == nil && len(c.Dispatches) == 0 {
			at, d, err := o.dispatchOff(s, c.Entry.ID)
			if err != nil {
				return err
			}
			if off = d != nil; off {
				if _, ranEntry = outputAfter(at, d, c.Entry.ID); ranEntry != "" && at == s {
					// A link names a child of this session, so only a
					// branch of this session can lend one; a fork's
					// answer names the origin's output by copied_from
					// instead, and a reader follows the origin's link.
					childOff = subsessionOn(at, ranEntry, c.ID())
				}
				if ranEntry != "" && at != s {
					// The output is the origin's: one that repeats it
					// names it, with its trust.
					ranSession = at.ID()
					ranPathTrust = agentsession.PathTrust(at.Path(ranEntry))
					if e, ok := at.Entry(ranEntry); ok {
						if ie, ok := e.(*agentsession.ItemEntry); ok {
							ranTrust, ranItem = ie.Trust, ie.Item
						}
					}
				}
				if ranEntry != "" && at == s {
					// Nor does a fork take its origin's callee links:
					// the fork started none of that work and sent none
					// of those cancels, and its fork_of reaches the
					// origin, which holds them.
					calleesOff = calleesAt(at, ranEntry, d.ID, c.ID())
					if e, ok := at.Entry(ranEntry); ok {
						ranParents = e.Base().Parents
						if ie, ok := e.(*agentsession.ItemEntry); ok {
							ranLink = ie.FromLink
						}
					}
				}
			}
		}
		rec := callRecordOf(c, s.Header(), off)
		rec.ranEntry, rec.childOff, rec.calleesOff, rec.ranParents, rec.ranLink = ranEntry, childOff, calleesOff, ranParents, ranLink
		rec.ranSession, rec.ranTrust, rec.ranPathTrust, rec.ranItem = ranSession, ranTrust, ranPathTrust, ranItem
		rec.dispatchEntry = lastDispatch(c)
		rec.lastWithdrawn = withdrawn[rec.dispatchEntry]
		for _, d := range c.Dispatches {
			if !withdrawn[d.Base().ID] {
				rec.handedOff++
			}
		}
		w.calls[c.ID()] = rec
	}
	return nil
}

// appOnlyCalls returns the call IDs of the function calls on path
// written as custom entries, since the filter kept them from the model.
func appOnlyCalls(path []agentsession.Entry) map[string]bool {
	ids := map[string]bool{}
	for _, e := range path {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != openresponses.ItemTypeFunctionCall {
			continue
		}
		var call openresponses.FunctionCall
		if json.Unmarshal(c.Data, &call) == nil {
			ids[call.CallID] = true
		}
	}
	return ids
}

// callRecordOf is what the path holds for a call, for a writer seeded
// from it. off says the call has no dispatch on the path and one off
// it, on another branch, which a rebase above the dispatch leaves, or
// in the session a fork was made from: it may have run, as [Pending]
// reads it, and is unknown to the writer, a held one included, so what
// ends it without running is an answer, since the format keeps reject
// for a call no dispatch reached.
func callRecordOf(c *agentsession.Call, h agentsession.Header, off bool) *callRecord {
	if c.Output != nil {
		return &callRecord{entry: c.Entry.Base().ID, name: c.Call.Name, args: c.Call.Arguments, dispatched: len(c.Dispatches) > 0, answered: true}
	}
	decided := c.Args()
	if sameJSON(json.RawMessage(decided), c.Call.Arguments) {
		decided = ""
	}
	rec := &callRecord{
		entry: c.Entry.Base().ID, name: c.Call.Name, args: c.Call.Arguments, decided: decided,
		held: c.Held(), dispatched: len(c.Dispatches) > 0, rejected: c.Rejected(), ended: c.Answered(),
		unknown: c.State(h) == agentsession.CallUnknown || off,
	}
	if c.Returned() {
		rec.result = c.Result
	}
	return rec
}

// hasConfig reports whether a config entry is on the path.
func hasConfig(entries []agentsession.Entry) bool {
	for _, e := range entries {
		if _, ok := e.(*agentsession.ConfigEntry); ok {
			return true
		}
	}
	return false
}

type sessionIDKey struct{}

// ContextWithSessionID attaches the ID of the session a run is being
// written to. A host puts its own recorder's on the context it prompts
// with; [Recorder.ChildContext] puts a child's on the context the child
// run is given.
func ContextWithSessionID(ctx context.Context, sessionID string) context.Context {
	return context.WithValue(ctx, sessionIDKey{}, sessionID)
}

// SessionIDFromContext returns the ID of the session the run on ctx is
// written to, or "" when nothing put one there. It is what a layer that
// attributes its writes to a session reads, beside
// agentturn.RunIDFromContext: inside a child run it names the child's
// session, which the recorder creates and the host never otherwise
// sees. It knows only what was put on the context: for a child built
// without [Recorder.ChildContext] it is "", while the recorder writes
// that child's session all the same. [Recorder.SessionOf] is the
// complete answer, the session a record made with the context goes
// to, whichever way the child was built.
func SessionIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(sessionIDKey{}).(string)
	return id
}

// ChildContext returns ctx carrying the ID of the session the recorder
// will write a child run started under callID to, for
// agent.WithRunContext:
//
//	specialist := agent.New(childCfg,
//		agent.WithObserver(rec.Observe),
//		agent.WithRunContext(rec.ChildContext))
//
// The ID is derived from the session of the run on the context, the
// parent's, and the call, as the child's own header is, so the child's
// tools and hooks can attribute what they write to the session that
// holds the run making the write. A recorder that has to mint an ID
// instead, because the store could neither create nor reopen the
// derived one, writes that child elsewhere; the context then names a
// session the run did not go to, which is the one case this is wrong
// and the one where nothing was recorded properly anyway.
//
// When the store already holds the child's session, because the call
// runs again, the context also reserves every call ID in it with
// agentturn.ContextWithReservedCallIDs: the child's agent is new and
// knows none of the calls its earlier runs made, and the format names
// one call by a call ID in the whole session.
func (r *Recorder) ChildContext(ctx context.Context, callID string) context.Context {
	if callID == "" {
		return ctx
	}
	r.mu.Lock()
	parent := r.root
	if p, ok := r.runs[agentturn.RunIDFromContext(ctx)]; ok {
		parent = p
	}
	id := r.callChild(parent.id, callID)
	r.mu.Unlock()
	ctx = ContextWithSessionID(ctx, id)
	if s, err := r.store.Open(context.WithoutCancel(ctx), id); err == nil {
		if ids, err := CallIDs(s); err == nil {
			ctx = agentturn.ContextWithReservedCallIDs(ctx, ids...)
		}
	}
	return ctx
}

// cutOffRef is the ref of the end a writer writes for a run the
// process cut, closing it before it goes on.
const cutOffRef = "cut off: closed on resume"

// ChildRecord is the loader agent.WithRecord takes: what the record
// holds of the child a tools/agent call started, for the call run
// again under the key of the dispatch that started it, as the loop's
// replay rule runs a call that was in flight when the process stopped
// (RFC 0001, Composition, As a tool; #297):
//
//	specialist := agent.New(childCfg,
//		agent.WithObserver(rec.Observe),
//		agent.WithRunContext(rec.ChildContext),
//		agent.WithRecord(rec.ChildRecord))
//
// The parent is the session of the run on ctx, as for
// [Recorder.ChildContext]. A call whose dispatch on the parent's path
// is the first hand-off under call's key since the call's last output
// or result gets nil, and the tool starts it afresh: a first call, or
// one run again under another key, which is another operation. A call
// that repeats such a hand-off continues the child the last subsession
// link for the call after it names. When there is no such link, the
// process having stopped after the child started and before its link
// was written, or the recorder being made with [WithoutChildSessions],
// which holds no child, the call gets agent.ErrNoRecord and fails with
// the outcome unknown rather than repeat the child's work. A nested
// call, one a tool made through agentturn.Invoke, is read by the same
// rule from its [NestedCallNS] entries. A run of
// the child the process left open is closed, as [Resume] closes the
// root's, and the record returned seeds a new agent with the child's
// state at its leaf, as [AgentOptions] does, lists its pending calls,
// as [Pending] does, and answers those not held by the replay rule, as
// [ReplayAnswers] does with the tools cfg resolves; a call that never
// started, one the child's policy was deciding when the process
// stopped, is approved, which puts it to the policy again. A child
// whose last run had ended with nothing pending and nothing owed, or
// was cut after its own answer, is returned as that end, which the
// tool returns without running: Reason, Cause and the items that run
// appended as the record has them, and Err naming the end for one
// without an answer. The child's run
// is observed as any is, and goes on at the session's leaf.
//
// A call whose dispatch the parent's writer has just written as its
// first hand-off gets nil without a read of the record. Otherwise the
// parent's session is opened, which the recorder holds already, and the
// child's is read without a hold when the store is an
// agentsession.Reader, and opened, taking the hold, only to close a run
// the process cut or to queue again an input a run end names as written
// again after it, whose copy the process did not write. A store that
// guards sessions against a second writing process, as agentsession's
// jsonl, cas and remote stores do, refuses that open with
// agentsession.ErrSessionLocked while another process holds the child,
// and the call fails with the error rather than run again.
func (r *Recorder) ChildRecord(ctx context.Context, call agenttool.Call, cfg agentturn.Config) (*agent.Record, error) {
	if call.ID == "" || call.IdempotencyKey == "" {
		return nil, nil
	}
	// The recorder's lock is held only to read and write its own
	// state, and around what closes a cut run or writes its owed
	// inputs, so [Recorder.Close] waits for those writes or refuses
	// them: the opening and reading of the child and the host's code,
	// the child's ToolProvider and its tools' Replay, run without it,
	// so neither stalls the recording of every other event nor
	// deadlocks on a host that asks the recorder something.
	r.mu.Lock()
	parent := r.root
	if p, ok := r.runs[agentturn.RunIDFromContext(ctx)]; ok {
		parent = p
	}
	parentID, children := parent.id, r.children
	if c := parent.calls[call.ID]; c != nil && c.before != nil && c.before.handedOff == 0 {
		// The parent's writer has just written the call's first
		// hand-off: there is nothing on the record to continue, and no
		// need to read the parent's path to know it.
		r.mu.Unlock()
		return nil, nil
	}
	r.mu.Unlock()
	// What is read and written here is the record of work that may
	// have happened, so a cancel does not cut it short.
	bg := context.WithoutCancel(ctx)
	ps, err := r.store.Open(bg, parentID)
	if err != nil {
		return nil, fmt.Errorf("session: open %s for the call's child: %w", parentID, err)
	}
	childID, repeat := linkedUnder(ps.Path(ps.Leaf()), call.ID, call.IdempotencyKey)
	switch {
	case !repeat:
		return nil, nil
	case !children:
		return nil, fmt.Errorf("%w (the recorder keeps no child sessions)", agent.ErrNoRecord)
	case childID == "":
		return nil, fmt.Errorf("%w (session %s links no child to call %s after its hand-off)", agent.ErrNoRecord, parentID, call.ID)
	}
	// Read without a hold: a child returned as its end is not written,
	// and one that goes on is opened by the run that writes it.
	cs, err := r.peek(bg, childID)
	if err != nil {
		return nil, fmt.Errorf("session: read the child session %s: %w", childID, err)
	}
	r.mu.Lock()
	r.addChild(cs.ID())
	// The run that goes on is filed in the session the link names,
	// which for a call's second attempt is not the call's own.
	r.setCallChild(parentID, call.ID, cs.ID())
	r.mu.Unlock()
	if cs.Leaf() == "" {
		return nil, nil
	}
	runs, err := cs.Runs(cs.Leaf())
	if err != nil {
		return nil, fmt.Errorf("session: runs of %s: %w", childID, err)
	}
	// A fork's path opens with its parent's, whose runs are not the
	// child's: one cut off before its first run has none to continue,
	// and the call run again starts it ([Recorder.ForkCall]).
	runs = slices.DeleteFunc(runs, func(run *agentsession.Run) bool { return cs.Prefix(run.Start.ID) })
	if len(runs) == 0 {
		return nil, nil
	}
	last := runs[len(runs)-1]
	if last.End == nil {
		// The process stopped inside the run: the writer that goes on
		// closes it, as Resume closes the root's.
		if cs, err = r.store.Open(bg, childID); err != nil {
			return nil, fmt.Errorf("session: open the child session %s: %w", childID, err)
		}
		if err := r.writeLocked(childID, func(w *writer) error {
			return w.closeOpenRun(bg, cs, agentsession.ReasonError, cutOffRef, true)
		}); err != nil {
			return nil, err
		}
		if cs, err = r.store.Open(bg, childID); err != nil {
			return nil, fmt.Errorf("session: open the child session %s: %w", childID, err)
		}
	} else if len(lostQueued(cs)) > 0 {
		// The process stopped between the run's end and the copies of
		// the inputs it names, which are written as Resume writes them.
		if cs, err = r.store.Open(bg, childID); err != nil {
			return nil, fmt.Errorf("session: open the child session %s: %w", childID, err)
		}
		if err := r.writeLocked(childID, func(w *writer) error { return w.repeatOwed(bg, cs) }); err != nil {
			return nil, err
		}
		if cs, err = r.store.Open(bg, childID); err != nil {
			return nil, fmt.Errorf("session: open the child session %s: %w", childID, err)
		}
	}
	opts := append(r.ReadOptions(), WithContext(ctx))
	pending, err := Pending(cs, opts...)
	if err != nil {
		return nil, err
	}
	out := &agent.Record{RunID: last.RunID(), Pending: pending}
	var held []*inboxItem
	if out.Queued, held, err = handBack(cs, opts); err != nil {
		return nil, err
	}
	r.mu.Lock()
	if len(held) == 0 {
		delete(r.handedBack, cs.ID())
	} else {
		if r.handedBack == nil {
			r.handedBack = map[string][]*inboxItem{}
		}
		r.handedBack[cs.ID()] = held
	}
	r.mu.Unlock()
	if len(pending) == 0 && len(out.Queued) == 0 {
		items, err := runItems(cs, last, opts)
		if err != nil {
			return nil, err
		}
		end := recordedEnd(last, items)
		if end != nil {
			out.End = end
			return out, nil
		}
	}
	if out.Options, err = AgentOptions(cs, opts...); err != nil {
		return nil, err
	}
	if out.Answers, err = ReplayAnswers(ctx, cs, cfg.ResolveTools(ctx), opts...); err != nil {
		return nil, err
	}
	return out, nil
}

// writeLocked runs write with a new writer of the session id, under the
// recorder's lock, as every write of the recorder is made.
func (r *Recorder) writeLocked(id string, write func(*writer) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return write(newWriter(r, id))
}

// handBack returns the inputs the child session cs owes at its leaf,
// as the continued child is handed them, in the order they were
// accepted, and the inbox items the recorder remembers them by, so the
// child's reports of them write nothing: the path holds each, closed
// and queued again by the end that closed the cut run.
func handBack(cs *agentsession.Session, opts []ReadOption) ([]agent.QueuedInput, []*inboxItem, error) {
	owed, err := owedQueued(cs)
	if err != nil {
		return nil, nil, fmt.Errorf("session: queued inputs of %s: %w", cs.ID(), err)
	}
	if len(owed) == 0 {
		return nil, nil, nil
	}
	// Resolved as Requeue resolves the root's, so a sidecar session's
	// media comes back as the agent holds it.
	m := resolverFor(cs, opts)
	var out []agent.QueuedInput
	var held []*inboxItem
	for _, q := range owed {
		item, err := m.item(cs.ID(), q.Item)
		if err != nil {
			return nil, nil, fmt.Errorf("session: queued input %s: %w", q.ID, err)
		}
		in := &inboxItem{item: item, mode: q.Mode, trigger: q.Trigger, entry: q.ID, deliver: q.Deliver, parents: q.Parents, held: true, awaiting: true}
		in.hidden, in.prov = queuedMarks(q)
		held = append(held, in)
		mode := agentturn.QueueFollowUp
		if in.mode == agentsession.ModeSteer {
			mode = agentturn.QueueSteer
		}
		var trigger agentturn.Trigger
		if in.trigger != nil {
			trigger = agentTrigger(in.trigger)
		}
		out = append(out, agent.QueuedInput{Item: in.marked(), Mode: mode, Deliver: in.deliver, Trigger: trigger})
	}
	return out, held, nil
}

// takeHandedBack returns the input handed back to the child session id
// that item is, once, and nil when there is none. The caller holds
// r.mu. It matches by identity: an input is handed back marked
// ([inboxItem.marked]), and the marks wrap the item the recorder holds,
// which the child's queued report carries without them, so a hidden
// input or one with trust or an instructions part is found as a plain
// one is.
func (r *Recorder) takeHandedBack(id string, item openresponses.Item) *inboxItem {
	for i, in := range r.handedBack[id] {
		if in.awaiting && in.item == item {
			r.handedBack[id] = append(r.handedBack[id][:i:i], r.handedBack[id][i+1:]...)
			in.awaiting = false
			return in
		}
	}
	return nil
}

// linkedUnder reads path for the call callID running under key, whose
// dispatch is the last hand-off of the call on path. repeat says that
// dispatch repeats an earlier hand-off under key that no output or
// result for the call followed, so the call may have started a child
// that ran; a hand-off under another key is another operation, a
// withdrawn one never happened, and an output or a result ends the
// operation. child is the session the last subsession link for the
// call after such an earlier hand-off names, "" when none does.
//
// A nested call, one a tool made through agentturn.Invoke, is read
// from its [NestedCallNS] entries by the same rule: its dispatch phase
// is a hand-off under the key it carries, an end it was withdrawn on
// undoes the hand-off before it, and an end of its own, one not cut
// off, ends the operation.
func linkedUnder(path []agentsession.Entry, callID, key string) (child string, repeat bool) {
	handOffs := 0
	for _, e := range path {
		switch v := e.(type) {
		case *agentsession.CustomEntry:
			if v.NS != NestedCallNS {
				continue
			}
			var n NestedCall
			if json.Unmarshal(v.Data, &n) != nil || n.CallID != callID {
				continue
			}
			switch {
			case n.Phase == nestedDispatch && n.IdempotencyKey != key:
				handOffs, child = 0, ""
			case n.Phase == nestedDispatch:
				handOffs++
			case n.Phase == agentsession.RunEnd && n.Withdrawn:
				if handOffs > 0 {
					handOffs--
				}
			case n.Phase == agentsession.RunEnd && !n.Cut:
				handOffs, child = 0, ""
			}
		case *agentsession.DispatchEntry:
			if v.CallID != callID {
				continue
			}
			if v.IdempotencyKey != key {
				handOffs, child = 0, ""
				continue
			}
			handOffs++
		case *agentsession.DecisionEntry:
			if v.CallID == callID && v.Withdrawn && handOffs > 0 {
				handOffs--
			}
		case *agentsession.ResultEntry:
			if v.CallID == callID {
				handOffs, child = 0, ""
			}
		case *agentsession.ItemEntry:
			if out, ok := v.Item.(*openresponses.FunctionCallOutput); ok && out.CallID == callID {
				handOffs, child = 0, ""
			}
		case *agentsession.LinkEntry:
			if v.Rel != agentsession.RelSubsession || v.CallID != callID || v.URL != "" || v.Cancel != "" || v.SpawnID != "" {
				continue
			}
			if handOffs > 0 {
				child = v.Session
			}
		}
	}
	return child, handOffs > 1
}

// runItems returns the items run appended, as its run end gives them,
// read from its segment and resolved as [Transcript] resolves them:
// another run's items are not its own, and its answer is the last of
// these or none.
func runItems(s *agentsession.Session, run *agentsession.Run, opts []ReadOption) (openresponses.Items, error) {
	var items openresponses.Items
	for _, e := range run.Segment {
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			items = append(items, ie.Item)
		}
	}
	if err := resolverFor(s, opts).items(s.ID(), items); err != nil {
		return nil, err
	}
	return items, nil
}

// recordedEnd is the end of run, the child's last, with nothing
// pending, as a call that runs again returns it, items being the items
// the run appended ([runItems]): nil for a run the process cut before
// its answer, an earlier run's answer at the leaf being no answer of
// its, which goes on. A run that ended without an answer carries an
// error naming its end.
func recordedEnd(run *agentsession.Run, items openresponses.Items) *agentturn.RunEnd {
	end := &agentturn.RunEnd{RunID: run.RunID(), Items: agentturn.Transcript(items)}
	if run.End == nil || run.End.Ref == cutOffRef {
		// Cut: an answer the model gave before the cut stands.
		if _, ok := end.Answer(); !ok {
			return nil
		}
		end.Reason = agentturn.ReasonDone
		return end
	}
	switch {
	case run.End.Reason == agentsession.ReasonAborted && stoppedCause(run.End.Ref) != "":
		// A stop after a last response that ended incomplete, which
		// the format reads as aborted with the cause as ref (#314): a
		// content filter's, an answer cut at the output limit, or a
		// terminating result, the turn limit or the stop hook after a
		// response so cut. It reads back as the stop it was, so a
		// terminating tool's output is still the answer and a host's
		// no-answer function is still asked. A guard's stop, written
		// with its error, stays the failure it reads as.
		end.Reason = agentturn.ReasonStopped
		end.Cause = stoppedCause(run.End.Ref)
		// What the live end carried: the last response's details,
		// whatever stopped the run after it, and a content filter's
		// refusal.
		end.Incomplete, end.Refusal = lastIncomplete(run)
		if end.Cause != agentturn.StopContentFilter {
			end.Refusal = ""
		}
	case run.End.Reason == agentsession.ReasonDone:
		end.Reason = agentturn.ReasonDone
	case run.End.Reason == agentsession.ReasonStopped:
		end.Reason = agentturn.ReasonStopped
		cause, _, _ := strings.Cut(run.End.Ref, ":")
		end.Cause = agentturn.StopCause(cause)
	default:
		end.Reason = agentturn.ReasonError
		end.Err = fmt.Errorf("its run %s ended %s on the record: %s", run.RunID(), run.End.Reason, run.End.Ref)
	}
	return end
}

// lastIncomplete is what the end of run carried live, read from its
// segment: the incomplete_details of its last response, extension
// members included, and the text of the refusal parts of that
// response's assistant messages, joined as the loop joins them. A last
// response that ended incomplete naming no reason, with no details or
// details whose reason is empty, reads as the loop read it live: cut
// at the output limit, max_output_tokens (#317).
func lastIncomplete(run *agentsession.Run) (*openresponses.IncompleteDetails, string) {
	var last *agentsession.ResponseEntry
	for _, e := range run.Segment {
		if r, ok := e.(*agentsession.ResponseEntry); ok {
			last = r
		}
	}
	if last == nil || last.Incomplete == nil && last.Status != openresponses.ResponseStatusIncomplete {
		return nil, ""
	}
	var details openresponses.IncompleteDetails
	if last.Incomplete != nil {
		details = *last.Incomplete
		details.Extra = maps.Clone(last.Incomplete.Extra)
	}
	if details.Reason == "" {
		details.Reason = openresponses.IncompleteReasonMaxOutputTokens
	}
	var parts []string
	for _, e := range run.Segment {
		ie, ok := e.(*agentsession.ItemEntry)
		if !ok || ie.ResponseID == "" || ie.ResponseID != last.ResponseID {
			continue
		}
		if m, ok := ie.Item.(*openresponses.Message); ok && m.Role == openresponses.RoleAssistant {
			for _, part := range m.Content {
				if p, ok := part.(*openresponses.Refusal); ok && p.Refusal != "" {
					parts = append(parts, p.Refusal)
				}
			}
		}
	}
	return &details, strings.Join(parts, "\n")
}

// stoppedCause is the stop a run end written aborted with ref names,
// the cause before any ":", for every cause but a guard's; ref
// "incomplete", a response that ended incomplete naming no reason,
// reads as the output limit's. It is empty for anything else.
func stoppedCause(ref string) agentturn.StopCause {
	cause, _, _ := strings.Cut(ref, ":")
	switch c := agentturn.StopCause(cause); c {
	case agentturn.StopMaxTurns, agentturn.StopHook, agentturn.StopTerminate, agentturn.StopPartialTerminate,
		agentturn.StopRefused, agentturn.StopContentFilter, agentturn.StopMaxOutputTokens:
		return c
	case "incomplete":
		return agentturn.StopMaxOutputTokens
	}
	return ""
}

// StartChild records a child agent the host starts itself, not
// through a model's function call, such as a pass that consolidates
// memory after a turn, as a subsession of the session it serves (RFC
// 0001, The record; agentsession RFC 0001, link). The parent is the
// session [Recorder.Annotate] files an entry in for ctx: the session
// of the run on ctx, a child's after its run ended, or the recorder's
// own. StartChild writes the parent's subsession link carrying
// spawnID, durably, before the child's header exists, and returns ctx
// carrying the child's ID, derived as
// agentsession.SpawnedSessionID(parent, spawnID), as
// [SessionIDFromContext] reads it. A run prompted with that context
// and observed by [Recorder.Observe] is written to the child, whose
// header names the parent in parent_session and spawnID in
// spawned_by:
//
//	ctx, err := rec.StartChild(ctx, agentsession.NewSpawnID())
//	if err != nil {
//		return err
//	}
//	child := agentturn.New(cfg)
//	defer child.Subscribe(func(ctx context.Context, ev agentturn.Event) error {
//		rec.Observe(ctx, ev)
//		return nil
//	})()
//	_, err = child.Prompt(agent.ContextWithConfig(ctx, cfg), input)
//
// The child's session is created at its first run's start, named
// after the configuration agent.ContextWithConfig puts on the
// context, so a link whose session does not exist says the child never
// ran. A later run of the same agent under the context continues the
// session at its leaf, and [Recorder.ContinueChild] gives a context
// for the spawn again, to a recorder resumed on the parent among
// others, since the context, not the recorder, holds the spawn. The
// context StartChild returned is for the agent it was given to: it was
// made before the child had a session, so it reserves none of the
// child's call IDs, and a new agent continuing the child, after a
// resume or for each pass, takes its context from ContinueChild, which
// does; with the old one its model's first call may repeat an ID the
// child holds, which the store refuses, and the rest of the run is
// missing from the record. A call
// child the host's child runs through a tool is that child's
// subsession, as any is, and an agent a hook or tool of the child
// starts with its context and no call is not the spawn again, which it
// would interleave with, but a child of the child's session, which the
// recorder links from there by a spawn ID of its own when its run
// starts, a fresh one for each run, so it is counted as delegated
// work; a host that wants to continue it starts it with StartChild
// from that context instead. The writer of each
// of the child's runs is released at the run's end.
//
// A run started inside the parent's run, from its hook or its tool,
// takes the parent run's quarantine, as a tool's child does. Made with
// a context that carries none, as a pass after a turn's is, the
// context returned carries what the parent's record quarantined as an
// agentturn.QuarantineSet, which the child's agent takes when its run
// starts: it names the parent's items by identity, so a child seeded
// with the items the parent's agent holds leaves them out, and a host
// that seeds it from a copy binds the copy itself
// (agentturn.QuarantineSet.Bind).
//
// spawnID is the host's to choose, a UUIDv7 from
// agentsession.NewSpawnID serving, and is drawn from ASCII letters,
// digits, '_' and '-'. One the parent's session already carries, on
// any branch, is refused with agentsession.ErrSpawnIDRepeated, as one
// in another form is with an error, and nothing is written: a child
// already started is continued with ContinueChild. A recorder
// made with [WithoutChildSessions] writes none and refuses.
func (r *Recorder) StartChild(ctx context.Context, spawnID string) (context.Context, error) {
	if !validSpawnID(spawnID) {
		return ctx, fmt.Errorf("session: spawn ID %q is not a non-empty string of ASCII letters, digits, '_' and '-'", spawnID)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.children {
		return ctx, errNoChildSessions
	}
	w, err := r.spawnWriter(ctx)
	if err != nil {
		return ctx, err
	}
	id := agentsession.SpawnedSessionID(w.id, spawnID)
	if _, err := w.append(context.WithoutCancel(ctx), agentsession.NewSpawnLink(id, spawnID)); err != nil {
		return ctx, err
	}
	return r.spawnContext(ctx, w, spawnRef{parent: w.id, spawnID: spawnID, child: id, call: callOnContext(ctx)}), nil
}

// ForkChild starts a child the host runs itself, as [Recorder.StartChild]
// does, whose session is a fork of the parent's: its header names the
// parent, the spawn and, as its base, the entry at of the parent's path,
// so the child's path opens with the parent's path to at, the prefix,
// and its own entries hang from there. An empty at is the parent's leaf
// before the link. The child's context is the parent's at the base, so
// its requests carry the parent's conversation and are recorded with
// hashes that verify, where a child of StartChild seeded with those
// items is recorded with none.
//
// Unlike StartChild's, the child's session exists when ForkChild
// returns: the host seeds the child's agent from it, as it would a
// session it resumes, and prompts it under the context returned:
//
//	cctx, err := rec.ForkChild(ctx, spawnID, at)
//	cs, err := store.Open(ctx, session.SessionIDFromContext(cctx))
//	opts, err := session.AgentOptions(cs, rec.ReadOptions()...)
//	child := agentturn.New(cfg, opts...)
//
// A later agent for the child is made the same way under
// [Recorder.ContinueChild]'s context, which needs no base: the header
// holds it. The context returned reserves every call ID of the prefix,
// as ContinueChild's does. The child's session is named after its
// configuration at its first run, as any child is.
//
// The base is the host's to choose and is usually not the leaf. A base
// inside a run leaves that run open on the fork, and ForkChild closes
// it there, interrupted, with a ref naming the fork, as [Start] does
// on a based header. A call the prefix holds without its output is
// pending in the child, which [AgentOptions] hands its agent: a host
// forking for a call its own model made forks before the call, at
// [EntryBefore] of it. The prefix must stand alone and be in a form the
// child's header can hold, as agentsession.Fork says; what it refuses
// is refused here and the link is not written.
//
// [agentsession.Session.Prefix] tells an entry the child inherited
// from one it wrote, whatever was folded since, and [OwnPath] is the
// child's path without the prefix. A fold in the child that covers
// inherited items is a compaction entry of the child's own: the prefix
// stays on its path and out of its context, as a fold in the parent
// would leave it.
//
// A spawn ID the session carries is refused as StartChild refuses it,
// and an at the parent's path at its leaf does not hold with
// agentsession.ErrNoEntry.
func (r *Recorder) ForkChild(ctx context.Context, spawnID, at string) (context.Context, error) {
	return r.fork(ctx, spawnID, func(s *agentsession.Session) (string, error) {
		if at == "" {
			return s.Leaf(), nil
		}
		return at, nil
	})
}

// ErrNoCall is the error of [Recorder.ForkChildBefore] for a call ID
// the parent's path at its leaf holds no function call of.
var ErrNoCall = errors.New("session: no function call on the path carries the call ID")

// ForkChildBefore is [Recorder.ForkChild] at the entry before the
// function call callID in the parent's session, [EntryBefore] of it:
// the fork a host makes for a call the parent's model made and still
// holds, whose child should open with what the model had seen when it
// made the call and not with the call itself. The parent is the session
// ForkChild would fork for ctx, so the host opens nothing and names no
// entry:
//
//	cctx, err := rec.ForkChildBefore(ctx, spawnID, call.CallID)
//
// A call ID the parent's path at its leaf holds no call of, or holds
// as the session's first entry, with nothing before it to fork at,
// does not hold with [ErrNoCall], and nothing is written.
func (r *Recorder) ForkChildBefore(ctx context.Context, spawnID, callID string) (context.Context, error) {
	return r.fork(ctx, spawnID, func(s *agentsession.Session) (string, error) {
		at, ok := EntryBefore(s, callID)
		if !ok {
			return "", fmt.Errorf("session: fork %s before call %q: %w", s.ID(), callID, ErrNoCall)
		}
		return at, nil
	})
}

// fork is [Recorder.ForkChild] at the entry base names in the parent's
// session.
func (r *Recorder) fork(ctx context.Context, spawnID string, base func(*agentsession.Session) (string, error)) (context.Context, error) {
	if !validSpawnID(spawnID) {
		return ctx, fmt.Errorf("session: spawn ID %q is not a non-empty string of ASCII letters, digits, '_' and '-'", spawnID)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.children {
		return ctx, errNoChildSessions
	}
	w, err := r.spawnWriter(ctx)
	if err != nil {
		return ctx, err
	}
	bg := context.WithoutCancel(ctx)
	s, err := r.store.Open(bg, w.id)
	if err != nil {
		return ctx, fmt.Errorf("session: open %s to fork it: %w", w.id, err)
	}
	at, err := base(s)
	if err != nil {
		return ctx, err
	}
	on := false
	for _, e := range s.Path(s.Leaf()) {
		on = on || e.Base().ID == at
	}
	if at == "" || !on {
		return ctx, fmt.Errorf("session: fork %s at %q: %w", w.id, at, agentsession.ErrNoEntry)
	}
	id := agentsession.SpawnedSessionID(w.id, spawnID)
	// What the store would refuse of the fork is refused before the
	// link says there is a child.
	if _, err := agentsession.Fork(s, at, r.forkHeader(w, id, spawnID, at)); err != nil {
		return ctx, fmt.Errorf("session: fork %s at %s: %w", w.id, at, err)
	}
	link := agentsession.NewSpawnLink(id, spawnID)
	raw, err := json.Marshal(at)
	if err != nil {
		return ctx, err
	}
	setMember(&link.EntryBase, ForkBaseMember, raw)
	if _, err := w.append(bg, link); err != nil {
		return ctx, err
	}
	cs, err := r.forkChild(bg, w, id, spawnID, at)
	if err != nil {
		return ctx, err
	}
	return r.forkContext(ctx, w, spawnRef{parent: w.id, spawnID: spawnID, child: id, call: callOnContext(ctx)}, cs), nil
}

// forkHeader is the header of the child session id that forks w's at
// the entry at, for the spawn.
func (r *Recorder) forkHeader(w *writer, id, spawnID, at string) agentsession.Header {
	return agentsession.Header{
		ID: id, ParentSession: w.id, Base: at, SpawnedBy: spawnID, Harness: r.harness, CWD: w.cwd, Media: w.media,
		Records: append(append([]string(nil), agentsession.AllRecords...), agentsession.TypeQueued, agentsession.TypeResult),
	}
}

// forkChild creates the child session id as a fork of w's at the entry
// at and closes the run the base left open on it, or opens the one a
// stop left already made. The caller holds r.mu.
func (r *Recorder) forkChild(ctx context.Context, w *writer, id, spawnID, at string) (*agentsession.Session, error) {
	if r.closed {
		return nil, fmt.Errorf("session: create forked child session: %w", ErrRecorderClosed)
	}
	cs, err := r.store.Create(ctx, r.forkHeader(w, id, spawnID, at))
	if errors.Is(err, agentsession.ErrSessionExists) {
		if cs, err = r.store.Open(ctx, id); err != nil {
			return nil, fmt.Errorf("session: open forked child %s: %w", id, err)
		}
		r.addChild(cs.ID())
		return cs, nil
	}
	if err != nil {
		return nil, fmt.Errorf("session: create forked child session: %w", err)
	}
	r.addChild(cs.ID())
	cw := newWriter(r, cs.ID())
	cw.cwd, cw.media = w.cwd, cs.Header().Media
	cw.parent, cw.parentID = w, w.id
	if err := cw.closeOpenRun(ctx, cs, agentsession.ReasonInterrupted, "fork at "+at, false); err != nil {
		return nil, err
	}
	if cs, err = r.store.Open(ctx, id); err != nil {
		return nil, fmt.Errorf("session: open forked child %s: %w", id, err)
	}
	return cs, nil
}

// forkContext is [Recorder.spawnContext] for a forked child, whose
// session cs exists: it reserves the call IDs cs holds, the prefix's
// among them. The caller holds r.mu.
func (r *Recorder) forkContext(ctx context.Context, w *writer, ref spawnRef, cs *agentsession.Session) context.Context {
	ctx = r.spawnContext(ctx, w, ref)
	if ids, err := CallIDs(cs); err == nil {
		ctx = agentturn.ContextWithReservedCallIDs(ctx, ids...)
	}
	return ctx
}

// EntryBefore returns the entry the item entry of the function call
// callID hangs from, on the path at the session's leaf: the base that
// forks a session before that call, with whatever its response put out
// ahead of it. It reports false when the path holds no such call.
func EntryBefore(s *agentsession.Session, callID string) (string, bool) {
	for _, e := range s.Path(s.Leaf()) {
		it, ok := e.(*agentsession.ItemEntry)
		if !ok {
			continue
		}
		if c, ok := it.Item.(*openresponses.FunctionCall); ok && c.CallID == callID {
			return it.Parent, it.Parent != ""
		}
	}
	return "", false
}

// OwnPath returns the path at the session's leaf without the prefix a
// fork opens with: the entries the session wrote itself, which for a
// session with no base is the whole path. It is what a reader of a
// child [Recorder.ForkChild] made takes for the child's own record.
func OwnPath(s *agentsession.Session) []agentsession.Entry {
	var own []agentsession.Entry
	for _, e := range s.Path(s.Leaf()) {
		if !s.Prefix(e.Base().ID) {
			own = append(own, e)
		}
	}
	return own
}

// PrefixPath returns the part of the path at the session's leaf a fork
// opens with: the entries it inherited from the session it forked, in
// order, and none for a session with no base. It is the counterpart of
// [OwnPath], and the two together are the path. A fork of a fork
// inherits the first fork's prefix and what that fork wrote before the
// base.
func PrefixPath(s *agentsession.Session) []agentsession.Entry {
	var prefix []agentsession.Entry
	for _, e := range s.Path(s.Leaf()) {
		if s.Prefix(e.Base().ID) {
			prefix = append(prefix, e)
		}
	}
	return prefix
}

// ErrNoSpawn is the error of [Recorder.ContinueChild] for a spawn ID
// no subsession link on the parent's path carries.
var ErrNoSpawn = errors.New("session: no subsession link on the path carries the spawn ID")

// ContinueChild returns a context for a child the host started with
// [Recorder.StartChild], whose link the parent's path holds, as
// StartChild returned one, and writes nothing, but for a child of
// [Recorder.ForkChild] whose session a stop cut off before it was made,
// which is made now from the base its link names: a host that did not keep
// that context, a recorder resumed in another process for one,
// continues the child under it, and a run prompted with it and
// observed by [Recorder.Observe] continues the child's session at its
// leaf. The parent is the session StartChild would link from for ctx.
// When the child's session exists the context also reserves every call
// ID in it with agentturn.ContextWithReservedCallIDs, as
// [Recorder.ChildContext] does, since the agent continuing it may be
// new and know none of them: a new agent continuing a child takes its
// context from here, never from an earlier StartChild, which reserves
// nothing. A spawn ID no link on the path carries is
// refused with [ErrNoSpawn], as is one whose link names a callee in
// another system; StartChild, not ContinueChild, starts a child, and
// refuses a spawn ID the session carries.
func (r *Recorder) ContinueChild(ctx context.Context, spawnID string) (context.Context, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.children {
		return ctx, errNoChildSessions
	}
	w, err := r.spawnWriter(ctx)
	if err != nil {
		return ctx, err
	}
	s, err := r.store.Open(context.WithoutCancel(ctx), w.id)
	if err != nil {
		return ctx, fmt.Errorf("session: open %s for its spawn links: %w", w.id, err)
	}
	var link *agentsession.LinkEntry
	for _, e := range s.Path(s.Leaf()) {
		if l, ok := e.(*agentsession.LinkEntry); ok && l.Rel == agentsession.RelSubsession && l.SpawnID == spawnID && l.Cancel == "" {
			link = l
		}
	}
	if spawnID == "" || link == nil || link.URL != "" {
		return ctx, fmt.Errorf("%w: %q in %s", ErrNoSpawn, spawnID, w.id)
	}
	if raw, ok := link.Unknown[ForkBaseMember]; ok {
		// A forked child has its session from ForkChild; one a stop
		// cut off before the header is made now, so no agent runs it
		// without the prefix.
		var at string
		if err := json.Unmarshal(raw, &at); err != nil || at == "" {
			return ctx, fmt.Errorf("session: the link of spawn %q names no fork base: %s", spawnID, raw)
		}
		if _, err := r.forkChild(context.WithoutCancel(ctx), w, link.Session, spawnID, at); err != nil {
			return ctx, err
		}
	}
	ctx = r.spawnContext(ctx, w, spawnRef{parent: w.id, spawnID: spawnID, child: link.Session, call: callOnContext(ctx)})
	if cs, err := r.store.Open(context.WithoutCancel(ctx), link.Session); err == nil {
		r.addChild(cs.ID())
		if ids, err := CallIDs(cs); err == nil {
			ctx = agentturn.ContextWithReservedCallIDs(ctx, ids...)
		}
	}
	return ctx, nil
}

// errNoChildSessions refuses a spawn to a recorder made with
// [WithoutChildSessions].
var errNoChildSessions = errors.New("session: the recorder writes no child sessions")

// spawnWriter returns the writer of the session a spawn made with ctx
// is linked from: the one [Recorder.Annotate] files an entry in. The
// caller holds r.mu.
func (r *Recorder) spawnWriter(ctx context.Context) (*writer, error) {
	w := r.writerOf(ctx)
	if w == r.root {
		cw, err := r.reopen(ctx)
		if err != nil {
			return nil, err
		}
		if cw != nil {
			w = cw
		}
	}
	return w, nil
}

// spawnContext returns ctx carrying ref and the child's session ID, for
// the host to prompt the child with. w is the writer of the session
// holding the link. When ctx carries no quarantine, made outside the
// parent's run as a pass after a turn is, it also carries what the
// parent's record says is quarantined, as an
// agentturn.QuarantineSet, so a child seeded with the parent's
// conversation leaves it out as a child a tool starts inside the run
// does (RFC 0001 The request, step 3). The caller holds r.mu.
func (r *Recorder) spawnContext(ctx context.Context, w *writer, ref spawnRef) context.Context {
	if agentturn.QuarantineFromContext(ctx).Generation() == 0 {
		if set := r.recordedQuarantine(ctx, w); set != nil {
			ctx = agentturn.ContextWithQuarantineSet(ctx, set)
		}
	}
	return ContextWithSessionID(context.WithValue(ctx, spawnKey{}, ref), ref.child)
}

// recordChildQuarantine records quarantined, a child agent's
// quarantine as [agentturn.QuarantineAdded] carries it, in the child
// session id: through the writer of a run of it the recorder holds, or
// else one seeded from the session's leaf, as a later run's would be.
// The child's agent's items are kept beside what its writers left, for
// a spawn made from the child. The caller holds r.mu.
func (r *Recorder) recordChildQuarantine(ctx context.Context, id string, quarantined openresponses.Items) error {
	if set, err := agentturn.NewQuarantineSet(quarantined...); err == nil && len(quarantined) > 0 {
		if r.quarantined == nil {
			r.quarantined = map[string]*agentturn.QuarantineSet{}
		}
		r.quarantined[id] = unionQuarantine(r.quarantined[id], set)
	}
	for _, w := range r.runs {
		if w.id == id {
			return w.recordQuarantine(context.WithoutCancel(ctx), quarantined)
		}
	}
	if !r.childIDs[id] {
		return nil
	}
	s, err := r.store.Open(context.WithoutCancel(ctx), id)
	if err != nil {
		return err
	}
	w := newWriter(r, id)
	w.cwd, w.media = s.Header().CWD, s.Header().Media
	if err := w.seed(context.WithoutCancel(ctx), s, false); err != nil {
		return err
	}
	return w.recordQuarantine(context.WithoutCancel(ctx), quarantined)
}

// unionQuarantine returns a set holding every item of a and of b, by
// identity, either nil.
func unionQuarantine(a, b *agentturn.QuarantineSet) *agentturn.QuarantineSet {
	var items openresponses.Items
	for _, s := range []*agentturn.QuarantineSet{a, b} {
		if s != nil {
			items = append(items, s.Items()...)
		}
	}
	if len(items) == 0 {
		return nil
	}
	set, err := agentturn.NewQuarantineSet(items...)
	if err != nil {
		return nil
	}
	return set
}

// recordedQuarantine returns what the record of w's session says is
// quarantined at its leaf. A writer the recorder keeps for the
// session, the root's or a live run's, found by the session's ID,
// holds it, naming the agent's own items. One reopened for a
// child whose run ended knows only the calls on its path: the set the
// child's writer held when it was released is taken, naming the
// child's agent's items, and for a child this recorder did not write,
// the session is read and seeded into a writer of its own, dropped
// after, whose set names the items as the record holds them, which an
// agent seeded from the record holds too. The caller holds r.mu.
func (r *Recorder) recordedQuarantine(ctx context.Context, w *writer) *agentturn.QuarantineSet {
	// The writer is found by its session: a spawn made with the
	// context of a run that ended is linked through a writer reopened
	// for it while the session's next run may be live, whose writer
	// holds what that run has quarantined since. A live writer seeded
	// from the store names what earlier runs quarantined as the store
	// holds it, and the set an earlier writer left at its release names
	// the same items as that run's agent held them, so both are taken:
	// a quarantine names an item by identity.
	if w.id == r.root.id {
		return r.root.quarantineSet()
	}
	var live *agentturn.QuarantineSet
	found := false
	for _, lw := range r.runs {
		if lw.id == w.id {
			live, found = lw.quarantineSet(), true
			break
		}
	}
	released, wasReleased := r.quarantined[w.id]
	switch {
	case found && wasReleased:
		return unionQuarantine(live, released)
	case found:
		return live
	case wasReleased:
		return released
	}
	s, err := r.store.Open(context.WithoutCancel(ctx), w.id)
	if err != nil {
		return nil
	}
	sw := newWriter(r, w.id)
	sw.cwd, sw.media = w.cwd, w.media
	if sw.seed(context.WithoutCancel(ctx), s, false) != nil {
		return nil
	}
	return sw.quarantineSet()
}

// spawnKey is the context key of the [spawnRef] StartChild and
// ContinueChild put on the context they return.
type spawnKey struct{}

// callOnContext returns the ID of the agenttool call on ctx, or "".
func callOnContext(ctx context.Context) string {
	if call, ok := agenttool.CallFrom(ctx); ok {
		return call.ID
	}
	return ""
}

// validSpawnID reports whether id is in the form the format takes a
// spawn_id in: non-empty, of ASCII letters, digits, '_' and '-'.
func validSpawnID(id string) bool {
	if id == "" {
		return false
	}
	for _, c := range []byte(id) {
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// observedChild returns the writer of the session an observed run on
// ctx is a child of, the key naming the child and the child's derived
// ID, "" for a child with neither a call nor a spawn. The run is the
// host's spawn when ctx carries one ([spawnRef]), the call on ctx is
// the one the spawn was made under, none for a spawn made outside a
// tool, and the run on ctx is not one written to the spawned child:
// a call child the spawned child runs through a tool carries the
// spawn on its context too, under a call of its own, and an agent a
// hook of the spawned child starts with the hook's context carries it
// under the spawned child's run, beside which it would interleave. The
// latter is a child of the spawned child's session, which the recorder
// links at its run's start by a spawn ID of its own (childKey.fresh).
// A spawn's parent is the session the spawn's link is in. A call child's parent is the session
// of the run on ctx: the one being written, or, for a run that ended,
// the session the recorder remembers for it, reopened at its leaf, so
// a call child prompted again after its parent's run ended continues
// under that parent; else the recorder's own. The caller holds r.mu.
func (r *Recorder) observedChild(ctx context.Context) (*writer, childKey, string, error) {
	runID := agentturn.RunIDFromContext(ctx)
	callID := callOnContext(ctx)
	sp, hasSpawn := ctx.Value(spawnKey{}).(spawnRef)
	if hasSpawn && sp.call == callID && r.runSession(runID) != sp.child {
		p, err := r.spawnParent(ctx, sp.parent)
		if err != nil {
			return nil, childKey{}, "", err
		}
		return p, childKey{spawn: sp.spawnID, id: sp.child}, sp.child, nil
	}
	parent, inRun := r.runs[runID]
	if !inRun {
		parent = r.root
		if id, ok := r.ended[runID]; ok {
			p, err := r.writerByID(ctx, id)
			if err != nil {
				return nil, childKey{}, "", err
			}
			if p != nil {
				parent = p
			}
		}
	}
	if hasSpawn && sp.call == callID {
		// Under the spawned child's own run: a child of it the host
		// started, which no link would otherwise name.
		return parent, childKey{fresh: true}, "", nil
	}
	if callID == "" {
		return parent, childKey{}, "", nil
	}
	id := r.callChild(parent.id, callID)
	return parent, childKey{call: callID, id: id}, id, nil
}

// callChild returns the session of the child of the call callID that
// the session parent holds: the attempt [Recorder.ForkCall] made last
// for it or [Recorder.ChildRecord] read from its link, and otherwise
// the call's own, agentsession.SubsessionID, which is every call's
// whose child is no fork. The caller holds r.mu.
func (r *Recorder) callChild(parent, callID string) string {
	if id := r.attempts[[2]string{parent, callID}]; id != "" {
		return id
	}
	return agentsession.SubsessionID(parent, callID)
}

// setCallChild records id as the session of the child of the call
// callID of the session parent, for [Recorder.callChild]. The caller
// holds r.mu.
func (r *Recorder) setCallChild(parent, callID, id string) {
	if id == agentsession.SubsessionID(parent, callID) {
		delete(r.attempts, [2]string{parent, callID})
		return
	}
	if r.attempts == nil {
		r.attempts = map[[2]string]string{}
	}
	r.attempts[[2]string{parent, callID}] = id
}

// runSession returns the session the run runID is written to, or was
// until it ended, and "" for a run the recorder does not know. The
// caller holds r.mu.
func (r *Recorder) runSession(runID string) string {
	if w, ok := r.runs[runID]; ok {
		return w.id
	}
	return r.ended[runID]
}

// spawnParent returns a writer of the session id that holds a spawn's
// link: one the recorder writes, or else the session reopened at its
// leaf, for a spawn a recorder made before this one resumed the tree.
// The caller holds r.mu.
func (r *Recorder) spawnParent(ctx context.Context, id string) (*writer, error) {
	w, err := r.writerByID(ctx, id)
	if err != nil || w != nil {
		return w, err
	}
	r.addChild(id)
	w, err = r.reopenID(ctx, id)
	if err == nil && w == nil {
		err = fmt.Errorf("session: the session %s holding a spawn's link is not written here", id)
	}
	return w, err
}

// SessionID returns the ID of the session being written.
func (r *Recorder) SessionID() string { return r.root.id }

// Store returns the store the recorder writes to.
func (r *Recorder) Store() agentsession.Store { return r.store }

// Attach subscribes the recorder to a and returns the unsubscribe
// function. The recorder takes the agent's configuration at every
// run_start from then on, so a change through Agent.SetConfig reaches
// the record as a config delta and as the filter in force.
//
// A recorder reopened on a session whose omit setting records a
// quarantine, an output sent as agentturn.QuarantinedOutput or an item
// left out, quarantines in a what a's transcript holds of it as a
// attaches (Agent.Quarantine), so an agent seeded with the
// conversation whole, from a store kept beside the record as
// front/a2a's is, leaves out what the record says it left out rather
// than sending it again. An agent seeded from the record, with
// [AgentOptions] or [Transcript], holds the context as omit shaped it
// and has nothing to quarantine (#281). In the record of an agent front/a2a
// served, what a's transcript holds of its caller's messages is named to a the
// same way (agentturn.Agent.SetPersonMessages), so its folds keep them after a
// restart.
//
// Subscribers are called in registration order and the recorder writes
// a call's dispatch when tool_dispatch reaches it, durably, before the
// tool runs. A subscriber that may refuse a dispatch, a policy that
// vetoes a call at hand-off, is therefore subscribed before the
// recorder: one subscribed after it refuses a call whose dispatch is
// already on the record, and the record reads that call as possibly
// run although the loop never handed it over.
func (r *Recorder) Attach(a *agentturn.Agent) (unsubscribe func()) {
	t := a.State().Transcript
	r.mu.Lock()
	r.agent = a
	cfg := a.Config()
	r.root.cfg = &cfg
	quarantined := r.root.quarantinedIn(t)
	callers := r.root.callersIn(t)
	r.mu.Unlock()
	// What the record says is quarantined stays so: an agent seeded
	// with the whole conversation, from a store beside the record,
	// would otherwise send it again (#281).
	_ = a.Quarantine(quarantined...)
	// And whom it works for, in the record of a served agent.
	_ = a.SetPersonMessages(callers)
	unsub := a.Subscribe(r.Handle)
	return func() {
		unsub()
		r.mu.Lock()
		if r.agent == a {
			r.agent = nil
		}
		r.mu.Unlock()
	}
}

// filter returns the filter in force for the writer's session: the
// configuration's when it has one, the recorder's otherwise.
func (w *writer) filter() func(agentturn.Transcript) agentturn.Transcript {
	if w.cfg != nil && w.cfg.Filter != nil {
		return w.cfg.Filter
	}
	return w.rec.filter
}

// Handle records one event of the agent's run. It is the subscriber
// function; use it directly with the low-level loop:
//
//	for ev := range agentturn.Run(ctx, t, prompts, cfg) {
//		if err := rec.Handle(ctx, ev); err != nil { ... }
//	}
func (r *Recorder) Handle(ctx context.Context, ev agentturn.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := ev.(*agentturn.RunStart); ok {
		if r.rootRun != "" {
			delete(r.runs, r.rootRun)
		}
		r.rootRun = e.RunID
		r.runs[e.RunID] = r.root
		if r.agent != nil {
			cfg := r.agent.Config()
			r.root.cfg = &cfg
		}
	}
	return r.root.handle(ctx, ev)
}

// Observe records one event of a child run made through tools/agent;
// register it with agent.WithObserver. On the child's run_start it
// creates the child's session, with parent_session naming the session
// of the run that called the tool, the run ID on the context, or this
// recorder's session when the tool ran outside a loop it records, and
// an ID derived from the parent's and the call's when the call is on
// the context, as tools/agent puts it; writes the link from the parent
// at once, since the call has been dispatched; and writes the child's
// configuration, which tools/agent puts on the context, as its first
// entry. Every later event of the run is written to that session as
// [Recorder.Handle] writes the agent's. A run prompted with the context
// [Recorder.StartChild] returned is the host's child instead: its
// session is the one the spawn's link names, under the session that
// wrote the link, and no link is written at its start.
func (r *Recorder) Observe(ctx context.Context, ev agentturn.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.children {
		return
	}
	// An observer cannot fail the child run, so a store failure ends
	// the record of that child where it is: later events find no writer
	// and the parent's tool_end falls back to the items.
	if e, ok := ev.(*agentturn.QuarantineAdded); ok {
		// An idle child quarantined: its session, which no run of it is
		// being written to, records it at its leaf.
		if _, _, id, err := r.observedChild(ctx); err == nil && id != "" {
			_ = r.recordChildQuarantine(ctx, id, e.Quarantined)
		}
		return
	}
	if e, ok := ev.(*agentturn.Queued); ok && e.RunID == "" {
		// An idle child reports an input before the run that takes it
		// starts, so its session is not known yet.
		_, key, id, err := r.observedChild(ctx)
		if err != nil {
			return
		}
		if r.heldQueued == nil {
			r.heldQueued = map[childKey][]*heldReport{}
		}
		h := &heldReport{q: e}
		if in := r.takeHandedBack(id, e.Item); in != nil {
			// An input ChildRecord handed back: the child's session
			// owes it under its entry, which the run takes it from.
			h.session, h.entry, h.written = id, in.entry, in
		} else if id != "" && r.childIDs[id] {
			// The child's session continues at its leaf: the input is
			// owed there from now, after the run that ended.
			if w, err := r.reopenID(ctx, id); err == nil && w != nil && w.queued(ctx, e) == nil && len(w.inbox) > 0 {
				h.written = w.inbox[len(w.inbox)-1]
				h.session, h.entry = id, h.written.entry
			}
		}
		r.heldQueued[key] = append(r.heldQueued[key], h)
		return
	}
	if e, ok := ev.(*agentturn.RunStart); ok {
		parent, key, _, err := r.observedChild(ctx)
		if err != nil {
			return
		}
		by := key
		if key.fresh {
			// The link, with a spawn ID of the recorder's, is written
			// before the child's header, as StartChild writes one; a
			// link is no part of the context, so the parent's request
			// hashes stand.
			var err error
			// A drawn ID the session carries already is drawn once
			// more, rather than leave the run unrecorded.
			for range 2 {
				spawnID := r.newSpawnID()
				by = childKey{spawn: spawnID, id: agentsession.SpawnedSessionID(parent.id, spawnID)}
				if _, err = parent.append(context.WithoutCancel(ctx), agentsession.NewSpawnLink(by.id, spawnID)); !errors.Is(err, agentsession.ErrSpawnIDRepeated) {
					break
				}
			}
			if err != nil {
				return
			}
		}
		cfg, hasCfg := agent.ConfigFromContext(ctx)
		w, err := r.newChild(ctx, parent, by, true, cfg.Name)
		if err != nil {
			return
		}
		if hasCfg {
			w.cfg = &cfg
		}
		w.spawned = by.spawn != ""
		r.runs[e.RunID] = w
		if key.call != "" {
			// The link is written at dispatch, which is now: the call
			// is running. A spawn's was written by StartChild.
			_ = parent.link(ctx, w.id, key.call)
		}
		held := r.heldQueued[key]
		delete(r.heldQueued, key)
		// What was handed back and not reported is not the run's: its
		// end closes the entry, as it closes any owed input nobody took.
		delete(r.handedBack, w.id)
		retry := agent.RetryFromContext(ctx)
		for _, h := range held {
			if h.entry != "" && h.session == w.id && !retry {
				// Written when it was reported, at the leaf this run
				// continues from: the run takes it up.
				w.inbox = append(w.inbox, h.inbox())
				continue
			}
			if err := w.handle(ctx, h.q); err != nil {
				r.release(e.RunID, w)
				return
			}
		}
	}
	w, ok := r.runs[runID(ev)]
	if !ok {
		return
	}
	if err := w.handle(ctx, ev); err != nil {
		r.release(runID(ev), w)
		return
	}
	if _, end := ev.(*agentturn.RunEnd); end && (w.detached || w.spawned) {
		r.release(runID(ev), w)
	}
}

// release drops the writer of the child run runID and remembers which
// session the run was written to, for [Recorder.SessionOf] and for a
// record made with the run's context after its end.
func (r *Recorder) release(runID string, w *writer) {
	delete(r.runs, runID)
	r.ended[runID] = w.id
	// Joined with what earlier runs left, never in its place: a run on
	// a root of its own, or seeded from the store, names none of an
	// earlier run's items as that run's agent holds them, and the agent
	// a spawn is seeded from may still hold them.
	if set := unionQuarantine(r.quarantined[w.id], w.quarantineSet()); set != nil {
		if r.quarantined == nil {
			r.quarantined = map[string]*agentturn.QuarantineSet{}
		}
		r.quarantined[w.id] = set
	}
}

// Fold records a fold of the compact transform; register it with
// compact.WithOnFold, beside what [Recorder.CompactOptions] gives for
// a recorder seeded from a path:
//
//	c := compact.NewLocal(model, append(rec.CompactOptions(), compact.WithOnFold(rec.Fold))...)
//
// A fold that was applied becomes a compaction
// entry naming the entry of the first kept item as first_kept, with
// the summary, the request that wrote it, the settings in force, the token
// estimate, the usage and the fold's own call under [FoldMember]; a fold that failed
// becomes a custom entry in [FailedFoldNS]. The run ID on the context
// says which session the fold belongs to, so a child's transform
// reports into the child's session; without one, the fold is the
// agent's. An error fails the transform, and so the turn.
func (r *Recorder) Fold(ctx context.Context, f compact.Fold) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.root
	if cw, ok := r.runs[agentturn.RunIDFromContext(ctx)]; ok {
		w = cw
	}
	// The fold may have been cut off by an abort; the record of it is
	// written regardless.
	return w.fold(context.WithoutCancel(ctx), f)
}

// newChild creates a session under parent and returns its writer. The
// header names the parent's session, the call and the parent's working
// directory, which is the child's too: it runs in the same process and
// the same directory, and a store that buckets sessions by directory
// would otherwise file every child under none. With a call ID the
// session's ID is derived from the parent's and the call's, and with a
// spawn from the parent's and the spawn ID, so a reader can compute it
// from the parent's link alone.
//
// A second run under the same call goes where its context says. One
// marked with agent.ContextWithRetry starts a new root in the existing
// session, the leaf reset as for a fresh child: tools/agent marks
// every run its Execute starts, since each builds a fresh agent whose
// request is the new input alone, which holds nothing of the path the
// leaf rebuilds, so a cut-off call run again rebuilds every response
// and the first attempt's open call is not at the leaf (#87). One not
// marked, a host prompting again the agent it kept through
// agent.WithSpawn, continues the session from its leaf: a subagent
// that is messaged again answers from its own context, so its run
// belongs after the one before it, with the hashes that follow from
// that.
//
// live says the child is written from its events, so the header
// promises the record entries; a child replayed from its items
// promises nothing. name is the configuration the child ran under: a
// session created for it is named so, by an info entry before anything
// else, and one reopened keeps whatever name it has, so a name a
// person set later stands.
func (r *Recorder) newChild(ctx context.Context, parent *writer, by childKey, live bool, name string) (*writer, error) {
	h := agentsession.Header{ParentSession: parent.id, Harness: r.harness, SpawnedBy: by.call, CWD: parent.cwd, Media: parent.media}
	if live {
		// Written from its events, the child's queued reports among
		// them, as the root is.
		h.Records = append(append([]string(nil), agentsession.AllRecords...), agentsession.TypeQueued, agentsession.TypeResult)
	}
	switch {
	case by.spawn != "":
		h.SpawnedBy = by.spawn
		h.ID = by.id
		if h.ID == "" {
			h.ID = agentsession.SpawnedSessionID(parent.id, by.spawn)
		}
	case by.call != "":
		// The call's own session, or the attempt's the key names.
		h.ID = by.id
		if h.ID == "" {
			h.ID = agentsession.SubsessionID(parent.id, by.call)
		}
	}
	if r.closed {
		return nil, fmt.Errorf("session: create child session: %w", ErrRecorderClosed)
	}
	s, err := r.store.Create(ctx, h)
	if errors.Is(err, agentsession.ErrSessionExists) {
		if s, err = r.store.Open(ctx, h.ID); err == nil {
			r.addChild(s.ID())
			w := newWriter(r, s.ID())
			// A reopened child keeps the media form it was created
			// with, which its own children take.
			w.cwd, w.media = parent.cwd, s.Header().Media
			w.parent, w.parentID = parent, parent.id
			if agent.RetryFromContext(ctx) {
				s.ResetLeaf()
				return w, nil
			}
			if err := w.seed(ctx, s, false); err != nil {
				return nil, err
			}
			if name != "" && s.Header().Base != "" && !named(OwnPath(s)) {
				// A forked child's session was made before its first
				// run, which names it as a child made here is named.
				if _, err := w.append(ctx, &agentsession.InfoEntry{Name: name}); err != nil {
					return nil, err
				}
			}
			return w, nil
		}
		// The store cannot reopen it; a fresh session still records
		// the run, under a minted ID.
		h.ID = ""
		s, err = r.store.Create(ctx, h)
	}
	if err != nil {
		return nil, fmt.Errorf("session: create child session: %w", err)
	}
	r.addChild(s.ID())
	w := newWriter(r, s.ID())
	w.cwd, w.media = parent.cwd, parent.media
	w.parent, w.parentID = parent, parent.id
	if name != "" {
		if _, err := w.append(ctx, &agentsession.InfoEntry{Name: name}); err != nil {
			return nil, err
		}
	}
	return w, nil
}

// named reports whether path holds an info entry that names its session.
func named(path []agentsession.Entry) bool {
	for _, e := range path {
		if info, ok := e.(*agentsession.InfoEntry); ok && info.Name != "" {
			return true
		}
	}
	return false
}

// addChild notes id as a child session the recorder writes.
func (r *Recorder) addChild(id string) {
	if r.childIDs == nil {
		r.childIDs = map[string]bool{}
	}
	r.childIDs[id] = true
}

// runID returns the run an event belongs to.
func runID(ev agentturn.Event) string {
	switch e := ev.(type) {
	case *agentturn.RunStart:
		return e.RunID
	case *agentturn.TurnStart:
		return e.RunID
	case *agentturn.ModelRetry:
		return e.RunID
	case *agentturn.ModelBlocked:
		return e.RunID
	case *agentturn.ItemStart:
		return e.RunID
	case *agentturn.ItemUpdate:
		return e.RunID
	case *agentturn.ItemEnd:
		return e.RunID
	case *agentturn.ResponseEnd:
		return e.RunID
	case *agentturn.ToolStart:
		return e.RunID
	case *agentturn.ToolDispatch:
		return e.RunID
	case *agentturn.ToolUpdate:
		return e.RunID
	case *agentturn.ToolEnd:
		return e.RunID
	case *agentturn.TurnEnd:
		return e.RunID
	case *agentturn.RunEnd:
		return e.RunID
	case *agentturn.Queued:
		return e.RunID
	case *agentturn.NotesHeld:
		return e.RunID
	}
	return ""
}

// Canonical returns the request in the form the session format hashes:
// the request as sent minus the members that describe the one call's
// transport rather than what the model received. Streaming flags and
// background are cleared, previous_response_id is dropped and store is
// false, which is what Settings.Request rebuilds from a stored path.
// The offers and the presentations members ([openresponses.MemberOffers],
// [openresponses.MemberPresentations]) are dropped too: they say what an
// adapter may send in the place of items, not what the model was given,
// which is the input, so a request hashes the same with and without
// them and a config entry never records them.
func Canonical(req openresponses.Request) openresponses.Request {
	store := false
	out := withoutPresentation(req)
	out.Stream = false
	out.StreamOptions = nil
	out.Background = false
	out.PreviousResponseID = ""
	out.Store = &store
	return out
}

// handle writes the entry for one event of the writer's run. Any
// settle held since turn_start is written first, so an annotation made
// during turn_start precedes it.
func (w *writer) handle(ctx context.Context, ev agentturn.Event) error {
	switch ev.(type) {
	case *agentturn.RunStart, *agentturn.ModelBlocked, *agentturn.ItemEnd, *agentturn.ResponseEnd,
		*agentturn.ToolStart, *agentturn.ToolDispatch, *agentturn.ToolEnd, *agentturn.RunEnd:
		// The events that write an entry flush the settle held for the
		// call in flight, so the settings are on the path before what
		// they describe. The others, item_start and item_update among
		// them, write nothing and leave it held: an attempt that
		// streamed and then failed is replaced by the settle of the
		// attempt that follows it, so a turn that answered once
		// records one config.
		if err := w.flush(ctx); err != nil {
			return err
		}
	}
	if w.inFlight {
		// The stream names its response on every item event, an item
		// the attempt held and never committed included, so a call cut
		// off before its response entry is written naming the response
		// it was cut out of: the interrupted turn of a reasoning
		// model, which opens its reasoning item before anything else.
		if id := streamedResponseID(ev); id != "" {
			w.inFlightID = id
			if _, err := w.name(ctx, id); err != nil {
				return err
			}
		}
	}
	switch e := ev.(type) {
	case *agentturn.RunStart:
		return w.runStart(ctx, e)
	case *agentturn.TurnStart:
		return w.turnStart(ctx, e)
	case *agentturn.ModelRetry:
		return w.retry(ctx, e)
	case *agentturn.ModelBlocked:
		return w.blocked(ctx, e)
	case *agentturn.ItemEnd:
		trigger := e.Trigger
		if e.Provenance != nil && !e.Provenance.Source.IsZero() {
			// What sent the item stands over the run's trigger.
			trigger = e.Provenance.Source
		}
		source, err := sessionTrigger(trigger)
		if err != nil {
			return err
		}
		source = inputTrigger(source, e.Provenance, e.Copied, e.Hidden)
		if w.inFlight && e.ResponseID == "" && !e.Hidden && !e.Copied && e.Provenance == nil && source == nil {
			// The loop appends nothing of its own while a model call
			// is in flight, so this is the model's, from a stream that
			// has not named its response yet: it is written once it
			// has.
			w.unnamed = append(w.unnamed, unnamedItem{item: e.Item, modelCallID: e.ModelCallID})
			return nil
		}
		var from *copySource
		if e.Copied && e.ResponseID == "" {
			// A queued copy is written as its queued entry resolved it.
			from = w.heldCopy(e.Item)
		}
		if e.Copied && from == nil {
			if from, err = w.copiedFrom(ctx, e.Item); err != nil {
				return err
			}
		}
		return w.itemFrom(ctx, e.Item, e.ResponseID, e.Hidden, source, e.ModelCallID, from, e.Provenance)
	case *agentturn.ResponseEnd:
		return w.response(ctx, e)
	case *agentturn.ToolStart:
		return w.toolStart(ctx, e)
	case *agentturn.ToolDispatch:
		return w.toolDispatch(ctx, e)
	case *agentturn.RunEnd:
		return w.runEnd(ctx, e)
	case *agentturn.ToolEnd:
		return w.toolEnd(ctx, e)
	case *agentturn.Queued:
		return w.queued(ctx, e)
	case *agentturn.NotesHeld:
		// While items wait for their response to be named, a note about
		// a call among them would go on record before the call: the run
		// end writes it.
		if len(w.unnamed) > 0 {
			return nil
		}
		return w.holdNotes(ctx, e.Notes)
	case *agentturn.QuarantineAdded:
		return w.recordQuarantine(ctx, e.Quarantined)
	case *agentturn.QueueDropped:
		return w.dropQueued(ctx, e.Items, true)
	}
	return nil
}

// queued writes the queued entry for an input the agent accepted,
// before anything appends it, unless the path already holds it: an
// input Requeue handed back.
func (w *writer) queued(ctx context.Context, e *agentturn.Queued) error {
	if e.Item == nil {
		return nil
	}
	// A delivery under way had already taken the event of an input
	// dropped since: it arrives after the drop was written, and before
	// the drop's own report. An event the drop withdrew never arrives,
	// and nothing here tells the two apart: should the very same item be
	// queued again, not through the recorder, and its event come before
	// the drop's report, that event is taken for the dropped one and the
	// input has no queued entry until a run appends it.
	for _, in := range w.dropsAhead {
		if in.awaiting && in.item == e.Item {
			in.awaiting = false
			return nil
		}
	}
	for _, in := range w.inbox {
		if in.awaiting && in.item == e.Item {
			in.awaiting = false
			return nil
		}
	}
	mode := agentsession.ModeFollowUp
	if e.Mode == agentturn.QueueSteer {
		mode = agentsession.ModeSteer
	}
	trigger, err := queuedTrigger(e)
	if err != nil {
		return err
	}
	in := &inboxItem{item: e.Item, mode: mode, held: true, trigger: trigger, deliver: e.Input == agentturn.InputDeliver, hidden: e.Hidden, prov: e.Provenance, copied: e.Copied}
	if err := w.resolveCopy(ctx, in); err != nil {
		return err
	}
	w.inbox = append(w.inbox, in)
	return w.requeue(ctx)
}

// drained removes item from the inbox and returns the input it was,
// the first accepted when it was queued more than once, or nil when
// the agent did not accept it through a queue.
func (w *writer) drained(item openresponses.Item) *inboxItem {
	for i, in := range w.inbox {
		if in.held && in.item == item {
			w.inbox = append(w.inbox[:i:i], w.inbox[i+1:]...)
			return in
		}
	}
	return nil
}

// toolEnd writes what a call's result carries for the record: a child
// run's link, and the tool's own side data when its Details value is
// an agenttool.Recordable, as a custom entry in the namespace the value
// names, or the link a callee or cancel record is, between the call's
// dispatch and its output.
func (w *writer) toolEnd(ctx context.Context, e *agentturn.ToolEnd) error {
	if c := w.calls[e.CallID]; c != nil && e.Parent == "" && !e.Deferred && !c.dispatched && !c.rejected {
		c.settledRun = w.run
	}
	if c := w.calls[e.CallID]; c != nil && e.Parent == "" && e.Withdrawn && c.dispatched && c.dispatchRun == w.run && !c.lastWithdrawn {
		// The dispatch is on the path, and the tool never ran: withdraw
		// it, so the call reads as it was before the dispatch, never
		// started when it has no other, rather than as one that may
		// have run.
		reason := errText(e.Err)
		if reason == "" {
			reason = "dispatch withdrawn"
		}
		if _, err := w.append(ctx, agentsession.NewWithdrawal(e.CallID, c.entry, "", reason)); err != nil {
			return err
		}
		c.withdraw()
	}
	if e.Parent == "" {
		delete(w.unsettled, e.CallID)
	}
	if c := w.calls[e.CallID]; c != nil && e.Parent == "" {
		// The tool reported failure, after a hand-off of this run that
		// stood: a block and the loop's own refusals are rejects.
		ran := !e.Blocked && !e.Deferred && !e.Withdrawn && !e.Cut && c.dispatched && c.dispatchRun == w.run
		c.failed = ran && (e.Err != nil || e.Result.IsError)
		if ran && len(w.unsettled) > 0 {
			// The batch appends the outputs once every call has
			// settled, and others still run: what the tool returned is
			// durable before this event returns, so a process that
			// dies before the batch is in does not run it again.
			result := &openresponses.FunctionCallOutput{CallID: e.CallID, Output: e.Result.Output}
			if e.Task != "" {
				// The output that follows is the call's interim one, and
				// holds the result's item member for member.
				agentsession.MarkInterim(result, e.Task)
			}
			if e.Result.IsError {
				// Marked as the loop marks the output it appends, so the
				// two are the same item.
				agentsession.MarkError(result)
			}
			out, err := w.sidecar(ctx, result)
			if err != nil {
				return err
			}
			r := agentsession.NewResult(e.CallID, c.entry, out.(*openresponses.FunctionCallOutput))
			r.Failed = c.failed
			// The output's entry carries the trust its tool's flow
			// gives it, and agentsession RFC 0001 has the result carry
			// the same (#321).
			r.Trust = sessionTrust(e.Trust)
			if _, err := w.append(ctx, r); err != nil {
				return err
			}
			c.result = r
		}
	}
	if e.Parent != "" && e.Replayed {
		// Its record is on the path already, its details among it.
		return nil
	}
	if e.Parent != "" {
		var details *NestedDetails
		if r, err := agenttool.RecordOf(e.Result.Details); err == nil && r != nil {
			details = &NestedDetails{NS: r.NS, Data: r.Data}
		}
		reason := ""
		if e.Blocked {
			reason = e.Reason
		}
		if err := w.nested(ctx, NestedCall{
			Phase:     agentsession.RunEnd,
			CallID:    e.CallID,
			Parent:    e.Parent,
			Name:      e.Name,
			Output:    e.Result.Output.Text,
			Parts:     e.Result.Output.Parts,
			Error:     errText(e.Err),
			Cut:       e.Cut,
			Withdrawn: e.Withdrawn,
			Terminate: e.Result.Terminate,
			Blocked:   e.Blocked,
			Reason:    reason,
			Details:   details,
		}, e.Parent); err != nil {
			return err
		}
	}
	if info, ok := e.Result.Details.(agent.ChildInfo); ok && w.rec.children {
		return w.child(ctx, e.CallID, info)
	}
	rec, err := agenttool.RecordOf(e.Result.Details)
	if err != nil {
		return fmt.Errorf("session: call %s: %w", e.CallID, err)
	}
	if rec == nil {
		return nil
	}
	// A nested call has no function call on the path; its record is
	// the work of the call that made it.
	owner := e.CallID
	if e.Parent != "" {
		owner = e.Parent
	}
	callID := w.heldCall(owner)
	_, said, err := w.record(ctx, rec.NS, rec.Data, callID, e.Parent == "")
	w.converge(callID, said)
	return err
}

// heldCall returns callID when the session holds its function call,
// the nearest call up its chain that the session holds for a nested
// call, and "" otherwise.
func (w *writer) heldCall(callID string) string {
	for range len(w.parents) + 1 {
		if _, ok := w.calls[callID]; ok {
			return callID
		}
		parent, ok := w.parents[callID]
		if !ok {
			return ""
		}
		callID = parent
	}
	return ""
}

// nested writes one custom entry for a call a tool made through
// agentturn.Invoke, with call_id naming the call whose tool made it.
func (w *writer) nested(ctx context.Context, n NestedCall, parent string) error {
	raw, err := json.Marshal(n)
	if err != nil {
		return fmt.Errorf("session: encode nested call %s: %w", n.CallID, err)
	}
	_, err = w.append(ctx, &agentsession.CustomEntry{NS: NestedCallNS, Data: raw, CallID: w.heldCall(parent)})
	return err
}

// decisionReason is a decision's reason, or "" when there is none.
func decisionReason(d *agentturn.ToolDecision) string {
	if d == nil {
		return ""
	}
	return d.Reason
}

// decisionBy is who a decision names, or "" when there is none.
func decisionBy(d *agentturn.ToolDecision) string {
	if d == nil {
		return ""
	}
	return d.By
}

// runStart opens the run on the record: the run entry, the env when
// the host supplies one and it changed, and the initial config from
// the agent's configuration when the writer has one and nothing has
// been written yet.
func (w *writer) runStart(ctx context.Context, e *agentturn.RunStart) error {
	// The caller's facts about the firing go in members of the trigger
	// the format does not define, where it says they go, and are
	// checked before anything of the run is taken in.
	trigger, err := sessionTrigger(e.Trigger)
	if err != nil {
		return err
	}
	w.run = e.RunID
	w.unsettled = nil
	w.open = nil
	w.responses = 0
	w.lastCalls = false
	w.answeredCall = false
	w.withheld = false
	w.incomplete = ""
	start := agentsession.NewRunStart(e.RunID, string(e.Source), e.Trigger.String())
	start.Trigger = trigger
	// The comparison below does not ask a tool provider, which may cost
	// a round trip or list its tools in another order each time; what
	// it offers reaches the path at turn_start.
	var probeReq openresponses.Request
	var base string
	if w.cfg != nil {
		probe := *w.cfg
		if probe.ToolProvider != nil {
			probe.ToolProvider, probe.Tools = nil, nil
		}
		probeReq = Canonical(probe.BaseRequest(ctx))
		var err error
		if base, err = RequestHash(probeReq); err != nil {
			return fmt.Errorf("session: base request: %w", err)
		}
		raw, err := json.Marshal(base)
		if err != nil {
			return fmt.Errorf("session: encode base request hash: %w", err)
		}
		start.Unknown = map[string]json.RawMessage{ConfigBaseMember: raw}
	}
	if _, err := w.append(ctx, start); err != nil {
		return err
	}
	switch {
	case w.rec.env == nil:
	case w == w.rec.root:
		if err := w.writeEnv(ctx); err != nil {
			return err
		}
	case w.env == nil:
		if err := w.inheritEnv(ctx); err != nil {
			return err
		}
	}
	if w.cfg == nil {
		return nil
	}
	// The configuration is settled before any item of the run when
	// nothing has been written, and when it changed since the last run
	// this writer saw, so the items a new configuration's BeforeTurn
	// appends are filed under it. A configuration that did not change
	// is left to turn_start, which settles the request as sent: a hook
	// that edits the request every turn would otherwise be undone here
	// and redone there on every run. A writer seeded from a path, by
	// Resume, Start on a based header, Rebase, Continue or a child
	// session reopened under the same call, compares with the base the
	// path's last run start recorded, as it would with its own. A path
	// that recorded none, written before the member was or by a
	// recorder that did not know its configuration, is compared by its
	// settings at the leaf instead.
	prev := w.base
	w.base = base
	switch {
	case !w.wroteConfig:
	case prev != "" && prev != base:
	case prev == "" && w.differs(ctx, probeReq, w.cfg.ToolProvider == nil):
	default:
		return nil
	}
	req := Canonical(w.cfg.BaseRequest(ctx))
	return w.settle(ctx, req, w.omitFor(req.Model))
}

// lastConfigBase returns the [ConfigBaseMember] of the last run start
// on path, or "" when that start carries none.
func lastConfigBase(path []agentsession.Entry) string {
	for i := len(path) - 1; i >= 0; i-- {
		run, ok := path[i].(*agentsession.RunEntry)
		if !ok || !run.IsStart() {
			continue
		}
		var base string
		if raw, ok := run.Unknown[ConfigBaseMember]; ok {
			_ = json.Unmarshal(raw, &base)
		}
		return base
	}
	return ""
}

// differs reports whether req's settings differ from those in force
// on the path, the instructions compared as the string and the tools
// only when tools is set. Instructions composed of parts on the path
// are not compared with a base the host's parts do not compose: those
// parts are rendered into the request by a hook, so the base is not
// what they stand for, and settling it would replace them with a
// string that was never sent. A request the format cannot hold is
// left to turn_start, which settles the one sent.
func (w *writer) differs(ctx context.Context, req openresponses.Request, tools bool) bool {
	full, err := agentsession.ConfigFromRequest(req)
	if err != nil {
		return false
	}
	next, have := agentsession.Settings{}.Apply(full), w.settings
	have.InstructionsParts, have.InstructionsOmitted, have.Omit = nil, nil, agentsession.Omit{}
	if len(w.settings.InstructionsParts) > 0 {
		if parts, _ := w.instructionParts(ctx, req); len(parts) == 0 {
			next.Instructions, have.Instructions = "", ""
		}
	}
	if !tools {
		next.Tools, have.Tools = nil, nil
	}
	return !equalJSON(have, next)
}

// inheritEnv writes, in a child's session that holds no env entry, the
// env in force for it, so the child's file names the workspace it
// starts in: a move it makes is then a later env entry to every
// reader, and [Recorder.Env] compares with the child's own entry
// rather than its parent's, which may move on. The host's function is
// asked first, with the child's context, since a child given a sandbox
// of its own never ran where its parent is: what it returns is the
// child's first entry, with nothing to compare against. When it
// returns nil, the child is where its parent is, and a copy of the env
// in force in the parent's session at this moment is written instead.
func (w *writer) inheritEnv(ctx context.Context) error {
	env, err := w.rec.env(ctx)
	if err != nil {
		return fmt.Errorf("session: env: %w", err)
	}
	if env != nil {
		if _, err := w.append(ctx, env); err != nil {
			return err
		}
		w.env = env
		return nil
	}
	have, err := w.rec.envInForce(ctx, w)
	if err != nil || have == nil {
		return err
	}
	data, err := agentsession.MarshalEntry(have)
	if err != nil {
		return fmt.Errorf("session: encode env: %w", err)
	}
	e, err := agentsession.UnmarshalEntry(data)
	if err != nil {
		return fmt.Errorf("session: decode env: %w", err)
	}
	env, ok := e.(*agentsession.EnvEntry)
	if !ok {
		return fmt.Errorf("session: env decodes as %s", e.EntryType())
	}
	env.EntryBase = agentsession.EntryBase{Unknown: env.Unknown}
	// The copy is the child's own, appended natively, and the parent's
	// may be a redacted session's entry: a redacted member the reset
	// above leaves, one held in Unknown, goes too.
	if err := agentsession.ClearRedacted(env); err != nil {
		return fmt.Errorf("session: copy env: %w", err)
	}
	if _, err := w.append(ctx, env); err != nil {
		return err
	}
	w.env = env
	return nil
}

// writeEnv asks the host for the environment and writes it when it
// differs from the last one written.
func (w *writer) writeEnv(ctx context.Context) error {
	return w.writeEnvOver(ctx, w.env)
}

// writeEnvOver asks the host for the environment and writes it when it
// differs from have, the env in force.
func (w *writer) writeEnvOver(ctx context.Context, have *agentsession.EnvEntry) error {
	env, err := w.rec.env(ctx)
	if err != nil {
		return fmt.Errorf("session: env: %w", err)
	}
	if env == nil {
		return nil
	}
	if have != nil && bytes.Equal(envBody(env), envBody(have)) && agentsession.SameWorkspace(env.Workspace, have.Workspace) {
		return nil
	}
	if _, err := w.append(ctx, env); err != nil {
		return err
	}
	w.env = env
	return nil
}

// envBody encodes an env entry without its envelope or its workspace,
// so one read from the path compares equal to a fresh one with the
// same content; the workspace is compared by the format's rule, which
// reads its members in canonical form, so one written with its keys in
// another order is the same workspace. The members the library does
// not define are kept: a container restart a host names in one of them
// is a change of environment.
func envBody(env *agentsession.EnvEntry) []byte {
	body := *env
	body.EntryBase = agentsession.EntryBase{Unknown: env.Unknown}
	body.Workspace = nil
	data, err := agentsession.MarshalEntry(&body)
	if err != nil {
		return nil
	}
	return data
}

// turnStart holds the settle for the request and takes the hash the
// response will carry, when the recorder can stand behind it.
func (w *writer) turnStart(ctx context.Context, e *agentturn.TurnStart) error {
	if err := w.flush(ctx); err != nil {
		return err
	}
	req := Canonical(e.Request)
	res, err := w.hashedOnce(req)
	if err != nil {
		return err
	}
	hash, omit, unhashed := res.hash, res.omit, res.unhashed
	if unhashed != nil {
		omit = w.quarantineOver(omit, e.Quarantined, req.Model)
	}
	w.sentIDs, w.sentItems = res.ids, req.Input
	w.settleReq, w.settleOmit = &req, omit
	if w.attempt, err = settingsJSON(req); err != nil {
		return err
	}
	w.attemptInput = req.Input
	w.attemptModel, w.retries = req.Model, 0
	w.inFlight = true
	w.pending, w.unhashed = hash, unhashed
	w.started = w.rec.now()
	w.inFlightID = ""
	return nil
}

// settingsJSON is req encoded without its input.
func settingsJSON(req openresponses.Request) ([]byte, error) {
	req.Input = nil
	data, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("session: encode request: %w", err)
	}
	return data, nil
}

// sameItems reports whether a and b hold the same items: the very items,
// or ones that encode alike.
func sameItems(a, b openresponses.Items) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] && !equalJSON(a[i], b[i]) {
			return false
		}
	}
	return true
}

// attempts is the attempts member of the response entry of the call in
// flight: the calls it took, itself included, or zero for one, which
// the format reads as one. The loop reports a retry before its backoff
// and nothing more until the next attempt streams, so an abort during
// the backoff counts the attempt that was due.
func (w *writer) attempts() int {
	if w.retries == 0 {
		return 0
	}
	return w.retries + 1
}

// retry takes the settings and the hash of the request the next
// attempt will send, in place of the ones the attempt that failed was
// built with: a fallback that moved the turn to another model is a
// config delta on the path, so the settings in force name the model
// that answered.
func (w *writer) retry(ctx context.Context, e *agentturn.ModelRetry) error {
	req := Canonical(e.Request)
	res, err := w.hashedOnce(req)
	if err != nil {
		return err
	}
	hash, omit, unhashed := res.hash, res.omit, res.unhashed
	if unhashed != nil {
		omit = w.quarantineOver(omit, e.Quarantined, req.Model)
	}
	w.sentIDs, w.sentItems = res.ids, req.Input
	next, err := settingsJSON(req)
	if err != nil {
		return err
	}
	rec := ModelRetry{Attempt: e.Attempt, Error: errText(e.Err), DelayMS: e.Delay.Milliseconds(), Model: w.attemptModel}
	if w.attempt != nil {
		rec.Revised = !bytes.Equal(w.attempt, next) || !sameItems(w.attemptInput, req.Input)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("session: encode model retry: %w", err)
	}
	// The loop appends nothing of an attempt it tries again, so this
	// holds nothing; should it, the items are written as a failed
	// attempt's are, before the record of its retry.
	if _, err := w.name(ctx, w.inFlightID); err != nil {
		return err
	}
	// The settle held for the failed attempt stays held: the attempt
	// that follows replaces it, and only the one that answers is
	// configured on the path.
	if _, err := w.append(ctx, &agentsession.CustomEntry{NS: ModelRetryNS, Data: raw}); err != nil {
		return err
	}
	w.attempt, w.attemptInput, w.attemptModel, w.retries = next, req.Input, req.Model, e.Attempt
	w.settleReq, w.settleOmit = &req, omit
	w.inFlight = true
	w.pending, w.unhashed = hash, unhashed
	w.started = w.rec.now()
	w.inFlightID = ""
	return nil
}

// flush writes the settle held since turn_start, if any.
func (w *writer) flush(ctx context.Context) error {
	if w.settleReq == nil {
		return nil
	}
	req, omit := *w.settleReq, w.settleOmit
	w.settleReq, w.settleOmit = nil, agentsession.Omit{}
	return w.settle(ctx, req, omit)
}

// name writes the items held for the call in flight, in order, with
// responseID, and reports whether it wrote any. An empty responseID
// writes them as the stream left them, naming no response: a call that
// ended without ever naming its response.
func (w *writer) name(ctx context.Context, responseID string) (bool, error) {
	held := w.unnamed
	w.unnamed = nil
	for _, h := range held {
		if err := w.item(ctx, h.item, responseID, false, nil, h.modelCallID); err != nil {
			return true, err
		}
	}
	return len(held) > 0, nil
}

// hash returns the request's hash when its input is what the stored
// path rebuilds under the omit setting it returns, which the settle of
// the request writes, and otherwise "" and why not. The setting is the
// one in force, with the reasoning rule a model switch adds, or one
// that describes how the input differs from what the path holds, when
// the format can describe it (#233).
func (w *writer) hash(req openresponses.Request) (string, agentsession.Omit, *Unhashed, error) {
	h, err := w.hashed(req)
	return h.hash, h.omit, h.unhashed, err
}

// hashResult is what [writer.hashed] found for a request: its hash, or
// why it has none, the omit setting it is hashed under and the ID of the
// item entry each position of its input stands for, "" for a position
// that holds no item entry of the path, such as a hook's insertion, a
// placeholder or a fold's summary.
type hashResult struct {
	hash     string
	omit     agentsession.Omit
	unhashed *Unhashed
	ids      []string
}

// hashed is [writer.hash] with the entry each position stands for. The
// positions are the ones a presentation names, so the recorder takes
// them at the same time as the hash: the input is matched against the
// path once.
func (w *writer) hashed(req openresponses.Request) (hashResult, error) {
	omit := w.omitFor(req.Model)
	expected, ok := w.rebuild(req.Model, omit, len(w.values))
	if !ok {
		return hashResult{omit: omit, unhashed: &Unhashed{Reason: "the last fold recorded keeps more items than the recorder holds"}}, nil
	}
	sent := newSentInput(req.Input)
	var ids []string
	if w.matches(sent, expected) {
		ids = w.entryIDs(expected)
	} else {
		described, got, ok := w.describe(sent, req.Model)
		if !ok {
			items := make(openresponses.Items, len(expected))
			for k, r := range expected {
				items[k] = r.item
			}
			// What the path does not rebuild is a hook's: the positions
			// that hold an item of it, in order, are still told.
			return hashResult{omit: omit, unhashed: divergence(req.Input, items), ids: w.align(sent, expected)}, nil
		}
		omit, ids = described, w.entryIDs(got)
	}
	// The input matches the one the path rebuilds, so the request is
	// hashed with that input, item for item as the path holds it: in a
	// sidecar session with each sidecar: URL as the item records it,
	// which is the form a reader rebuilds (#284).
	hash, err := w.hashOf(req, sent)
	return hashResult{hash: hash, omit: omit, ids: ids}, err
}

// entryIDs is the ID of the item entry each of rebuilt stands for, "" for
// the fold's summary and pins and for an item a compaction contributes.
func (w *writer) entryIDs(rebuilt []rebuiltItem) []string {
	ids := make([]string, len(rebuilt))
	for k, r := range rebuilt {
		if r.at >= 0 && !w.meta[r.at].folded {
			ids[k] = w.items[r.at]
		}
	}
	return ids
}

// agentIsEvent says item is an event item.
func agentIsEvent(item openresponses.Item) bool {
	return item != nil && item.ItemType() == agenttool.EventItemType
}

// align is the ID of the item entry each item of sent stands for when
// sent is not the input the path rebuilds. An event stands for the entry
// of the event of the same bytes, its ID alone not telling producers
// apart. A function call output stands
// for the entry of the output of its call, a late output apart from the
// call's own, wherever it stands in the input and whatever a hook made
// of its content, so an item a hook inserted cannot unmap the outputs
// after it. Any other item takes the first item of rebuilt after the one
// before it that encodes as it does, and an item that finds none stands
// for no entry.
func (w *writer) align(sent *sentInput, rebuilt []rebuiltItem) []string {
	ids := make([]string, len(sent.items))
	type outKey struct {
		call string
		late bool
	}
	outs := map[outKey][]int{}
	events := map[string][]int{}
	// eventKey is an event item's own bytes: its ID is unique within its
	// producer only, so two events of one ID are told apart by what they
	// hold, and two of the same bytes are matched in order.
	eventKey := func(item openresponses.Item) (string, bool) {
		if !agentIsEvent(item) {
			return "", false
		}
		raw, err := json.Marshal(item)
		return string(raw), err == nil
	}
	for m, r := range rebuilt {
		if o, ok := r.item.(*openresponses.FunctionCallOutput); ok {
			_, late := agentsession.LateOf(o)
			outs[outKey{o.CallID, late}] = append(outs[outKey{o.CallID, late}], m)
		}
		if key, ok := eventKey(r.item); ok {
			events[key] = append(events[key], m)
		}
	}
	j := 0
	for k := range sent.items {
		if key, ok := eventKey(sent.items[k]); ok {
			// An event stands for the entry of the event of the same
			// bytes.
			if list := events[key]; len(list) > 0 {
				if r := rebuilt[list[0]]; r.at >= 0 && !w.meta[r.at].folded {
					ids[k] = w.items[r.at]
				}
				events[key] = list[1:]
			}
			continue
		}
		if o, ok := sent.items[k].(*openresponses.FunctionCallOutput); ok {
			_, late := agentsession.LateOf(o)
			key := outKey{o.CallID, late}
			if list := outs[key]; len(list) > 0 {
				if r := rebuilt[list[0]]; r.at >= 0 && !w.meta[r.at].folded {
					ids[k] = w.items[r.at]
				}
				outs[key] = list[1:]
			}
			continue
		}
		for m := j; m < len(rebuilt); m++ {
			if w.same(sent, k, rebuilt[m]) {
				if r := rebuilt[m]; r.at >= 0 && !w.meta[r.at].folded {
					ids[k] = w.items[r.at]
				}
				j = m + 1
				break
			}
		}
	}
	return ids
}

// hashedOnce is [writer.hashed] for the request the loop built, taken
// once however many times it is asked: the recorder asks when it hands
// back the presentations in force, before turn_start, and again at
// turn_start. A request with another input or other settings, or asked
// after the path changed, is hashed afresh.
func (w *writer) hashedOnce(req openresponses.Request) (hashResult, error) {
	settings, err := settingsJSON(req)
	if err != nil {
		return hashResult{}, err
	}
	var first *openresponses.Item
	if len(req.Input) > 0 {
		first = &req.Input[0]
	}
	if m := w.hashes; m != nil && m.first == first && m.n == len(req.Input) && m.appends == w.appends && bytes.Equal(m.settings, settings) {
		return m.res, nil
	}
	res, err := w.hashed(req)
	if err != nil {
		return res, err
	}
	w.hashes = &hashMemo{first: first, n: len(req.Input), settings: settings, appends: w.appends, res: res}
	return res, nil
}

// divergence names the first item at which sent, a request's input,
// differs from recorded, the input the path rebuilds.
func divergence(sent, recorded openresponses.Items) *Unhashed {
	why := &Unhashed{Reason: unhashedReason}
	for why.Index < len(sent) && why.Index < len(recorded) && equalJSON(sent[why.Index], recorded[why.Index]) {
		why.Index++
	}
	if why.Index < len(sent) {
		why.Sent = unhashedItem(sent[why.Index])
	}
	if why.Index < len(recorded) {
		why.Recorded = unhashedItem(recorded[why.Index])
	}
	return why
}

// unhashedItem names item by its type and the IDs it carries.
func unhashedItem(item openresponses.Item) *UnhashedItem {
	out := &UnhashedItem{}
	if raw, err := json.Marshal(item); err == nil {
		_ = json.Unmarshal(raw, out)
	}
	if item != nil {
		out.Type = item.ItemType()
	}
	return out
}

// noteUnhashed writes the [UnhashedNS] entry for why, the cause a
// response about to be written has no hash, unless the last one written
// names the same cause with no hashed response since. A response with
// a hash, why nil, ends the run of that cause. The cause is the reason
// and the item the path rebuilds where the inputs part, not where it
// stands or what the request sent there: a transform that adds an item
// behind the transcript adds it further on at every turn, and one that
// keeps a window of it sends another item first at every turn.
func (w *writer) noteUnhashed(ctx context.Context, why *Unhashed) error {
	if why == nil {
		w.noted = nil
		return nil
	}
	if w.noted != nil && w.noted.Reason == why.Reason && equalJSON(w.noted.Recorded, why.Recorded) {
		return nil
	}
	raw, err := json.Marshal(why)
	if err != nil {
		return fmt.Errorf("session: encode unhashed: %w", err)
	}
	if _, err := w.append(ctx, &agentsession.CustomEntry{NS: UnhashedNS, Data: raw}); err != nil {
		return err
	}
	w.noted = why
	return nil
}

// leftOut reports whether omit's rule leaves the reasoning item at
// index i out of a request to model: it is one a response produced
// while another model was in force. A request under no model leaves
// out nothing, and nor does one for an item written under none.
func (w *writer) leftOut(i int, model string, omit agentsession.Omit) bool {
	return omit.Reasoning == agentsession.OmitOtherModels && model != "" && w.models[i] != "" && w.models[i] != model
}

// omitFor returns the omit setting a request to model is built under.
// It is the one in force, unless the model is not the one in force and
// the context holds reasoning another model produced: the config entry
// that changes the model then also carries the rule that leaves that
// reasoning out, which the loop does of its own accord, so the request
// is the one the path rebuilds and keeps its hash. The rule stays in
// force, since it reads the model each request carries, and a switch
// back is covered too. settle writes what this returns, so a request is
// hashed against the context the path will hold when it is sent.
func (w *writer) omitFor(model string) agentsession.Omit {
	have := w.settings.Omit
	if have.Reasoning == agentsession.OmitOtherModels || model == "" || !w.wroteConfig || model == w.settings.Model {
		return have
	}
	from := 0
	if w.foldSet {
		from = min(w.foldSplit, len(w.values))
	}
	for i := from; i < len(w.values); i++ {
		if !w.custom[i] && w.models[i] != "" && w.models[i] != model {
			have.Items = slices.Clone(have.Items)
			have.Reasoning = agentsession.OmitOtherModels
			return have
		}
	}
	return have
}

// blocked records a call BeforeModelCall refused: the settings the
// request was built under, then a failed response carrying the hook's
// error and the request's hash, with no response ID since no call was
// made.
func (w *writer) blocked(ctx context.Context, e *agentturn.ModelBlocked) error {
	req := Canonical(e.Request)
	hash, omit, unhashed, err := w.hash(req)
	if err != nil {
		return err
	}
	if err := w.settle(ctx, req, omit); err != nil {
		return err
	}
	if err := w.noteUnhashed(ctx, unhashed); err != nil {
		return err
	}
	// A call the model's guard refused after turn_start was in flight:
	// it ends here, with this record, not as a failed response at the
	// run's end.
	w.inFlight, w.pending, w.started, w.inFlightID, w.retries, w.unhashed = false, "", time.Time{}, "", 0, nil
	if errors.Is(e.Err, agentturn.ErrGuard) {
		// A policy stopped the run: the refused request is a record of
		// its own, since a failed response would read as the run
		// failing. What the provider billed for it is counted.
		raw, err := json.Marshal(ModelBlocked{Error: errText(e.Err), RequestHash: hash, Model: req.Model, Usage: e.Usage})
		if err != nil {
			return fmt.Errorf("session: encode model blocked: %w", err)
		}
		if _, err = w.append(ctx, &agentsession.CustomEntry{NS: ModelBlockedNS, Data: raw}); err != nil {
			return err
		}
		return w.recordQuarantine(ctx, e.Quarantined)
	}
	w.responses++
	w.lastCalls, w.incomplete = false, ""
	if _, err = w.append(ctx, &agentsession.ResponseEntry{
		Status:      openresponses.ResponseStatusFailed,
		Error:       errorPayload(e.Err),
		RequestHash: hash,
	}); err != nil {
		return err
	}
	return w.recordQuarantine(ctx, e.Quarantined)
}

// settle brings the recorded settings to those of req, writing a full
// config first and deltas after. With [WithInstructionsParts] the
// entries carry the parts of the instructions when they join to the
// request's, and what was left out.
func (w *writer) settle(ctx context.Context, req openresponses.Request, want agentsession.Omit) error {
	parts, omitted := w.instructionParts(ctx, req)
	// The settings are the request's less its input, which a config
	// entry does not hold: it is left out before encoding rather than
	// encoded and dropped (#282).
	req.Input = nil
	full, err := agentsession.ConfigFromRequestParts(req, parts...)
	if err != nil {
		return fmt.Errorf("session: %w", err)
	}
	// The list in force stays until a config changes it, so a delta
	// carries only what moved, each run of parts unchanged a keep, and
	// [] when it emptied.
	omittedDelta := w.settings.OmittedDelta(omitted)
	// What a request leaves out of the context is the path's to say,
	// and it is written with the change it answers: a delta carrying
	// the rule or the items, outputs and images left out, or nothing
	// when it is in force. One no delta can reach, an item left out
	// before and sent again, is a replace, which carries it whole.
	omit, ok := w.settings.OmitDelta(want)
	var entry *agentsession.ConfigEntry
	switch {
	case !w.wroteConfig || !ok:
		entry = full
	default:
		entry = configDelta(w.settings, agentsession.Settings{}.Apply(full), full, parts, omitted)
		if entry == nil && (omittedDelta != nil || omit != nil) {
			// Nothing in force moved, but what was left out did: the
			// entry says so and changes no setting.
			entry = &agentsession.ConfigEntry{}
		}
	}
	if entry != nil {
		// A replace clears the list unless it carries it, and carries
		// it whole, since a keep counts over the list it discards.
		switch {
		case entry.Replace && len(omitted) > 0:
			entry.InstructionsOmitted = omitted
		case !entry.Replace:
			entry.InstructionsOmitted = omittedDelta
		}
		// A replace discards the omit with the rest, so it carries what
		// is wanted whole; a delta carries what moved.
		if entry.Replace {
			if !want.IsZero() {
				kept := agentsession.Omit{Reasoning: want.Reasoning, Items: slices.Clone(want.Items), Images: want.Images, Outputs: cloneOutputs(want.Outputs)}
				entry.Omit = &kept
			}
		} else {
			entry.Omit = omit
		}
		id, err := w.append(ctx, entry)
		if err != nil {
			return err
		}
		// The entry's ID is what a later keep or hash names the lists
		// and parts it put in force by.
		entry.ID = id
		w.settings = w.settings.Apply(entry)
		if entry.Omit != nil {
			w.forgetLeftOut()
		}
	}
	w.wroteConfig = true
	return nil
}

// forgetLeftOut lets go of the kept bytes of the items the omit in force
// leaves out, which no request carries while it stays in force; one sent
// again is encoded afresh.
func (w *writer) forgetLeftOut() {
	listed := idSet(w.settings.Omit.Items)
	if len(listed) == 0 {
		return
	}
	for i, id := range w.items {
		if listed[id] && !w.meta[i].folded {
			w.meta[i].canon = nil
		}
	}
}

// instructionParts asks the host for the parts of req's instructions
// and what it left out, and returns them when the format can hold them
// and the parts join to the instructions the request carries. A part's
// keep, and a hash equal to its text's, are cleared. Parts that do not
// join, or that the format refuses, a part with no ID, two with one, or
// one whose hash is not its text's, are dropped, and the omitted parts
// with them, since
// they describe a composition that is not the one sent or cannot be
// written; an omitted part with no ID is dropped alone. The record
// falls back to the string rather than fail the run. The host is
// asked with ctx naming the writer's session, whatever the run's
// context named, so a child's parts are routed to the child.
func (w *writer) instructionParts(ctx context.Context, req openresponses.Request) ([]agentsession.InstructionPart, []agentsession.OmittedPart) {
	if w.rec.parts == nil {
		return nil, nil
	}
	parts, omitted := w.rec.parts(ContextWithSessionID(ctx, w.id), req)
	if len(parts) == 0 || agentsession.JoinInstructions(parts) != req.Instructions {
		return nil, nil
	}
	seen := make(map[string]bool, len(parts))
	parts = slices.Clone(parts)
	for i := range parts {
		p := &parts[i]
		if p.ID == "" || seen[p.ID] {
			return nil, nil
		}
		seen[p.ID] = true
		// A hash and a keep are a delta's, which the recorder writes:
		// on a part carrying its text a keep means nothing and a hash
		// of that text says nothing more, so both are cleared and the
		// part, with its source and trust, is kept. A hash of another
		// text contradicts the part, which describes no composition.
		p.Keep = 0
		if p.Hash != "" {
			if p.Hash != agentsession.HashText(p.Text) {
				return nil, nil
			}
			p.Hash = ""
		}
	}
	var named []agentsession.OmittedPart
	for _, o := range omitted {
		if o.ID != "" {
			// A keep is the recorder's to write, never the host's.
			o.Keep = 0
			named = append(named, o)
		}
	}
	return parts, named
}

// item writes an item entry, or a custom entry for an item the model
// did not see, and records its ID against the working transcript. A
// function call is remembered so its records can name the entry; an
// output the caller wrote for a call nothing dispatched is preceded by
// the reject that ends it, and one for a call that may have run by the
// answer that ends it; an item the caller marked with
// agentturn.Hidden is written with visible false. source is the run's
// trigger for an item the run was prompted with, and modelCallID the
// ID the model gave a call the loop renamed.
func (w *writer) item(ctx context.Context, item openresponses.Item, responseID string, hidden bool, source *agentsession.Trigger, modelCallID string) error {
	return w.itemFrom(ctx, item, responseID, hidden, source, modelCallID, nil, nil)
}

// recordProvenance writes on e what the host said of the item it
// composed: the layers a message was composed from as
// instructions_part, a single object for one and a list for several,
// and its trust, which on a copy is merged into the trust it was copied
// with (format 0.21, agentsession#279). It refuses nothing today; the
// error is kept for a provenance the record cannot hold.
func recordProvenance(e *agentsession.ItemEntry, prov *agentturn.Provenance) error {
	if prov == nil {
		return nil
	}
	if _, ok := e.Item.(*openresponses.Message); ok && len(prov.Layers) > 0 {
		layers := make([]agentsession.LayerRef, len(prov.Layers))
		for i, l := range prov.Layers {
			layers[i] = agentsession.LayerRef{ID: l.ID, Source: l.Source}
		}
		if len(layers) == 1 {
			e.InstructionsPart = &layers[0]
		} else {
			e.InstructionsLayers = layers
		}
	}
	if prov.Trust == nil {
		return nil
	}
	if e.CopiedFrom == nil {
		e.Trust = sessionTrust(prov.Trust)
		return nil
	}
	reads := sessionTrust(prov.Trust).Reads
	// A copy carries the trust of what it copies, and format 0.21 lets
	// it hold more labels, never fewer (agentsession#279): the host's
	// labels are merged into it. An empty trust adds none, and leaves a
	// copy that carries none with none.
	var merged []string
	if e.Trust != nil {
		merged = slices.Clone(e.Trust.Reads)
	}
	added := false
	for _, l := range reads {
		if !slices.Contains(merged, l) {
			merged = append(merged, l)
			added = true
		}
	}
	if added {
		e.Trust = &agentsession.Trust{Reads: merged}
	}
	return nil
}

// sessionTrust is t in the format's terms, nil for nil and an empty
// list, never null, for a trust that found neither label.
func sessionTrust(t *agentturn.Trust) *agentsession.Trust {
	if t == nil {
		return nil
	}
	reads := make([]string, len(t.Reads))
	for i, l := range t.Reads {
		reads[i] = string(l)
	}
	return &agentsession.Trust{Reads: reads}
}

// mergeTrust is the union of a's labels and b's, a's first; either nil
// is the other's copy.
func mergeTrust(a, b *agentsession.Trust) *agentsession.Trust {
	if a == nil && b == nil {
		return nil
	}
	out := &agentsession.Trust{Reads: []string{}}
	for _, t := range []*agentsession.Trust{a, b} {
		if t == nil {
			continue
		}
		for _, l := range t.Reads {
			if !slices.Contains(out.Reads, l) {
				out.Reads = append(out.Reads, l)
			}
		}
	}
	return out
}

// itemTrigger is the trigger item is queued under: the source of its
// provenance when that names one, which stands over the call's, and
// trigger otherwise, though never with the kind human for a message
// composed from layers, or an item copied or hidden ([inputTrigger]).
func itemTrigger(item openresponses.Item, trigger *agentsession.Trigger) (*agentsession.Trigger, error) {
	p, ok := agentturn.ProvenanceOf(item)
	var prov *agentturn.Provenance
	if ok {
		prov = &p
	}
	t := trigger.Clone()
	if ok && !p.Source.IsZero() {
		var err error
		if t, err = sessionTrigger(p.Source); err != nil {
			return nil, err
		}
	}
	_, hidden := agentturn.Unhide(item)
	return inputTrigger(t, prov, agentturn.IsCopied(item), hidden), nil
}

// inputTrigger is t as the source of an input item, or the trigger of
// its queued entry: t, except that the kind human is not written for an
// item the host composed from instruction layers, copied from another
// conversation or hid from the person, which agentsession RFC 0001 0.21
// says a writer never marks human (#303): a hidden message, kept out of
// the person's view, is not what they typed but something the host
// prompts with, a reminder its RFC counts as composed. Such an item
// handed in under the person's
// trigger, a template a slash command expands or a reminder the host
// prompts beside what was typed, keeps the rest of the trigger, its ref,
// its source and its other members, since for a steer the queued entry
// is the only place its arrival is written; only the kind is cleared,
// which reads as composed. One left with nothing is no trigger. A host
// names its own kind for such an item with the provenance's Source.
func inputTrigger(t *agentsession.Trigger, prov *agentturn.Provenance, copied, hidden bool) *agentsession.Trigger {
	if t == nil || t.Kind != agentsession.TriggerHuman {
		return t
	}
	if !copied && !hidden && (prov == nil || len(prov.Layers) == 0) {
		return t
	}
	out := t.Clone()
	out.Kind = ""
	if out.Ref == "" && out.Source == "" && len(out.Unknown) == 0 {
		return nil
	}
	return out
}

// queuedTrigger is the trigger the queued entry of the input a queued
// report names is written with: the report's, which is the item's
// provenance source when it names one, as [inputTrigger] takes it.
func queuedTrigger(q *agentturn.Queued) (*agentsession.Trigger, error) {
	t, err := sessionTrigger(q.Trigger)
	if err != nil {
		return nil, err
	}
	return inputTrigger(t, q.Provenance, q.Copied, q.Hidden), nil
}

// copySource is where a copied item was taken from: the entry's
// copied_from and the trust it carries.
type copySource struct {
	from  agentsession.CopiedFrom
	trust *agentsession.Trust
	// pathTrust is the trust of the path the item was copied from,
	// which a copy naming no entry carries (format 0.15), and item the
	// named entry's item: a copy names the entry only when it writes
	// that item unchanged.
	pathTrust *agentsession.Trust
	item      openresponses.Item
	// failed is the failed member of the entry named, when there is
	// one at hand: a copy of an output is failed as its origin is.
	failed bool
}

// entryFor is the copied_from and the trust an entry holding recorded,
// the item as the record holds it, carries as a copy from src: the
// entry src names with its trust when it holds recorded member for
// member, and otherwise the session alone, with its path's trust.
func (src *copySource) entryFor(recorded openresponses.Item) (agentsession.CopiedFrom, *agentsession.Trust) {
	cf, trust := src.from, src.trust
	if cf.Entry != "" && (src.item == nil || !equalJSON(src.item, recorded)) {
		cf.Entry, trust = "", src.pathTrust
	}
	return cf, trust
}

// copiedFrom resolves an item the loop marks copied, one a child was
// prompted with from the conversation of the session whose call
// spawned it: that session, and the entry of it holding the very item,
// with that entry's trust, when there is one; a copy naming no entry,
// a placeholder made for the copy among them, carries the trust of the
// parent's path. It returns nil for a session with no parent, which has
// no session to name, and an error when the parent session cannot be
// read, since a copy must not name an entry without its trust.
func (w *writer) copiedFrom(ctx context.Context, item openresponses.Item) (*copySource, error) {
	if w.parentID == "" {
		return nil, nil
	}
	ps, err := w.parentPath(ctx, false)
	if err != nil {
		return nil, err
	}
	src := &copySource{from: agentsession.CopiedFrom{Session: w.parentID}, pathTrust: agentsession.PathTrust(ps.Path(ps.Leaf()))}
	src.trust = src.pathTrust
	p := w.parent
	if p == nil || item == nil || !reflect.TypeOf(item).Comparable() {
		// An item type that cannot be compared is matched by no entry.
		return src, nil
	}
	for i := len(p.values) - 1; i >= 0; i-- {
		if p.values[i] != item || p.custom[i] {
			continue
		}
		e, ok := ps.Entry(p.items[i])
		if !ok {
			// Written since the parent was read: read it again.
			if ps, err = w.parentPath(ctx, true); err != nil {
				return nil, err
			}
			src.pathTrust = agentsession.PathTrust(ps.Path(ps.Leaf()))
			src.trust = src.pathTrust
			if e, ok = ps.Entry(p.items[i]); !ok {
				break
			}
		}
		if ie, ok := e.(*agentsession.ItemEntry); ok {
			src.from.Entry, src.trust, src.item, src.failed = p.items[i], ie.Trust, ie.Item, ie.Failed
		}
		break
	}
	return src, nil
}

// parentPath is the session whose call spawned this one, read once, or
// again when fresh is set.
func (w *writer) parentPath(ctx context.Context, fresh bool) (*agentsession.Session, error) {
	if w.parentSession != nil && !fresh {
		return w.parentSession, nil
	}
	s, err := w.rec.store.Open(context.WithoutCancel(ctx), w.parentID)
	if err != nil {
		return nil, fmt.Errorf("session: read parent session %s for a copied item: %w", w.parentID, err)
	}
	w.parentSession = s
	return s, nil
}

// itemFrom is [writer.item] for an item taken from another session's
// conversation when from is set: its entry carries copied_from and the
// source's trust, and a copied call and its output take no decision.
// An item the host composed carries its provenance, prov, which the
// entry records as the format's instructions_part and trust, so a
// reader never takes it for the person's words; a copy keeps the trust
// of what it copies, which the format requires as written.
func (w *writer) itemFrom(ctx context.Context, item openresponses.Item, responseID string, hidden bool, source *agentsession.Trigger, modelCallID string, from *copySource, prov *agentturn.Provenance) error {
	if item == nil {
		return nil
	}
	if out, ok := item.(*openresponses.FunctionCallOutput); ok && from == nil && w.copied[out.CallID] && w.parentID != "" {
		// An output for a copied call is copied too: made for the copy,
		// it names no entry.
		var err error
		if from, err = w.copiedFrom(ctx, nil); err != nil {
			return err
		}
	}
	// failed marks an output that says the call failed: its tool
	// reported failure, or the caller answered a call it gave up, such
	// as one whose outcome is unknown. A refusal, written as a reject,
	// is not a failure.
	failed := false
	// refused marks an output that answers a reject: a refusal is not a
	// failure, whatever flag its output carries.
	refused := false
	// derived says failed may be read from the output's own marks: an
	// output the recorder watched the run write. A copied or replayed
	// one is failed as its origin entry is, where that is at hand.
	derived := true
	// resultTrust is the trust of the result an output appends, which
	// its entry carries too.
	var resultTrust *agentsession.Trust
	if out, ok := item.(*openresponses.FunctionCallOutput); ok && (w.replay || w.copied[out.CallID]) {
		derived = false
		failed = from != nil && from.failed && from.item != nil && equalJSON(from.item, item)
	}
	if out, ok := item.(*openresponses.FunctionCallOutput); ok && !w.replay && !w.copied[out.CallID] {
		c := w.calls[out.CallID]
		_, late := agentsession.LateOf(out)
		switch {
		case late && c != nil && c.answered:
			// The call's late output: its turn answered the call with
			// the interim output, and this is what the work returned
			// after. It answers nothing and decides nothing; the
			// callee trigger it arrived under is its source.
		case c != nil && c.answered:
			// The path has the call's output, which ended it; a second
			// one is a harness that lost track of the call, and would
			// put two outputs for one call in the context.
			return fmt.Errorf("session: output of call %s: %w", out.CallID, agentsession.ErrCallCompleted)
		case c == nil || c.ended:
			// Nothing to anchor a decision to, or an answer on the path
			// already, which only its output may follow.
			failed = agentturn.FailedFromContext(ctx, out.CallID)
		case c.rejected:
			// The call's reject is on the path: only its output, the
			// refusal, may follow.
			refused = true
		case c.result != nil && equalJSON(c.result.Item, w.recordForm(out)):
			// The tool returned before the record stopped, and this is
			// what it returned: the result is the record, and the
			// output appends it.
			failed = c.result.Failed
			resultTrust = c.result.Trust
		case c.dispatched && c.dispatchRun != "" && c.dispatchRun == w.run:
			// The tool's own output: the dispatch is the record.
			failed = c.failed
		case c.dispatched || c.unknown:
			// A call an earlier run dispatched, or one the path
			// cannot say about, another branch's dispatch of a held
			// call included, answered now with an output rather
			// than run again, is answered: a proceed says the call
			// went on toward its tool, which it did not, and a reject
			// that it never reached its tool, which may be false. The
			// answer says who gave the output and why.
			by, reason := agentturn.DeciderFromContext(ctx, out.CallID), agentturn.ReasonFromContext(ctx, out.CallID)
			if c.settledRun != "" && c.settledRun == w.run {
				// The loop refused it after an approval, finding no
				// tool, and the output says why.
				by, reason = agentsession.ByPolicy, outputText(out)
			}
			if origin := agentturn.OriginFromContext(ctx, out.CallID); origin != "" && origin == c.ranEntry && !c.dispatched {
				// The output repeats one a child session produced on
				// the branch left, and the link to that child comes
				// with it, so the path says whose work the output is.
				// The link on the branch left does not count: this
				// branch holds none. A call dispatched on this branch
				// since, its answer computed before, gets none: the
				// links after that dispatch would read as its own.
				if c.childOff != "" {
					if _, err := w.append(ctx, agentsession.NewSubsessionLink(c.childOff, out.CallID)); err != nil {
						return err
					}
					w.linked[out.CallID] = true
				}
				// So do the links to the callees in another system
				// whose work it is, and the cancels sent to them.
				if err := w.copyCallees(ctx, out.CallID, c.calleesOff); err != nil {
					return err
				}
				said := words{refs: c.ranParents}
				if i := slices.IndexFunc(w.callees, func(l *agentsession.LinkEntry) bool { return l.ID == c.ranLink }); i >= 0 {
					// The link is on this branch too.
					said.link = w.callees[i]
				}
				w.converge(out.CallID, said)
			}
			if origin := agentturn.OriginFromContext(ctx, out.CallID); origin != "" && origin == c.ranEntry && c.ranSession != "" && from == nil {
				// The output repeats the one the fork's origin
				// recorded: it names that entry, through which a
				// reader reaches the origin's link to the child
				// session that produced it, which this session's
				// record cannot hold.
				from = &copySource{from: agentsession.CopiedFrom{Session: c.ranSession, Entry: origin}, trust: c.ranTrust, pathTrust: c.ranPathTrust, item: c.ranItem}
			}
			dec := agentsession.NewDecision(out.CallID, c.entry, agentsession.VerdictAnswer, by)
			if reason != "" {
				dec.WithReason(reason)
			}
			if _, err := w.append(ctx, dec); err != nil {
				return err
			}
			// From here only the output may follow. Should its entry
			// fail below, the path holds the answer alone, and the
			// call is owed that output and nothing else: a retry with
			// an output writes it, an approval's dispatch is refused
			// by the store, and a recorder reseeded from the path
			// reads the call as PendingAnswered.
			w.takeUp(out.CallID)
			c.held, c.ended = false, true
			failed = agentturn.FailedFromContext(ctx, out.CallID)
		default:
			// The caller wrote the output themselves: the call never
			// reached its tool, and the output is what the model sees.
			// A held call is the common case, but a call seeded from a
			// path that holds its item and no decision, the shape a
			// branch leaves when the dispatch is on the branch that was
			// left, is the same thing to a reader and gets the same
			// decision, which is what the format's record check asks
			// for.
			//
			// A call the loop settled itself in this run, for a name
			// no tool has or arguments that are not an object, has the
			// same shape with the loop as the decider: it refused the
			// call before any tool, which is a policy's refusal.
			by := agentturn.DeciderFromContext(ctx, out.CallID)
			if c.settledRun != "" && c.settledRun == w.run || w.withheld || w.incomplete == openresponses.IncompleteReasonContentFilter {
				// The loop refused it, whoever approved it: a call
				// the caller approved on resume and the loop then
				// found no tool for is the loop's reject, and so is a
				// call of a response an OutputGuard withheld, which
				// the loop closes with agentturn.WithheldCallOutput,
				// and one of a response the provider's content
				// filter ended, closed with
				// agentturn.RefusedCallOutput (#314).
				by = agentsession.ByPolicy
			}
			dec := agentsession.NewDecision(out.CallID, c.entry, agentsession.VerdictReject, by).WithReason(outputText(out))
			if _, err := w.append(ctx, dec); err != nil {
				return err
			}
			w.takeUp(out.CallID)
			c.held, c.rejected = false, true
			refused = true
		}
	}
	if derived && !refused && agentsession.IsErrorOf(item) {
		// An output that says it is an error result is a failure.
		failed = true
	}
	if l, ok := agentsession.LateOf(item); derived && ok && l.Status == agentsession.LateFailed {
		// A late output of work that failed.
		failed = true
	}
	var entry agentsession.Entry
	// In a sidecar session the entry names the item's media by
	// reference, stored as blobs first; the loop keeps the inline item.
	recorded, err := w.sidecar(ctx, item)
	if err != nil {
		return err
	}
	// An item the filter in force drops never reached the model, so it
	// is outside the context and outside the item entries; the hidden
	// mark is about a renderer and adds nothing to it. A model's output
	// item the filter drops, an adapter's extension item kept from the
	// others, is the same, and names its response beside it.
	appOnly := len(w.filter()(agentturn.Transcript{item})) == 0
	if appOnly {
		raw, err := json.Marshal(recorded)
		if err != nil {
			return fmt.Errorf("session: encode %s item: %w", item.ItemType(), err)
		}
		id, err := json.Marshal(responseID)
		if err != nil {
			return fmt.Errorf("session: encode response ID: %w", err)
		}
		entry = &agentsession.CustomEntry{NS: item.ItemType(), Data: raw, EntryBase: agentsession.EntryBase{Unknown: map[string]json.RawMessage{ResponseIDMember: id}}}
	} else {
		e := &agentsession.ItemEntry{Item: recorded, ResponseID: responseID, Failed: failed}
		if from != nil {
			cf, trust := from.entryFor(recorded)
			e.CopiedFrom, e.Trust = &cf, trust
		}
		if err := recordProvenance(e, prov); err != nil {
			return err
		}
		if resultTrust != nil {
			// The output's entry carries its result's trust (RFC 0001,
			// result), which a resume's answer, handed the result's
			// output alone, does not mark; labels the item's own
			// provenance adds stay, since a label only narrows (#321).
			e.Trust = mergeTrust(e.Trust, resultTrust)
		}
		if hidden {
			visible := false
			e.Visible = &visible
		}
		if modelCallID != "" {
			raw, err := json.Marshal(modelCallID)
			if err != nil {
				return fmt.Errorf("session: encode model call ID: %w", err)
			}
			e.Unknown = map[string]json.RawMessage{ModelCallIDMember: raw}
		}
		entry = e
	}
	if responseID == "" {
		// An input the agent accepted through a queue names the queued
		// entry it was accepted as, with what brought it in; one the
		// filter keeps from the model is a custom entry, which cannot,
		// and the run's end closes its queued entry. An input the run
		// was prompted with carries the run's trigger.
		if in := w.drained(item); in != nil && !appOnly && in.entry != "" {
			e := entry.(*agentsession.ItemEntry)
			e.QueuedFrom = in.entry
			e.Source = in.trigger.Clone()
			e.Parents = slices.Clone(in.parents)
		} else if e, ok := entry.(*agentsession.ItemEntry); ok && in == nil && source != nil {
			e.Source = source
		}
		if e, ok := entry.(*agentsession.ItemEntry); ok {
			e.FromLink = w.fromLink(e.Source)
		}
	}
	if b := entry.Base(); len(b.Parents) == 0 {
		said := w.converged(item)
		b.Parents = said.refs
		if e, ok := entry.(*agentsession.ItemEntry); ok && said.link != nil {
			e.FromLink = said.link.ID
		}
	}
	id, err := w.append(ctx, entry)
	if err != nil {
		return err
	}
	w.items = append(w.items, id)
	w.values = append(w.values, item)
	w.custom = append(w.custom, appOnly)
	meta := itemMeta{}
	if recorded != item {
		meta.recorded = recorded
	}
	// The bytes the entry holds, kept now: the loop shares the item, and
	// an edit in place later is not what the record says was sent.
	meta.canon, _ = canonicalValue(recorded)
	w.meta = append(w.meta, meta)
	model := ""
	if _, ok := item.(*openresponses.ReasoningItem); ok && responseID != "" {
		model = w.settings.Model
	}
	w.models = append(w.models, model)
	switch v := item.(type) {
	case *openresponses.FunctionCall:
		if from != nil && !appOnly {
			// Another session's call: context alone, never one of
			// this session's, so no decision, dispatch or run end
			// names it.
			w.copied[v.CallID] = true
			break
		}
		if appOnly {
			// A custom entry is no function call a decision or a
			// dispatch can name by target, nor one a run end lists.
			w.appOnly[v.CallID] = true
			break
		}
		w.calls[v.CallID] = &callRecord{entry: id, name: v.Name, args: v.Arguments}
		w.open = append(w.open, v.CallID)
	case *openresponses.FunctionCallOutput:
		w.close(v.CallID)
	}
	return nil
}

// streamedResponseID is the response an item event names, and "" for
// an event that names none.
func streamedResponseID(ev agentturn.Event) string {
	switch e := ev.(type) {
	case *agentturn.ItemStart:
		return e.ResponseID
	case *agentturn.ItemUpdate:
		return e.ResponseID
	case *agentturn.ItemEnd:
		return e.ResponseID
	}
	return ""
}

// close marks a call answered and removes it from the run's open list.
func (w *writer) close(callID string) {
	if c, ok := w.calls[callID]; ok {
		c.answered = true
	}
	for i, id := range w.open {
		if id == callID {
			w.open = append(w.open[:i:i], w.open[i+1:]...)
			return
		}
	}
}

// takeUp adds a call an earlier run made to the run's open list once
// the run writes a decision or a dispatch for it: the format counts
// such a call among the run's own, so its end lists the call while it
// has no output.
func (w *writer) takeUp(callID string) {
	if c := w.calls[callID]; c == nil || c.answered || slices.Contains(w.open, callID) {
		return
	}
	w.open = append(w.open, callID)
}

// outputText is the text of an output, for a reject's reason.
func outputText(out *openresponses.FunctionCallOutput) string {
	if out.Output.Text != "" || out.Output.Parts == nil {
		return out.Output.Text
	}
	data, err := json.Marshal(out.Output.Parts)
	if err != nil {
		return ""
	}
	return string(data)
}

// toolStart writes what was decided about the call, when something
// was. The dispatch is written when the call is handed to its tool,
// which tool_dispatch reports.
func (w *writer) toolStart(ctx context.Context, e *agentturn.ToolStart) error {
	if e.Parent == "" {
		if w.unsettled == nil {
			w.unsettled = map[string]bool{}
		}
		w.unsettled[e.CallID] = true
	}
	if e.Parent != "" {
		w.parents[e.CallID] = e.Parent
		if e.Replayed {
			// Its record is on the path already, and it does not run.
			return nil
		}
		var invoked json.RawMessage
		if e.Invoked != nil && !sameJSON(e.Invoked, string(e.Args)) {
			invoked = e.Invoked
		}
		return w.nested(ctx, NestedCall{
			Phase:   agentsession.RunStart,
			CallID:  e.CallID,
			Parent:  e.Parent,
			Name:    e.Name,
			Args:    json.RawMessage(e.Args),
			Invoked: invoked,
			Verdict: func() string {
				switch {
				case e.Decision == nil:
					return ""
				case e.Decision.Action != agentturn.Allow:
					return agentsession.VerdictReject
				case e.Decision.Args != nil, e.Decision.Reason != "":
					// Rewritten, or allowed for a reason, a question
					// the user answered among them.
					return agentsession.VerdictProceed
				}
				return ""
			}(),
			Reason: decisionReason(e.Decision),
			By:     decisionBy(e.Decision),
		}, e.Parent)
	}
	c := w.calls[e.CallID]
	if c == nil {
		// A call this recorder did not write and did not find pending:
		// there is no entry to anchor a record to.
		return nil
	}
	if c.answered {
		// The output ended the call: a harness that decides on it again
		// has lost track of it, and whatever it decides has nowhere to
		// go on the path.
		return fmt.Errorf("session: decision on call %s: %w", e.CallID, agentsession.ErrCallCompleted)
	}
	if c.result != nil {
		// Its tool returned and the result is on the path: the format
		// takes no proceed, hold or reject after it, and the call is
		// owed that output, so a harness deciding on it again has lost
		// track of it and the tool must not run.
		return fmt.Errorf("session: decision on call %s: %w", e.CallID, agentsession.ErrCallReturned)
	}
	if c.rejected || c.ended {
		// The call's fate is on the path: only its output may follow.
		return nil
	}
	d := e.Decision
	// A call an earlier run dispatched goes to its tool again only on
	// an approval, which names its decider as a held call's does.
	again := c.dispatched && !c.neverRan() && c.dispatchRun != w.run
	c.again = nil
	by := ""
	if d != nil {
		by = d.By
		if by == "" && !c.held && !again {
			by = agentsession.ByPolicy
		}
	}
	if d != nil {
		switch d.Action {
		case agentturn.Block:
			reason := d.Reason
			if reason == "" {
				reason = "call blocked"
			}
			if c.dispatched || c.unknown {
				// A call that may have run is ended by an answer: the
				// format keeps reject for a call no dispatch reached.
				if _, err := w.append(ctx, agentsession.NewDecision(e.CallID, c.entry, agentsession.VerdictAnswer, by).WithReason(reason)); err != nil {
					return err
				}
				w.takeUp(e.CallID)
				c.held, c.ended = false, true
				return nil
			}
			if _, err := w.append(ctx, agentsession.NewDecision(e.CallID, c.entry, agentsession.VerdictReject, by).WithReason(reason)); err != nil {
				return err
			}
			w.takeUp(e.CallID)
			c.held, c.rejected = false, true
			return nil
		case agentturn.Defer:
			// The reason is which rule raised the prompt, which is what
			// an auditor asks of a hold; the model never sees it.
			// The arguments are those the call is held with, which the
			// decision may have rewritten, so an approval after a
			// restart runs what was decided on.
			hold := agentsession.NewDecision(e.CallID, c.entry, agentsession.VerdictHold, by)
			if d.Reason != "" {
				hold.WithReason(d.Reason)
			}
			// The part of the call the hold is about, and whether the
			// call is held only beside another, are kept as members of
			// the decision, so a front over a resumed session asks the
			// question it asked before the restart.
			holdMembers(hold, d)
			carried := c.carries(e.Args)
			if carried {
				hold.WithArgs(e.Args)
			}
			if _, err := w.append(ctx, hold); err != nil {
				return err
			}
			w.takeUp(e.CallID)
			c.held = true
			if carried {
				c.decided = string(e.Args)
			}
			return nil
		}
	}
	// An allowed call is recorded when something was decided about it:
	// it was held and is now approved, its arguments were rewritten, or
	// the hook gave a reason, such as the grant that allowed it. A call
	// an earlier run dispatched is going to its tool again, which is
	// always a decision; one with no reason is written when it is
	// dispatched, so a call the loop then refuses has no proceed.
	reason := decisionReason(d)
	if rewritten := c.carries(e.Args); c.held || rewritten || reason != "" {
		dec := agentsession.NewDecision(e.CallID, c.entry, agentsession.VerdictProceed, by)
		if rewritten {
			dec.WithArgs(e.Args)
			c.decided = string(e.Args)
		}
		if reason != "" {
			dec.WithReason(reason)
		}
		if _, err := w.append(ctx, dec); err != nil {
			return err
		}
		w.takeUp(e.CallID)
	} else if again {
		c.again = &by
	}
	c.held = false
	return nil
}

// agentRunAgain is the reason of the proceed written for a call run
// again under an approval that gave none.
const agentRunAgain = "run again"

// toolDispatch writes the call's dispatch: the loop has handed it to
// its tool, so from here its side effect may have happened. Under a
// header that promises dispatch records, as [Start]'s does by default,
// the store makes it durable before it acknowledges it (see append),
// and a failure here stops the call, so no tool runs after a dispatch
// the record does not hold. A call an
// earlier run dispatched and this one runs again gets a second, so
// each time the tool may have run is on the path. A nested call has
// no function_call item to anchor one to and its record is the custom
// entries tool_start and tool_end write.
func (w *writer) toolDispatch(ctx context.Context, e *agentturn.ToolDispatch) error {
	if e.Parent != "" {
		// A nested call has no function call for a dispatch to name; its
		// hand-off and its key are a record entry, durable before its
		// tool runs, so a parent run again runs it under the same key.
		return w.nested(ctx, NestedCall{Phase: nestedDispatch, CallID: e.CallID, Parent: e.Parent, Name: e.Name, IdempotencyKey: e.IdempotencyKey}, e.Parent)
	}
	c := w.calls[e.CallID]
	if c == nil && !w.appOnly[e.CallID] {
		// No function call on the path for the dispatch to name: the
		// agent holds a call the record does not, and its tool would
		// run with nothing written for it.
		return fmt.Errorf("session: dispatch of call %s: no function call on the path", e.CallID)
	}
	if c != nil && c.rejected {
		// The record refused the call and holds no output for it, and
		// the agent still held it: refusing the dispatch stops the tool.
		return fmt.Errorf("session: dispatch of call %s: %w", e.CallID, agentsession.ErrCallRejected)
	}
	if c == nil || (c.dispatched && c.dispatchRun == w.run) {
		return nil
	}
	if c.answered {
		// The output ended the call, and the format reads a tool run
		// after it as a new call: refusing the dispatch stops the tool.
		return fmt.Errorf("session: dispatch of call %s: %w", e.CallID, agentsession.ErrCallCompleted)
	}
	if c.result != nil {
		// A result is on the path, and the format reads a hand-off
		// after it as running a call that returned: refusing the
		// dispatch stops the tool.
		return fmt.Errorf("session: dispatch of call %s: %w", e.CallID, agentsession.ErrCallReturned)
	}
	if c.again != nil {
		// Running a call again is the harness's choice, and the format
		// says so with a proceed before the dispatch.
		dec := agentsession.NewDecision(e.CallID, c.entry, agentsession.VerdictProceed, *c.again).WithReason(agentRunAgain)
		if _, err := w.append(ctx, dec); err != nil {
			return err
		}
		w.takeUp(e.CallID)
		c.again = nil
	}
	d := agentsession.NewDispatch(e.CallID, c.entry).WithIdempotencyKey(e.IdempotencyKey)
	id, err := w.append(ctx, d)
	if err != nil {
		return err
	}
	w.takeUp(e.CallID)
	c.before = &dispatchState{dispatched: c.dispatched, unknown: c.unknown, run: c.dispatchRun, entry: c.dispatchEntry, handedOff: c.handedOff}
	c.dispatched, c.dispatchRun, c.unknown = true, w.run, false
	c.dispatchEntry, c.lastWithdrawn = id, false
	c.handedOff++
	return nil
}

// carries reports whether a decision that runs or holds the call with
// args must write them: they are not the model's, or not those an
// earlier decision on the path put in force, which a decision without
// arguments would leave in force.
func (c *callRecord) carries(args json.RawMessage) bool {
	return !sameJSON(args, c.args) || c.decided != "" && !sameJSON(args, c.decided)
}

// sameJSON reports whether two argument strings are the same object,
// an empty string standing for the empty object as the loop reads it.
// They are compared by their canonical form, the one the request hash
// is taken over, so a store that hands them back with their keys
// sorted or a number written another way hands back the same
// arguments.
func sameJSON(a json.RawMessage, b string) bool {
	if len(a) == 0 {
		a = json.RawMessage("{}")
	}
	if b == "" {
		b = "{}"
	}
	ca, errA := canonicalJSON(a)
	cb, errB := canonicalJSON([]byte(b))
	if errA != nil || errB != nil {
		return string(a) == b
	}
	return bytes.Equal(ca, cb)
}

func (w *writer) response(ctx context.Context, e *agentturn.ResponseEnd) error {
	resp := e.Response
	if resp == nil {
		return errors.New("session: response_end without a response")
	}
	// The items the stream completed before it named the response are
	// its output, written with its ID before it, the withheld
	// response's included.
	unnamed, err := w.name(ctx, resp.ID)
	if err != nil {
		return err
	}
	// What the adapter sent in place of items of the request is on the
	// record before the response of that request.
	if err := w.recordPresentations(ctx, resp); err != nil {
		return err
	}
	entry := &agentsession.ResponseEntry{
		ResponseID:  resp.ID,
		Model:       resp.Model,
		Status:      resp.Status,
		Usage:       resp.Usage,
		Incomplete:  resp.IncompleteDetails,
		Error:       resp.Error,
		RequestHash: w.pending,
		LatencyMS:   w.latency(),
		Attempts:    w.attempts(),
	}
	if unnamed && resp.ID == "" {
		// A response that never named itself has no output on the
		// path, so the items just written read as its input, and the
		// record cannot rebuild its request.
		entry.RequestHash = ""
		if err := w.noteUnhashed(ctx, &Unhashed{Reason: unnamedReason}); err != nil {
			return err
		}
	} else if err := w.noteUnhashed(ctx, w.unhashed); err != nil {
		return err
	}
	w.inFlight, w.pending, w.started, w.inFlightID, w.retries, w.unhashed, w.sentIDs, w.sentItems = false, "", time.Time{}, "", 0, nil, nil, nil
	w.responses++
	w.lastCalls = len(resp.FunctionCalls()) > 0
	// A response an OutputGuard withheld a message of is incomplete
	// with content_filter and no error, as the loop gives it, so the
	// guard's text, which may say what it kept, is not on it; the
	// run's end carries it. Its calls are closed by the loop with
	// agentturn.WithheldCallOutput, which the recorder writes as the
	// policy's rejects, and the run ends aborted.
	w.withheld = e.Withheld
	if e.Withheld {
		w.lastCalls = false
	}
	// A response that ended incomplete, the provider's content filter
	// or its output limit, or withheld, is what the format reads the
	// run's end by, whatever ended the run after it (#314).
	w.incomplete = ""
	if resp.Status == openresponses.ResponseStatusIncomplete {
		w.incomplete = "incomplete"
		if resp.IncompleteDetails != nil && resp.IncompleteDetails.Reason != "" {
			w.incomplete = resp.IncompleteDetails.Reason
		}
	}
	_, err = w.append(ctx, entry)
	return err
}

// runEnd closes the run on the record. A call that was sent and never
// answered, because the model failed before producing a response or
// the run was aborted mid-stream, is written first as a failed
// response with the error, the request hash and the ID of the response
// the stream had already named, so the record shows the call was made
// and why it ended, and the items it produced read as its output rather
// than as its own request's input; the in-flight state is cleared
// either way, so a writer reused for a later run cannot attribute its
// first response to this call. A response an OutputGuard withheld a
// message of has had its response_end, written incomplete. Then the
// run's end entry, with the reason in the format's terms and the run's
// calls left open.
func (w *writer) runEnd(ctx context.Context, e *agentturn.RunEnd) error {
	if err := w.endInFlight(ctx, e.Err); err != nil {
		return err
	}
	if w.run == "" {
		return nil
	}
	// What the run quarantined after its last request, a tool of the
	// last batch or a hook after it, reached no turn_start.
	if err := w.recordQuarantine(ctx, e.Quarantined); err != nil {
		return err
	}
	// What waits at the end, on the pending calls or owed: written when
	// it differs from what notes_held last reported.
	var held []agentturn.Note
	for _, p := range e.Pending {
		held = append(held, p.Notes...)
	}
	held = append(held, e.Notes...)
	if err := w.holdNotes(ctx, held); err != nil {
		return err
	}
	reason, ref := w.endReason(e)
	entry := agentsession.NewRunEnd(w.run, reason, ref, append([]string(nil), w.open...))
	// The end closes the queued entries of the inputs the run did not
	// append; the ones the agent still holds are written again, and the
	// end names them in case the process stops before they are.
	holds := w.holds()
	setOwed(entry, queuedIDs(holds))
	w.run, w.open = "", nil
	if _, err := w.append(ctx, entry); err != nil {
		return err
	}
	for _, in := range holds {
		in.repeats = in.entry
	}
	return w.endInbox(ctx)
}

// holdNotes writes the notes now waiting as a [HeldNotesNS] entry, the
// whole set, an empty one included, unless it is the set the path's
// last such entry already holds.
func (w *writer) holdNotes(ctx context.Context, notes []agentturn.Note) error {
	data, err := heldNotesData(notes)
	if err != nil {
		return err
	}
	if w.heldNotes == nil {
		// Read once from the path, or nothing written yet: an empty
		// set needs no entry.
		last, err := heldNotesData(w.seededNotes)
		if err != nil {
			return err
		}
		w.heldNotes = last
	}
	if string(data) == string(w.heldNotes) {
		return nil
	}
	callID := ""
	if len(notes) > 0 {
		callID = w.heldCall(notes[len(notes)-1].CallID)
	}
	if _, err := w.append(ctx, &agentsession.CustomEntry{NS: HeldNotesNS, Data: data, CallID: callID}); err != nil {
		return err
	}
	w.heldNotes = data
	return nil
}

// endInFlight writes the response entry of the call in flight, if any,
// which ended without its response, and clears the in-flight state.
// The entry names the call by its request hash and the response ID the
// stream named, written failed with cause. The items it produced are
// left out of its own request context only: later requests hold them.
// A response an OutputGuard withheld a message of is not one of these:
// the loop raises its response_end.
func (w *writer) endInFlight(ctx context.Context, cause error) error {
	hash, inFlight, responseID, unhashed := w.pending, w.inFlight, w.inFlightID, w.unhashed
	latency, attempts := w.latency(), w.attempts()
	// The items the call completed before it was cut off go first, as
	// its output, named by the response the stream named, if any.
	unnamed, err := w.name(ctx, responseID)
	w.inFlight, w.pending, w.started, w.inFlightID, w.retries, w.unhashed, w.sentIDs, w.sentItems = false, "", time.Time{}, "", 0, nil, nil, nil
	if err != nil {
		return err
	}
	if !inFlight {
		return nil
	}
	if unnamed && responseID == "" {
		// Cut off before the stream named its response: the items
		// read as its input, and the record cannot rebuild its
		// request.
		hash = ""
		unhashed = &Unhashed{Reason: unnamedReason}
	}
	if err := w.noteUnhashed(ctx, unhashed); err != nil {
		return err
	}
	w.responses++
	w.lastCalls, w.incomplete = false, ""
	entry := &agentsession.ResponseEntry{
		ResponseID:  responseID,
		Status:      openresponses.ResponseStatusFailed,
		Error:       errorPayload(cause),
		RequestHash: hash,
		LatencyMS:   latency,
		Attempts:    attempts,
	}
	_, err = w.append(ctx, entry)
	return err
}

// endReason maps the loop's reason onto the format's cascade, with the
// loop's own reason as ref whenever the two differ and the error as
// ref for a failure or an interruption.
func (w *writer) endReason(e *agentturn.RunEnd) (reason, ref string) {
	switch e.Reason {
	case agentturn.ReasonDone:
		if w.incomplete != "" {
			// The last response ended incomplete for a reason the loop
			// does not stop on, which the format reads as aborted, so
			// the response's reason says why (#314). An answer cut at
			// the output limit is a stop of its own, below.
			return agentsession.ReasonAborted, string(w.incomplete)
		}
		return agentsession.ReasonDone, ""
	case agentturn.ReasonInputRequired:
		return agentsession.ReasonInputRequired, ""
	case agentturn.ReasonError:
		return agentsession.ReasonError, errText(e.Err)
	case agentturn.ReasonAborted:
		// The host asked for the stop, through Abort or its context.
		return agentsession.ReasonInterrupted, errText(e.Err)
	case agentturn.ReasonStopped:
		// The cause is the ref throughout: what stopped the run is what a
		// reader asks, whichever shape the segment has. A guard's error
		// says which guard and why, so it follows the cause, as an
		// error's text is the ref of a failure.
		cause := string(e.Cause)
		if e.Cause == agentturn.StopGuard && e.Err != nil {
			cause += ": " + e.Err.Error()
		}
		switch {
		case w.withheld || w.incomplete != "":
			// OutputGuard withheld the last response, written
			// incomplete, or the provider ended it incomplete, its
			// content filter or its output limit, which the format
			// reads as aborted whatever its calls: the run did not
			// finish what the model began (#314).
			return agentsession.ReasonAborted, cause
		case w.responses == 0:
			// A resume whose approved batch terminated, a refusal on
			// Resume, or a guard's stop before the run's first model
			// call: the segment has no response of its own. The format
			// reads it as stopped when it answered a call an earlier
			// run's model call made and left nothing on the path
			// pending, and as aborted otherwise.
			//
			// A resume reaches only the stopped side: Resume refuses a
			// partial answer, so a run of its that stops without calling
			// the model has answered every call that was pending. A
			// guard at BeforeTurn or BeforeModelCall that stops a run
			// before its first model call, having answered nothing,
			// reaches the aborted side, and so does a host driving
			// agentturn.Run itself through Handle, which ends a run where
			// it likes. The format's stopped step asks one further thing
			// that is not checked here, that the path's last response is
			// the one whose calls are being answered; no arrangement of
			// the loop's events can break that, since a call without an
			// output keeps the model from being called again.
			if w.answeredCall && !w.pendingOnPath() {
				return agentsession.ReasonStopped, cause
			}
			return agentsession.ReasonAborted, cause
		case w.lastCalls:
			return agentsession.ReasonStopped, cause
		}
		// A guard or a turn budget stopped a run whose last response
		// requested nothing, which the format reads as done.
		return agentsession.ReasonDone, cause
	}
	return string(e.Reason), ""
}

// pendingOnPath reports whether any call the writer knows of is still
// without an output. The format's stopped step reads every call on the
// path, not only the run's own, so a call an earlier run left
// unanswered keeps this one from reading as stopped.
func (w *writer) pendingOnPath() bool {
	for _, c := range w.calls {
		if !c.answered {
			return true
		}
	}
	return false
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// latency is the time since the call in flight was sent, in
// milliseconds, or zero when none is.
func (w *writer) latency() int64 {
	if w.started.IsZero() {
		return 0
	}
	if ms := w.rec.now().Sub(w.started).Milliseconds(); ms > 0 {
		return ms
	}
	return 0
}

// errorPayload is the wire form of err: the payload of an
// openresponses error, or a server_error carrying its message.
func errorPayload(err error) *openresponses.ErrorPayload {
	if err == nil {
		return nil
	}
	var oe *openresponses.Error
	if errors.As(err, &oe) {
		p := oe.Payload()
		return &p
	}
	return &openresponses.ErrorPayload{Type: openresponses.ErrorTypeServerError, Message: err.Error()}
}

// fold writes the compaction entry for an applied fold, or the failed
// fold entry for one that failed.
func (w *writer) fold(ctx context.Context, f compact.Fold) error {
	if f.Err != nil {
		// A request the recorder cannot hash still went out: the fold
		// failed all the same, and its entry is written without the
		// hash rather than not at all.
		call, _ := foldCall(f)
		data := FailedFold{Error: f.Err.Error(), TokensBefore: f.TokensBefore, Attempts: f.Attempts, FoldCall: call, Usage: f.Usage, OutputTypes: f.OutputTypes}
		if f.Requested {
			data.Requested, data.Instructions = true, f.Instructions
		}
		if f.PrefixHash != "" {
			data.Split, data.PrefixHash = f.Split, f.PrefixHash
		}
		raw, err := json.Marshal(data)
		if err != nil {
			return fmt.Errorf("session: encode failed fold: %w", err)
		}
		_, err = w.append(ctx, &agentsession.CustomEntry{NS: FailedFoldNS, Data: raw})
		return err
	}
	if f.Summary == nil {
		return errors.New("session: fold has no summary item")
	}
	split, placed, err := w.foldSplitOf(f)
	if err != nil {
		return err
	}
	if !placed {
		// The fold kept an item the path holds nowhere, or in more than
		// one place: a compaction naming a guess would drop or repeat
		// items on a resume. The record says a fold happened and the
		// requests after it, which the path cannot rebuild, carry no
		// hash; the run goes on.
		call, _ := foldCall(f)
		raw, err := json.Marshal(UnplacedFold{Reason: "the fold's first kept item is not one entry of the path", TokensBefore: f.TokensBefore, ResponseID: f.ResponseID, Model: call.Model, Budget: call.Budget})
		if err != nil {
			return fmt.Errorf("session: encode unplaced fold: %w", err)
		}
		_, err = w.append(ctx, &agentsession.CustomEntry{NS: UnplacedFoldNS, Data: raw})
		return err
	}
	// Taken while the path and the writer still stand before this fold.
	request, err := w.summaryRequest(ctx, f, split)
	if err != nil {
		return err
	}
	recorded := make(openresponses.Items, 0, 1+len(f.Pinned))
	for _, item := range append(openresponses.Items{f.Summary}, f.Pinned...) {
		r, err := w.sidecar(ctx, item)
		if err != nil {
			return err
		}
		recorded = append(recorded, r)
	}
	w.foldSet, w.foldSplit, w.foldSummary, w.foldPinned, w.foldRecorded, w.foldCanon = true, split, f.Summary, f.Pinned, recorded, nil
	w.foldCanon = make([][]byte, len(recorded))
	for k, item := range recorded {
		w.foldCanon[k], _ = canonicalValue(item)
	}
	// The items folded away are compared with nothing again.
	for i := 0; i < split && i < len(w.meta); i++ {
		w.meta[i].canon = nil
	}
	entry := &agentsession.CompactionEntry{
		FirstKept:    w.items[split],
		Summary:      recorded[0],
		Pinned:       recordedPins(f.Pinned, recorded[1:]),
		Config:       w.settings,
		TokensBefore: f.TokensBefore,
		Usage:        f.Usage,
		Request:      request,
		// A fold a host or a person asked for, with what it asked
		// the summariser to follow; never one the budget or an
		// overflow's retry forced (#306, agentsession#277).
		Requested: f.Requested,
	}
	if f.Requested {
		entry.Instructions = f.Instructions
	}
	// The fold's call, and what it was made under, on every fold: each
	// has a budget, and a model, the server's default one included
	// (#318).
	call, err := foldCall(f)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(call)
	if err != nil {
		return fmt.Errorf("session: encode fold call: %w", err)
	}
	entry.Unknown = map[string]json.RawMessage{FoldMember: raw}
	id, err := w.append(ctx, entry)
	if err != nil {
		return err
	}
	// The checkpoint writes what was in force whole: no entry before it
	// is named by a later keep, and no part that left force before it by
	// a later hash. The settings carry on from what a reader of the path
	// has at the checkpoint, which is the library's to say, so they are
	// read back from the session as the reader builds them.
	s, err := w.rec.store.Open(context.WithoutCancel(ctx), w.id)
	if err != nil {
		return fmt.Errorf("session: open after fold: %w", err)
	}
	cx, err := s.ContextAt(id)
	if err != nil {
		return fmt.Errorf("session: context at fold: %w", err)
	}
	w.settings = cx.Settings
	return nil
}

// foldCall names the model call a fold made: the model it was asked
// of and the budget it was made under, the hash of its request, when it
// has one, and its response ID. The hash is of the request as sent, inline
// media included, which is what a replay is given to compare. When the request cannot be hashed the
// call is returned without the hash, with the error.
func foldCall(f compact.Fold) (FoldCall, error) {
	budget := f.Budget
	call := FoldCall{ResponseID: f.ResponseID, Model: f.Model, Budget: &budget}
	if f.Request != nil {
		if call.Model == "" {
			call.Model = f.Request.Model
		}
		if f.Added == 0 {
			// A server's compaction, which is no response call: a replay
			// serves it by its place and has no hash to compare.
			return call, nil
		}
		hash, err := RequestHash(Canonical(*f.Request))
		if err != nil {
			return call, err
		}
		call.RequestHash = hash
	}
	return call, nil
}

// foldSplitOf returns the index into the items the writer wrote at which
// a fold's kept tail starts, and whether the fold can be placed at all.
// A fold that names its first kept item, as compact's does, is placed
// at its own index when the item is there, and otherwise at the one
// place the writer wrote that item, since a transform chained before
// the fold may have dropped or added items and the fold's index counts
// those; an item written nowhere, or in more than one place, the same
// value appended twice, is a fold the path cannot place. A fold that
// names no item is taken at its index, and one out of range is an
// error, as a transcript the recorder did not write.
func (w *writer) foldSplitOf(f compact.Fold) (int, bool, error) {
	if f.First != nil {
		if f.Split >= 0 && f.Split < len(w.values) && w.values[f.Split] == f.First {
			return f.Split, true, nil
		}
		if f.Split >= 0 && f.Split < len(w.values) && w.custom[f.Split] && equalJSON(w.values[f.Split], f.First) {
			// An item the filter hid, which the agent was seeded with
			// from a decoding of its own.
			return f.Split, true, nil
		}
		at, n := -1, 0
		for i, v := range w.values {
			if v == f.First {
				at, n = i, n+1
			}
		}
		if n == 0 {
			at = w.customCopy(f.First)
			return at, at >= 0, nil
		}
		return at, n == 1, nil
	}
	if f.Split < 0 || f.Split >= len(w.items) {
		return 0, false, fmt.Errorf("session: fold keeps the transcript from item %d, but the recorder wrote %d items", f.Split, len(w.items))
	}
	return f.Split, true, nil
}

// child links the session of a child run to this one. A run that was
// observed has its session already, and its link when the call was on
// the observer's context; its writer is released, unless the call
// returned while the child runs on, detached, whose writer is released
// at the child's own run end. One that was not observed gets a session
// holding only its items, and a detached one that was not observed has
// none to write yet.
func (w *writer) child(ctx context.Context, callID string, info agent.ChildInfo) error {
	r := w.rec
	running := info.Reason == ""
	if cw, ok := r.runs[info.RunID]; ok {
		if running && cw.run != "" {
			cw.detached = true
		} else {
			r.release(info.RunID, cw)
		}
		return w.link(ctx, cw.id, callID)
	}
	if running {
		return nil
	}
	if id := r.holdsRun(ctx, w, callID, info.RunID); id != "" {
		// A run of the child the record holds already, the end
		// agent.WithRecord returns for a call run again: nothing new
		// ran, and the call's session is linked again.
		return w.link(ctx, id, callID)
	}
	cw, err := r.newChild(ctx, w, childKey{call: callID}, false, info.Agent)
	if err != nil {
		return err
	}
	// The items are a transcript being copied, not a run being
	// watched: its outputs came from the child's own tools.
	cw.replay = true
	for _, item := range info.Items {
		responseID := ""
		if isModelOutput(item) {
			responseID = info.RunID
		}
		if err := cw.item(ctx, item, responseID, false, nil, ""); err != nil {
			return err
		}
	}
	return w.link(ctx, cw.id, callID)
}

// peek reads the session id without taking the store's hold of it,
// through agentsession.Reader when the store is one, as every store
// agentsession offers is, and through Open otherwise: for a session
// the recorder reads and may not write, whose hold would otherwise stay
// with this process until the store lets it go.
func (r *Recorder) peek(ctx context.Context, id string) (*agentsession.Session, error) {
	if rd, ok := r.store.(agentsession.Reader); ok {
		return rd.Read(ctx, id)
	}
	return r.store.Open(ctx, id)
}

// holdsRun returns the ID of the call's child session of w when it
// holds the run runID, and "" otherwise. It reads the session without
// a hold ([Recorder.peek]): one that does not hold the run is about to
// be written, and the writer that does opens it.
func (r *Recorder) holdsRun(ctx context.Context, w *writer, callID, runID string) string {
	if runID == "" {
		return ""
	}
	id := r.callChild(w.id, callID)
	s, err := r.peek(context.WithoutCancel(ctx), id)
	if err != nil || s.Leaf() == "" {
		return ""
	}
	runs, err := s.Runs(s.Leaf())
	if err != nil {
		return ""
	}
	for _, run := range runs {
		if run.RunID() == runID {
			r.addChild(id)
			return id
		}
	}
	return ""
}

// link writes the subsession link for callID once.
func (w *writer) link(ctx context.Context, childID, callID string) error {
	if w.linked[callID] {
		return nil
	}
	if _, err := w.append(ctx, agentsession.NewSubsessionLink(childID, callID)); err != nil {
		return err
	}
	w.linked[callID] = true
	return nil
}

// isModelOutput reports whether an item can only have come from the
// model, so a replayed child transcript can mark it as response output.
func isModelOutput(item openresponses.Item) bool {
	switch v := item.(type) {
	case *openresponses.Message:
		return v.Role == openresponses.RoleAssistant
	case *openresponses.FunctionCall, *openresponses.ReasoningItem:
		return true
	}
	return false
}

// append writes e through the store's [agentsession.Writer] when it
// has one, and through Append otherwise. Write also returns the
// store's [agentsession.Result]: whether the caller must reopen the
// session, whether the append was durable, and which references the
// store could not resolve. Append returns only the entry's ID.
//
// A Reopen in the result is a durable append whose session the store
// could not bring in step: the recorder opens the session again at
// once, or, when that fails, before the next entry, which fails with
// it.
//
// Durable is not read. A header that names dispatch in its records,
// as [Start]'s does unless the caller sets Records, promises a reader
// that a dispatch is durable before its side effect, and the jsonl
// and cas stores make an entry of a type the header names durable
// before they acknowledge it, whatever their sync policy. Under a
// header that does not promise dispatch records the format asks for
// no such durability, and a lazy store may acknowledge one lazily.
// False is also what a store reports that does not say, such as a
// remote server over a store without a Writer, so it cannot be told
// from a lazy append, and refusing on it would refuse durable ones.
//
// Unresolved is not read either. What the store could not resolve is
// in the entry as the host or a tool gave it, such as an item's
// sidecar media reference, and is the host's to supply; the append
// stands.
func (w *writer) append(ctx context.Context, e agentsession.Entry) (string, error) {
	if w.rec.closed {
		return "", fmt.Errorf("session: append %s: %w", e.EntryType(), ErrRecorderClosed)
	}
	if err := w.reopen(ctx); err != nil {
		return "", fmt.Errorf("session: append %s: %w", e.EntryType(), err)
	}
	var res agentsession.Result
	var err error
	if wr, ok := w.rec.store.(agentsession.Writer); ok {
		res, err = wr.Write(ctx, w.id, e)
	} else {
		res.ID, err = w.rec.store.Append(ctx, w.id, e)
	}
	if err != nil {
		return "", fmt.Errorf("session: append %s: %w", e.EntryType(), err)
	}
	id := res.ID
	w.appends++
	noteSpawn(w.spawns, e)
	if res.Reopen {
		// The append happened; a failed reopen is the next entry's.
		w.reopenOwed = true
		_ = w.reopen(ctx)
	}
	// The format reads a segment holding a function call output or a
	// decision as one that answered a call, which is the shape its
	// stopped step asks for; this is that test, taken as the entries
	// are written rather than by reading the segment back.
	switch v := e.(type) {
	case *agentsession.DecisionEntry:
		// A withdrawal is no decision: the format reads the call as it
		// was before the dispatch it withdraws.
		if !v.Withdrawn {
			w.answeredCall = true
		}
	case *agentsession.ItemEntry:
		if out, ok := v.Item.(*openresponses.FunctionCallOutput); ok {
			// A late output after the call's own answers nothing.
			if _, late := agentsession.LateOf(out); !late || !w.answeredBefore(out.CallID) {
				w.answeredCall = true
			}
		}
	}
	return id, nil
}

// answeredBefore reports whether the path held an output of the call
// before the entry being appended: the call record is updated after the
// append, so it still says what the path held before it.
func (w *writer) answeredBefore(callID string) bool {
	c := w.calls[callID]
	return c != nil && c.answered
}

// reopen opens the session again when an append left it owed, and
// hands the root's to the host.
func (w *writer) reopen(ctx context.Context) error {
	if !w.reopenOwed {
		return nil
	}
	s, err := w.rec.store.Open(context.WithoutCancel(ctx), w.id)
	if err != nil {
		return fmt.Errorf("reopen session %s: %w", w.id, err)
	}
	w.reopenOwed = false
	if r := w.rec; w == r.root {
		r.current = s
		if r.reopened != nil {
			r.reopened(s)
		}
	}
	return nil
}

// configDelta returns the config entry that takes prev to next, nil when
// they are equal, or full (a replace entry) when the change cannot be
// expressed as a delta: a model being cleared, a tool list replay
// cannot rebuild in the request's order, or a delta that would be
// larger than the replacement. Replay removes tools by name, so a list
// with two tools under one name, or a nameless tool (a built-in such as
// web_search) after the first tool out of place, is written as a
// replace; any other tool list change is a delta (see toolDelta).
// parts, when set, are the parts next's instructions are composed of,
// and the instructions change is written as the parts that moved, and
// the change is a delta whatever its length, since a replace would
// start the parts afresh and cost a later hand-back their hashes;
// otherwise it is the joined string, and parts on the path whose join
// is unchanged are left in place. omitted is what the host left out:
// settle writes it, whole on a replace and as what moved on a delta,
// so each is sized carrying it.
func configDelta(prev, next agentsession.Settings, full *agentsession.ConfigEntry, parts []agentsession.InstructionPart, omitted []agentsession.OmittedPart) *agentsession.ConfigEntry {
	if len(parts) == 0 {
		// The string is what is compared: parts in force that join to
		// the same text still describe it.
		prev.InstructionsParts = nil
	}
	// What was left out reaches no request, and settle writes it, as it
	// does the omit setting, which no request carries.
	omittedDelta := prev.OmittedDelta(omitted)
	prev.InstructionsOmitted = nil
	prev.Omit = agentsession.Omit{}
	if equalJSON(prev, next) {
		return nil
	}
	if next.Model == "" && prev.Model != "" {
		return full
	}
	d := &agentsession.ConfigEntry{}
	if !equalJSON(prev.Tools, next.Tools) {
		d.ToolsAdded, d.ToolsRemoved = toolDelta(prev.Tools, next.Tools)
		// Replay appends added tools after the kept ones, and the hash
		// of the stored path depends on the request's tool order;
		// toolDelta adds enough to reproduce it, and this guards that.
		if !equalJSON(prev.Apply(d).Tools, next.Tools) {
			return full
		}
	}
	if next.Model != prev.Model {
		d.Model = next.Model
	}
	switch {
	case len(parts) > 0:
		if pd := prev.InstructionsDelta(parts); pd != nil {
			d.InstructionsParts = pd.InstructionsParts
		}
	case next.Instructions != prev.Instructions:
		s := next.Instructions
		d.Instructions = &s
	}
	if !equalJSON(prev.Reasoning, next.Reasoning) {
		rc := next.Reasoning
		d.Reasoning = &rc
	}
	if !equalJSON(prev.Text, next.Text) {
		tc := next.Text
		d.Text = &tc
	}
	for k, v := range next.Extra {
		if p, ok := prev.Extra[k]; !ok || !equalJSON(p, v) {
			if err := d.SetExtra(k, v); err != nil {
				// v is raw JSON that already decoded once; it cannot fail
				// to re-encode, so a full replace is the safe fallback.
				return full
			}
		}
	}
	for k := range prev.Extra {
		if _, ok := next.Extra[k]; !ok {
			d.ClearExtra(k)
		}
	}
	if equalJSON(d, &agentsession.ConfigEntry{}) {
		return nil
	}
	if len(parts) > 0 {
		// A replace starts the path's parts afresh, so a later
		// hand-back could no longer name them by hash: with parts in
		// play, length alone is no reason to replace (#235).
		return d
	}
	dl, fl := *d, *full
	dl.InstructionsOmitted = omittedDelta
	if len(omitted) > 0 {
		fl.InstructionsOmitted = omitted
	}
	if jsonLen(&dl) >= jsonLen(&fl) {
		return full
	}
	return d
}

// toolDelta returns the tools a delta from prev to next adds, in next's
// order, and the names of prev's tools that next lacks, in prev's
// order. Replay removes each added tool by name and appends it after
// the tools kept, so added is every tool of next from the first one
// that does not already stand where replay leaves it: a tool that is
// new, defined differently under the same name, or kept out of prev's
// order. A tool inserted mid-list is added with the tools that follow
// it, and a tool moved to the end is added alone.
func toolDelta(prev, next openresponses.Tools) (added openresponses.Tools, removed []string) {
	at := make(map[string]int, len(prev))
	for i, t := range prev {
		at[agentsession.ToolName(t)] = i
	}
	after := make(map[string]bool, len(next))
	last, moved := -1, false
	for _, t := range next {
		name := agentsession.ToolName(t)
		after[name] = true
		if !moved {
			i, ok := at[name]
			if ok && i > last && equalJSON(prev[i], t) {
				last = i
				continue
			}
			moved = true
		}
		added = append(added, t)
	}
	for _, t := range prev {
		if name := agentsession.ToolName(t); !after[name] {
			removed = append(removed, name)
		}
	}
	return added, removed
}

// jsonLen is the encoded size of v, or zero when it cannot be encoded.
func jsonLen(v any) int {
	data, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(data)
}

// equalJSON reports whether a and b encode to the same JSON value. It
// compares their canonical form, the JCS one the request hash is taken
// over, not their bytes: an object's members match by name in any
// order and a number matches however it is written, so a tool whose
// raw parameters a content-addressed store hands back canonicalised,
// its keys sorted and a 1.0 written 1, is the tool the loop sent.
func equalJSON(a, b any) bool {
	ca, okA := canonicalValue(a)
	cb, okB := canonicalValue(b)
	return okA && okB && bytes.Equal(ca, cb)
}

// canonicalValue is v encoded and put in canonical form.
func canonicalValue(v any) ([]byte, bool) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, false
	}
	out, err := canonicalJSON(data)
	return out, err == nil
}
