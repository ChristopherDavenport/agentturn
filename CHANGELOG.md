# Changelog

All user-visible changes to this library. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
uses [Semantic Versioning](https://semver.org/); before v1.0.0 minor
versions may break the API.

## v0.0.74 - 2027-01-02

### Added

- `session`: `Recorder.Close` ends a recorder's writing, for a host that opens
  one for a turn and lets the session go after it. A write afterwards, from a
  task that kept the turn's context for one, fails with `ErrRecorderClosed` and
  reaches the store in no form, and a question that cannot be recorded is not
  asked. A run in progress is not ended for it: the agent's own fails at its
  next event and the next `Resume` closes it as cut, and a child's is not
  failed, so its tools can still run with nothing on the record.
- `session`: `ReadLeft` gives what a record leaves to do at its leaf, for a
  host that reads a session without resuming it: the last run and whether it
  is open, was cut or had said all it had to, the pending calls, the inputs
  owed and the tasks not over. A record with a run open reads as it will once
  `Resume` has closed it. `ReadLeft` and `Left` are experimental, as
  `OpenTask` is: they carry the tasks of agenttool RFC 0002, a draft.

### Changed

- `front/a2a`: a run that failed or was aborted, and left calls without an
  output, is followed by one more run of the same agent, which answers them.
  Whoever counts runs or listens to events sees one more after a cut one: a
  `RunStart` from a resume, an output for each such call, and a `RunEnd` that
  is stopped (`StopRefused`), under the same trigger as the run that was cut.
  It calls no model and no tool, and asks neither `BeforeToolCall` nor
  `BeforeRelease`. A record has it as a run of its own, with a decision for
  each call, made by `policy`: `answer` for one that had been handed to its
  tool, `reject` for one that had not. The A2A caller sees nothing of it.

### Fixed

- `front/a2a`: a failed or aborted run dropped every call that had no output
  from the conversation, one that had been handed to its tool too, so at the
  next message the agent heard nothing of it and could do it again; after a
  response cut off it heard neither the calls nor the note v0.0.73 added. The
  calls are now kept. One that had been handed to its tool is answered with
  `OutcomeUnknown`'s words, one that had not with "Error: this call was cut off
  before it reached its tool; it did not run.", and the notes that waited on
  them follow the outputs. A record that refuses the run above, or hangs on it
  for more than 5 seconds, leaves the conversation with the same outputs and
  the record possibly without them.
- An approval's arguments were lost when the call did not reach its tool. A
  person approved a call with their own arguments (`ApproveWith`), or one a
  hook had rewritten and held, and the process died or the run was aborted
  before the dispatch: the call was pending with the model's arguments, and
  the next resume ran those if the hook then allowed them. It now stays
  pending with the arguments approved (`PendingCall.Args`), which is what
  `BeforeToolCall` is shown and what an allow runs. A hook's rewrite of a
  call nobody was asked about is made again, as before. A session an earlier
  release wrote reads the same way, so a hook that rewrites may now be shown
  arguments it had rewritten itself when it held the call: its rewrite has
  to be safe to make twice. Arguments given to `ApproveWith` without saying
  who decided (`Answer.WithBy`) are not kept over a death.
- `session`: a call the record refused could still run. A process that
  stopped between the `reject` and its output left the call refused on
  the record, and an agent that had held it before the refusal could
  approve it: the tool ran, and no dispatch was written for it. The
  recorder now refuses the dispatch with `agentsession.ErrCallRejected`,
  so the tool does not run and the run ends with that error.

## v0.0.73 - 2027-01-02

### Fixed

- A response cut off part way, by a stream that failed, by the provider
  ending it as failed, or by a process that died while it was being
  written, was taken for the whole of it: the calls it had completed could
  be run, and the model heard nothing of any it had not got to. The model
  is now told once, after the outputs of those calls, that it may have
  asked for more and to call again what is still needed.
  `session.Resume` and `a2arecord.Recover` say it for a process that
  died. An aborted response gets none. Neither does one cut after a
  message and before its first call, nor, after a death, one whose stream
  never named it: these are not covered. A session an earlier release
  already resumed gets none.
- What a record and a transcript hold changes with it: the note is a
  developer message, held as any note is (`PendingCall.Notes`, a
  `notes_held` event before the response's end), so a session has an
  `agentturn:held_notes` custom entry before the failed `response` entry
  and, once the calls have outputs, the message as an item.

## v0.0.72 - 2026-12-31

### Fixed

- `session`: `Recorder.Redeliver` of a steer `Recorder.Requeue` had just
  handed the same agent queued it a second time and wrote a second `queued`
  entry, so the model read the message twice. It happened when the agent
  waited on an approval, and so had already reported the steer: a message
  sent into a `front/a2a` task that then asked for approval could reach the
  model twice on the answer. A steer `Requeue` handed back is now the
  agent's whether or not it has reported it. v0.0.71 introduced this, when
  such an agent began to report queued input at once.
- `Agent.Config` read the configuration without the lock `Agent.SetConfig`
  writes it under, a data race when a host read it on one goroutine while
  another changed it between runs. It is now safe to call from any
  goroutine.

## v0.0.71 - 2026-12-31

### Changed

- Experimental: after any other error, `agenttool.ErrTaskDetached`
  too, `ResumeTask` returns as before, lists the task as working, and asks the
  tool for it again in the background, after a second and then twice as long
  each time, at most 30 seconds apart, for five minutes. Found, it is the task
  it was. Not found in that time, it is lost, saying that it could not be found
  again and may still be running at its owner. Its state's message carries the
  latest error. `Agent.WaitForTasks` waits for it, so it may take those five
  minutes. `CloseTasks` leaves it for the next resume; `CloseTasksFunc` records
  it as cancelled when `ends` says so, though its owner was not told. A tool may
  be asked for one task more than once, and should write its started record only
  once it has the task.

### Fixed

- `session`: a recorder that resumed or rewound a session whose fold left no
  `config` entry in the context wrote the whole configuration again on its
  first run, the instructions and every tool definition, though nothing had
  changed. It looked for a config entry in the context rather than on the
  path. A change made just then is now written as a delta, and a switch of
  model records `reasoning: other_models` where it listed the items left out.
- `session`: with a `Config.Filter` that keeps `function_call` items from the
  model, a process that stopped before a call's output, or a call held for
  approval, left a session that could not go on: the agent seeded with
  `AgentOptions` held the call as pending, `Pending` and `ReplayAnswers` did
  not list it, and `Resume`, `Prompt` and `Continue` all refused. They list it
  now, as unknown, and `ReplayAnswers` answers it with the outcome unknown
  and never runs it again, whatever its tool says of replay: the record holds
  no dispatch and no decision of a kept call, since each names a
  `function_call` item. So after a restart a person is not asked again about a
  kept call that was held for them, and the model reads that its outcome is
  unknown. `Pending` no longer lists a call whose output the filter kept, and
  `OwedNotes` reads the same calls as `Pending`.
- `session`: a process that stopped between a response's items and its
  `response` entry left a record with no entry for that response. `Resume`, and
  `ChildRecord` for a child's session, now write the failed `response` entry a
  live failure of the call leaves, before the run's end, with no request hash,
  its error saying why. The transcript and the pending calls are as they were.
  A session an earlier release closed stays as it is.
  The docs no longer say the context algorithm strips a failed response's items:
  they are left out of that response's own request context only.
- `session`: a process that stopped between a run's end and the queued
  entries written again after it lost those inputs, and the record read as if
  they had been declined. The end now names them, and `Resume`, and
  `ChildRecord` for a child's session, write the missing ones. A record an
  earlier release left this way stays as it is.
- `session`: an input dropped through `Recorder.Control`'s `DropQueued` while
  its `queued` event was being delivered was written as queued again, so the
  session owed it, and a resume handed it back to the agent.
- A process that died between a task's two writes, its ended record and its
  late output, or while the output waited in memory, lost a result that the
  task's owner, an MCP server or a remote agent, still had: the record said
  ended, so no resume asked for it. For a task of another owner whose tool
  resumes tasks, the ended record is now written once the late output is on
  the record: after every subscriber has taken its `queued` report, or after
  `Config.RedeliverLate` has returned. A death before that leaves the task
  open, to be found again; a death after it leaves the output held, and
  `session.Resume` writes the ended record from it, without asking the owner
  and without delivering twice. `OpenTasks` and `OpenOffPath` do not list
  such a task.

  **A host has to check this:**
  - the ended record of such a task may follow its late output, so a reader
    of records takes a held late output, too, to mean the task is over;
  - while the output waits in memory, as after a terminating result, the
    record reads the task as open, and a process that dies then finds it
    again;
  - a late result dropped before anything wrote it, or whose report a
    subscriber failed, leaves the task open, so the next resume delivers it;
  - a `RedeliverLate` that returns nil before the input is written loses the
    order;
  - without a subscriber or `RedeliverLate`, and for the agent's own tasks
    and tools that resume none, the records are written as before.
- `session`: a task's result is no longer lost without a word when the
  process dies after the task's ended record and before its late output was
  written, between the two writes or while the output waited in memory:
  the record read the task as over, so no resume looked for it.
  `Resume` now queues, once, a late output for the call saying that the task
  ended, with the record's reason, and that its result did not reach the
  conversation. It claims no cause, its late status is the one the reason
  names, and it starts no run: `Requeue` counts it and does not set `deliver`
  for it. A session that already holds such a gap is told of it once, at its
  next resume; one recorded before v0.0.56 only of its calls that have no
  output.

  The record cannot tell some cases from a death, so these are **reported
  though nothing died**, once each:
  - a task whose owner answered the close's cancel as failed or lost;
  - a result dropped with `DropQueued` while it waited after a terminating
    result, where nothing had written it;
  - a task a host ended with a record of its own, as one telling another agent
    of the result does.
- An input the agent accepts while it is idle with calls pending, as while
  an approval waits, is reported as `queued` at once and not at the next
  run's start, so a recording host has it on record: a background task's
  result, a message steered or delivered to the agent itself, an event. A
  process that died during an approval lost them; a task's result came
  back as one that "did not reach this conversation". An idle agent with
  nothing pending, or with no subscriber, is as before.

  **A host has to check this:** `WaitForTasks`, and `WaitForWatches`
  through it, may now return an error that is not its context's, the one a
  `queued` report failed with. It does not mean that work is still running.

  What a subscriber sees while the agent waits:
  - `queued` with no run ID, under the values of the last run's context,
    not the accept's, and under a background context before the first run;
  - a run it starts from it with `Prompt`, `Continue` or `Resume` blocks
    for ever, as from any event that comes while the agent is idle;
  - a report it fails ends the next run at its first event, with
    `run_end`, no `run_start` and the calls still pending. The error is
    forgotten when no call is pending or the subscriber unsubscribes;
  - `WaitForTasks` returns once the reports are made, so it may wait on a
    subscriber, and returns the error of one that failed. Called from a
    subscriber with a context of its own it waits on itself.
- A subscriber that fails on a `queued` report no longer costs the reports
  behind it, which were dropped, their items then taken by a run with no
  entry on record. They are made now, and only the one that failed is not
  made again: the agent does not report it again, but `session`'s recorder
  writes it with its next queued write. `run_end` is delivered when a report ahead of it fails, where
  no subscriber got it; a report that fails after a run's last turn, with
  calls pending, ends the next run rather than being dropped. An item
  `DropQueued` takes while earlier reports are made is not reported.
- `Agent.ResumeTask` recorded a task as lost on any error of the tool, so
  one failed connection as a session was resumed ended a task that was still
  working. Only an error wrapping `agenttool.ErrTaskLost`, a tool that does not
  resume tasks and a tool the agent no longer has lose it at once now.
- `tools/a2a`: the tool's `ResumeTask` returned
  `agenttool.ErrTaskLost` for any failure to read the task, such as an agent
  that could not be reached. It does so now only when the agent answers that it
  does not have the task, or the record names none; any other error comes back
  without it, in the same words.

## v0.0.70 - 2026-12-29

- Added (`front/a2a`): `OpenFileStore`, a `ConversationStore` in files of one
  directory for a program that serves again after it stopped. A conversation
  whose file a disk left empty or cut short begins anew, the file kept beside,
  its name ending `.unreadable` (`.unreadable-2` and so on after it: none is
  written over). It keeps the
  transcripts, the calls put to a caller, the task each conversation waits on,
  the owners, the ID of the session that records each (`Session`, `SetSession`)
  and the tasks, so that a caller finds its task, and can answer it, after a
  restart. A task that was under way is then served as failed, and `Recover` has
  its conversation go on from the turn that was cut, as the session's record has
  it. One store at a time holds a directory, by a Unix file lock. It opens the
  directories dax v0.0.118 wrote.
- Added (`front/a2a`): `Server`, an executor served until a program stops:
  `NewServer`, `Mount` of the endpoint (`ServerPath`) and the card, both behind
  the authenticator it requires, and `Close`, which refuses new work, ends the
  runs with the cause `ErrServerClosed` and returns once their records are let go
  of and their tasks' last statuses are saved, so that the stores can be closed.
  `Executor` has the method `Cleanup`, which a2a-go calls, for that. The card names the origin a request reached, or `ServerOptions.URL`, which
  `CheckURL` checks.
- Added (`session`): the package `a2arecord`. Its `Recover`, called before a
  `front/a2a` server over a `FileStore` serves, has a conversation whose turn
  was cut by a kill go on from what its session's record has of it, each call
  that was cut answered with `CutText`. Nothing is taken from a session that
  holds a run which is not its caller's, a person's who resumed it say, ended
  or not: the error names the conversation. The `session` module requires
  `front/a2a` for it; a program that imports `session` alone builds nothing of
  A2A.
- Changed (`front/a2a`): `Executor.RequestHandler` keeps the tasks with the
  conversations when their store has a method `Tasks() a2asrv.TaskStore`. An
  `a2asrv.WithTaskStore` among its options goes before that.
- Changed (`front/a2a`): `Executor.RequestHandler`'s handler answers a cancel once
  the task is canceled, also when the caller has hung up. The cancel took effect
  before too.
- Fixed (`front/a2a`): an `Escalated` read back from JSON had the arguments
  `null` when the decision had not rewritten them, and the call, once approved,
  ran with those.
- Fixed: what a person says with an approval, or answering a question while a run
  goes on, was not known as theirs, so a compaction could drop it. Such a note
  now carries a trigger (`Note.Trigger`, its `item_end`): the `Resume`'s, or the
  run's when that is the person's or an A2A caller's, or `human` when the answer
  names a person on another run. What a policy or another model says has none, as
  before.
- Fixed: the late result of a task cancelled by an abort or by the host gave the
  reason alone (`aborted`) and dropped what the task's owner said of its end, that
  some of its work goes on, say. It gives both now, `aborted: <the owner's words>`,
  in the late output, its frame and the ended record. The owner's words are
  made one line and cut at 300 bytes.
- Fixed (`front/a2a`): a cancel that came between a task's answer, already on the
  record and in the conversation, and the task's `completed` said that the task
  was canceled. The task completes, and the caller gets
  `a2a.ErrTaskNotCancelable`, as one whose cancel comes a moment later does.
  One that finds the run just before stands: the task says canceled and nothing
  after it, where it could go on to say `completed` or `failed`.
- Fixed: under `Config.AskTaskQuestions`, an answer that ended its task could
  be cut off by that end before its own reply was in, and the model was told that
  it "did not reach the task: the question was withdrawn", what the person said
  with it included, though the task had taken it. An answer on its way when its
  task ends has half a second more.
- Added: the started record of a task of another owner, an MCP server's say, has
  the task's ref (`agenttool.TaskRef`), as that of the agent's own tasks had. A
  session resumed after its harness was killed gives it back to the call's tool
  (`Agent.ResumeTask`), which can then end the process that was left running.
- Added: the package `tools/tasks`: the tools `tasks`, `task_output` and
  `task_cancel`, with which a model lists, reads and stops the tasks its calls
  handed back. `Tools` takes a function that gives the tasks: `Of(agent)`, or a
  harness's own list, with other agents' tasks and those that ended. With it, the
  words that tell a model how to wait for a task (`Started`), and those that write
  what a task's owner chose into a model's text (`ID`, `Short`, `Work`, `Status`).
  Experimental, as tasks are.

## v0.0.69 - 2026-12-30

- Added: `Config.BeforeRelease`, which reads the answers to calls that waited on
  someone before the calls run and returns the ones to go on with, so a harness
  whose rules changed meanwhile can refuse a call that was approved, or one held
  beside it. `Agent.Resume` calls it, and `Ask` after an accept, a nested call's
  and a sub-agent's among them. Without it an approved call runs as it was
  decided, as before. RFC 0001 draft 0.12.
- Fixed (`front/a2a`, `tools/agent`): under `WithEscalation`, and
  `WithAskParent`, an approval ran a call that the rules had come to deny while
  it waited, and released the calls held beside it. With a `BeforeRelease` on the
  agent the rules in force when the answer arrives decide. The hook must answer
  the held calls itself: both leave them to it. When it fails, nothing runs: a
  task goes on waiting for the same answer, its status saying
  `a2a.UndecidedText`, and the hook's error, which `Resume` returns under the new
  `ErrNotReleased`, goes to the a2a SDK's log and not to the caller.
- Fixed: two `Agent.Resume` calls at once could both run a call that both
  approved. The one that comes second, when the calls were answered or changed
  after it read them, returns `ErrNotPending` and runs nothing.

## v0.0.68 - 2026-12-29

- **Breaking.** The module requires Go 1.26 (was 1.25), as openresponses
  does from v0.0.28. A module that requires this one has to declare Go 1.26
  too.
- Dependencies: agentsession v0.0.50, up from v0.0.49; agenttool,
  agenttool/mcpclient and agenttool/mcpserver v0.0.52, up from v0.0.51;
  openresponses v0.0.28, up from v0.0.27.

## v0.0.67 - 2026-12-27

- Fixed: a task that ended as `Agent.CloseTasks` closed the session could be let
  go of as one still running, so its end was not on the record and a resumed
  session looked for it and called it lost. Its end is recorded as it was, and
  its late result is queued without starting a run (`Config.RedeliverLate`),
  where it was dropped: the resumed session's first run is given it. So is a
  result that was waiting for `Agent.WhileIdle` to return. A task the close
  itself cancels still tells nobody, unless it completed first.
- Changed: `Agent.CloseTasks` waits, until its context is done, for the end of a
  task of another owner that the agent had cancelled before, an aborted run's.
  Before, it left the task's started record open. One whose owner refused the
  cancel is left running and returned, as is one that has not ended in time. A
  host closes with a deadline: under a context without one, a task whose owner
  took the cancel and never ends it is waited for without end.

## v0.0.66 - 2026-12-28

- Added (`session`): an event's item names in `from_link` the link of the agent
  whose words it gives, by the URL and task of a2a-mcp's record, and so does the
  output of a call that read or cancelled the work another call began. It does
  whether or not the record has origins, so an agent elsewhere, which gives
  none, is traced to its link too. A record that says no more than that is no
  longer kept as a custom entry. The trigger of such an event names the URL and
  the task as its member `callee`.
- Added (`session`): a compaction records the request that wrote its summary
  (agentsession RFC 0001, format 0.28), so a reader rebuilds it from the path and
  `Session.Verify` checks it: its settings, the summary prompt, and as `omit` the
  items left out and the outputs and images sent as a placeholder. What the
  summariser's adapter sent in place of items is written as `presentation`
  entries before it. A request the path does not rebuild has no hash, and the log
  names the first item that differs: a hook added an item or rewrote one, a
  placeholder replaced part of a pinned item, or a quarantine had the transform
  fold again what an earlier compaction stands for. Nor has a server's
  compaction of an event no presentation in force says the form of, since its
  answer does not say what was sent.
- Added (`compact`): `Fold` says all that its summary's model was asked:
  `Added`, how many items at the end of `Request`'s input the transform added
  (the summary prompt), and `Presented`, what the adapter says it sent in place
  of items. `New` reports its `Request` too, which was nil, and
  `WithCompactRequest` edits what it sends, as `WithRequest` does for `NewLocal`.
- Changed (`compact`): a fold's request holds the event items themselves and
  offers their frames, as the loop's requests do, where the frames stood in
  their place before. The model reads the same, but `session.FoldCall`'s
  `RequestHash` is now of the event items. So in a recording made before, a fold
  whose range holds an event has a hash no replay of it matches: agenteval's
  strict replay reports such a fold as diverged. Every other fold's hash is what
  it was.
- Changed (breaking, experimental): `EventOffers` is in the place of
  `FrameEvents`: it returns the offers of the frames, by position, and leaves
  the items as they are. It takes the host's frame itself, so `FrameOption` and
  `FrameWith` are gone.
- Changed (breaking, `session`): a record of the agent a call reached becomes a
  link only for the tools the host names, with the new option
  `WithCalleeTools`; the default is none, and the record is then a custom
  entry. A host that uses `tools/a2a` passes the name of each such tool to
  `Start`, `Resume` and `New`, or its sessions say no longer where delegated
  work went. Before, a record of the namespace `agentturn:a2a_callee` became a
  link whoever sent it, and an MCP server sends records of any namespace: any
  configured server could write a link of its choosing into the session.
- Added (`session`): a2a-mcp's record of the agent a call reached
  (`a2a-mcp:reached`) becomes the call's link too, and one with `cancel`
  `sent` the notice naming that link, for the tools `WithCalleeTools` names.
  A cancel that is a call of its own, as `agent_cancel` is, names the latest
  link to the task of any call.
- Added (`session`): the entry that carries an agent's words names in `parents`
  where the agent wrote them: the output, the late output or the event, from the
  origins a2a-mcp's record gives. Only the recorder decides: the session must be
  one a spawn link on the path names, hold the entry, and hold an input this
  session sent, as `front/a2a`'s `WithOrigins` writes on its trigger, by the very
  call or by one linked to the same URL and task. So an agent elsewhere that
  learned the IDs cannot have its words read as those of an agent the host made.
  An event of a watched source, which names no call, is of the call linked to the
  URL and task its record names.
  An origin it cannot
  verify is kept in a custom entry of the call, `a2a-mcp:reached` with `origins`
  and no `relation`. A reader of the cost of such a child needs agentsession
  v0.0.49, whose `DelegatedWork` counts it over every entry `parents` names and
  its resume leaf; an earlier one counts it to the first entry named.
- Added (`front/a2a`): `WithOrigins`: over the connections the host says so of,
  the two sides tell each other where their words were written, as `MetaOrigin`
  (`agentturn.origin`) on a message or an artifact. The agent's artifacts, what
  it `Tell`s and its status carry the session and entry, found through the
  `Entries` that `ContextWithEntries` puts on `RecorderFor`'s context, which
  `session.Recorder` is. A caller's session and call are kept on the trigger of
  its message, with the A2A task, as `session`, `call` and `task`. Without the
  option none is sent and a caller's is dropped. It says nothing of who may
  decide an approval, which stays `WithChosenBy`.
- Changed (`front/a2a`), behaviour: of several messages the model writes before a
  tool runs each is the message of a working status of its own, with its own
  origin, as each answer is an artifact of its own. They were joined in one. A
  caller that reads the task rather than its stream sees the last as the status
  and the others in the history.
- Added (`session`): `Recorder.Judged` writes that another session judged this
  one, or an entry of it, as the `judged_by` link, where `Annotate` writes its
  entries.
- Fixed (`front/a2a`): a message is under a trigger of kind `a2a` with no
  authenticator too. It took the trigger of the context the handler was called
  with, so a program that serves an agent in its own process and calls it
  directly, under a context saying that a person typed something, had the
  agent's session say that a person wrote what another agent did, to a steer as
  well. `HandlerRoundTripper` and a socket carry no context and were not
  affected. A host whose caller is the person's own client says so on the
  context its `RecorderFor` returns.
- Added: the record an emitter puts beside an event (agenttool's
  `EventOccurrence.Record`) reaches the recorder, as the member `record` of the
  event's trigger, which `session` takes off and writes as a record of the
  emitting call. No frame shows it.
- Fixed (`front/a2a`): a cancel that comes as a run ends is not lost. A task that
  had just asked its caller for something could answer a `tasks/cancel` with "task
  cannot be canceled" or "queue is closed" and go on waiting, since a2a-go hands a
  cancel to a run it has not let go of and answers with that run's end; the
  handler `Executor.RequestHandler` builds asks again, a few times at most, and
  the task ends canceled; an error says that it did not. A host that builds its handler with `a2asrv.NewHandler` does not have
  this and should use `RequestHandler`.
- Fixed (`front/a2a`): a cancel that came once a run had stopped for its caller's
  answer, and before the run was let go of, answered canceled and left the calls
  unanswered in the conversation, whose next message was then asked for them
  again. `Executor.Cancel` waits for the run to let go and settles them.
- Fixed (`front/a2a`): the agent of a task that was canceled, or ended, runs no
  more. Background work of its that ended in that moment had its late result
  start a run nobody followed or stopped, which asked the model and could call
  tools after the cancel was answered.
- Changed (`front/a2a`, `session`), behaviour: a fold of a served agent keeps its
  caller's messages word for word, by the code, the bound and the total that keep
  a person's: whom an agent works for is its caller, as the person is the main
  agent's. After a dozen folds the brief was in no request. `PersonMessages` names
  them, those that came under a trigger of the new kind `TriggerA2A`, which
  `front/a2a` puts on what it makes of a caller's message, a steer's too; not a
  late result, an event, a note, or what a host or a hook adds. The set goes on
  to the conversation's next task and through a hand-off, but for a message the
  host said too in the same words, which is nobody's. After a restart
  `TranscriptMarks` and `AgentOptions` name them, and `Recorder.Attach` does to an
  agent seeded from a store beside the record. What the record says of such a
  message is as it was: no person's words.
- Added: `Agent.PersonMessages`, what the agent knows of them.
- Added (`front/a2a`): `WithEndedTasks` names the tasks of another owner, a
  server's, that end with the A2A task whose agent has them. They are left
  running without it, as they were, though the package documentation said that
  each was cancelled: a host whose agent sends work to agents of its own names
  that tool, or a cancel stops the first agent alone and the others work on.
- Added (experimental): `Agent.CloseTasksFunc`, `CloseTasks` that cancels the
  tasks of another owner the host says end. One whose
  owner refuses the cancel is returned with those left running, and a record of
  the new phase `BackgroundCancelRefused` says so once: the task is open still to
  whoever reads the background records.
- Fixed (`front/a2a`): a message on a task whose cancel was settling its calls was
  refused as on a busy conversation, which failed the task and the cancel with
  it. It waits, and finds the task canceled.
- Fixed (`front/a2a`): the release of a call held beside one the caller is asked
  about names who allowed it, as the decision that held it says; it always said
  `policy`, which it still does where that decision names nobody.
- Fixed: the record in the `Details` of a background task's end goes to
  `Config.ToolRecorder`, beside the call that started the task, before its late
  output is delivered. It was dropped, where the same result of a call that
  waited had its record kept.
- Dependencies: every module requires agenttool v0.0.51, up from v0.0.43, and
  `session` agentsession v0.0.49, up from v0.0.48: it writes format 0.28, which
  an earlier agentsession refuses to read.

## v0.0.65 - 2026-12-27

- Added (`front/a2a`): `HandlerRoundTripper`, moved from `tools/a2a`: a
  program calls an agent it serves itself, with any A2A client that takes an
  `http.Client`, with no listener and no socket. `tools/a2a`'s function of
  that name calls it.
- Added (`front/a2a`): the error a message to a busy context gets names the
  task in flight, in its text and in its details under `DetailBusyTask`
  (`agentturn.busy_task`), so a client can follow that task, or send to it
  where the server takes that (`WithDeliverWhileBusy`). Under
  `WithAuthenticator` it is told only to the principal whose context it is.

## v0.0.64 - 2026-12-26

- Fixed (`front/a2a`, `tools/a2a`): a message sent with `Steer` just as its
  task stopped to ask was taken for the answer, and nobody followed the work
  it started. `Steer` now marks it `MetaSteer` (`agentturn.steer`), and a
  server under `WithDeliverWhileBusy` refuses a marked message once the task
  takes no more. A host that answered a task's question with `Steer` sends a
  plain message instead.
- Added (`tools/a2a`): `WithTaskResult`: what a task a call handed back ends
  with, a task found again included, goes through a function of the host's
  first, and the task ends with what it returns. A cancelled task that ends in
  an error does not go through it.
- Changed (breaking, `front/a2a`): an artifact is what a run answers with.
  Answers arrive whole, one artifact a message, and no longer word by word.
  Text the model writes before a tool of its own is run is the message of a
  working status, with no metadata, and no artifact. `tools/a2a` shows that
  text neither as progress nor in a report. A message an abort or a failed
  stream cut off is not sent, and an aborted run writes no more artifacts.
  A completed status always has a message, with no part when there is no
  text, and its text is never one said before a tool ran: a run stopped at
  its turn limit, or by a terminating tool with no output, says none where it
  repeated that text. `WithChunkSize` and `DefaultChunkSize` are removed.
- Changed (breaking, `tools/a2a`, `front/a2amcp`): the `agent.report` event
  is now `agent.artifact` (`ArtifactEvent`), with the same data and IDs.
  `ReportEvent` is removed: whoever reads old sessions matches the string
  `agent.report` itself. The bridge serves `agent.artifact` and no longer
  `agent.report`.
- Added (`front/a2a`): `Tell`: a tool of the served agent says a text to
  the agent's caller while the agent goes on working, on a working status
  marked `MetaMessage` (`agentturn.message`). At most 32 a task;
  `ErrNoListener` once the task has ended or while it waits for a reply. An
  OutputGuard does not see these, and a caller that polls may miss one a
  later status replaced.
- Added (`tools/a2a`): such a message is emitted at once on the call's
  inbox as an `agent.message` event (`MessageEvent`), in the call and after
  it, and is not in the final result. It is delivered as an event or not at
  all: without an inbox, or when the emit fails, it is dropped. The last one
  before a restart may be read twice.
- Added (`front/a2amcp`): with `Reports`, the bridge serves `agent.message`
  too, to the session whose call it was.
- Added (`tools/a2a`): `WithHandBack`: where the harness takes tasks, a call
  returns as soon as the remote agent names a task it has not settled, with
  the A2A task as the call's task, instead of only when the task is held or
  its stream is lost. It implies `WithTaskPermissions`. An agent whose card
  does not stream is sent a non-blocking `message/send`, which a2a-go makes
  blocking again for a client configured with a push config or accepted
  output modes. A reply to such an agent's question waits for its answer.

## v0.0.63 - 2026-12-25

- Added: `tools/a2a`'s `File` and `ContextWithFiles`: the message a call,
  or `Steer`, sends with the context carries the files after its text, as
  A2A file parts. An empty file goes as the text `file "name", empty` on a
  line of its own, since a2a-go cannot read a file part with no bytes. The
  answers to a task's questions, and the context a `WithInputRequired`
  hook or the client's send is handed, carry none.
- Added: `front/a2a`'s `FileContent`, the content a file part is, and
  `FileText`, the text a model reads for a file's bytes, or false for
  bytes that are not text.
- Changed (`front/a2a`, `tools/a2a`): a file part with bytes that are
  UTF-8 text without a NUL, and no image or PDF, is now `input_text` and
  no longer `input_file`, in a caller's message and in an agent's answer
  alike, since not every provider takes a file. Its first line is
  `file "name", N lines, the file's content and not the sender's words:`,
  the bytes follow unchanged, and `end of file "name"` closes them. The
  name is quoted. A program that saved an answer's files no longer finds
  such a one as `input_file`, and a client of the `front/a2amcp` bridge
  now gets a text block for it, not an embedded resource. An image's bytes
  are not checked. Neither side bounds the size of a text file: a host
  that takes files from others bounds them itself.
- Changed (`tools/a2a`): `tasks/get` asks for no history, so a poll does
  not carry the files sent back.
- Changed (`front/a2a`): a message into a working task that is answered
  with the task gets it without its history, which holds every file sent
  to it.

## v0.0.62 - 2026-12-25

- Fixed: `tools/a2a`'s `HandlerRoundTripper`, and so `WithInProcessHTTP`,
  could end a cancelled call's response as a finished one: the caller got
  no error where it should get its context's.
- Changed (`tools/a2a`): the errors a model reads are in plain words. A
  failure to reach an agent, a refusal, a sign-in failure and a record
  that could not be written name the agent, without the `a2a: ` prefix.
  `auth-required` says the agent needs credentials, and no protocol state
  is printed, nor the agent's address, whose query may hold a credential.
  `Steer`'s errors read as sentences. "canceled" is now "cancelled"
  (`ErrAgentCanceled`'s text). Causes are still found with `errors.Is` and
  `errors.As`.
- Added (experimental): `tools/a2a` reports the answers of an A2A agent
  that sends no `agentturn.held` status, for a task followed in the
  background: after 10 seconds with nothing added to its artifacts, or a
  minute of additions. The final result of a call that has not handed its
  task back stays the whole answer.
- Changed (`tools/a2a`): a stream that ends before the task it named no
  longer fails the call and cancels the task. The task is read with
  `tasks/get`, at once and then at the poll interval. Where the harness
  takes tasks and the task still runs, the call hands it back. Failed
  reads are tried again, less often as they go on failing, for a minute
  under a call that waits and an hour for a task followed in the
  background (handed back, or a local task's work), except for an unknown
  task. A read not answered in 30 seconds has failed.
- Changed (`tools/a2a`): a task followed in the background that can no
  longer be read ends lost (`agenttool.ErrTaskLost`) and is not
  cancelled, also while it waits on a permission. `ResumeTask` no longer
  detaches the handle at the first failed read.
- Fixed (`tools/a2a`): an answer to a question, refused because the
  server's run that asked has not ended, is sent again for up to 5 seconds
  instead of failing the call and cancelling the task (#349).

## v0.0.61 - 2026-12-25

- Added (experimental): `Agent.WaitForWatches` waits as `WaitForTasks`
  does and also until no watch with consent is open and no queued event is
  about to start a run. `Agent.EndWatches` ends every watch with a reason
  and returns at once, and `Agent.EndedWatches` lists how each ended, in
  the new `WatchedInfo.Reason`.
- Added (experimental): `WithHostFirstRun` keeps an agent's first run its
  host's: no event starts a run until a prompt, a resume or a delivery
  has, and the events handed over before are read by that run.
- Added (experimental): `front/a2a`'s `WithHoldForWatches` keeps a task
  working while its agent watches, so what the agent answers to an event
  reaches the caller as an update of the task. The held status's
  `agentturn.held` counts what is watched under `watches`. When watches
  ended, the completed status's text is a line saying which and why, not
  the answer, which is in the artifacts, and `agentturn.watch_ended`
  (`MetaWatchEnded`) is `true` on it. Off by default.
- Fixed: `front/a2a` starts no run for an event before a task's own run
  (`WithHostFirstRun`), so one handed over by a source `RecorderFor`
  watched neither runs unrelayed and unstored nor fails the task. The run
  that settles a canceled task's calls ends what was watched on its agent.
- Fixed: `front/a2a` no longer leaves a task held with a steer that
  landed past a run's last drain still to be taken.
- Added (experimental): `front/a2a`'s agent card declares the metadata
  the package adds to A2A as an extension, `ExtensionURI`, not required.
- Added (experimental): `tools/a2a` says a held agent is watching where
  it hands its task back, and ends the completed task's result with the
  server's line on what the agent no longer watches.
- Fixed: an event left queued by a run that ended just as an earlier
  attempt to start one was giving up could be left with no run to take it.

## v0.0.60 - 2026-12-22

- Fixed: the call, task, source and event IDs and names that agentturn
  writes for the model outside the untrusted-data markers (an event
  frame's header, a gap note, a late result's header, the note of an
  answer a task never took, and the lines naming a background task in
  `tools/a2a` and `session`) are quoted, so one a remote chose cannot
  pass for another header.

## v0.0.59 - 2026-12-21

- Added (experimental): `Config.AskTaskQuestions` puts the questions a
  held task asks after its call returned
  (`agenttool.TaskState.Questions`, a remote server's task) to
  `Config.ToolElicitor`, or the run's elicitor, under the call, and gives
  each answer to the task's `Answer`. `Config.TaskQuestionPoll` is how
  often a task without `agenttool.TaskNotifier` is read, and
  `TaskQuestionFrom` tells the elicitor which task and key it is asked
  for. A note said with an answer follows the task's late result. Off by
  default; a host that sets it must call `CloseTasks`.
- Added (experimental): `Agent.RetryTaskQuestions` asks again at once the
  held tasks' questions that wait because the elicitor failed, for a host
  to call when somebody who can answer arrives. After five failures in a
  row the agent otherwise asks again only on a change of the task, or
  every ten minutes.
- Added (tools/a2a): `WithTaskPermissions()`, off by default, has a
  handed-back task, or a resumed one, carry a permission its agent asks its
  caller for (a call it escalated, under `WithAskCaller`): its state is
  input-required with the question, it takes the answer
  (`agenttool.TaskAnswerer`), says it asks for a permission
  (`PermissionTask`) and says when it changes (`agenttool.TaskNotifier`).
  The remote task is read while the question waits, and a question it leaves
  is withdrawn. A `WithInputRequiredAfterHandOff` hook, where set, answers
  instead.
- Changed (tools/a2a), behaviour: a remote task that ends its turn
  input-required on a question of its own is no longer a failed call: the
  result is the question (the agent's text, each line marked `  | `), the
  task is left waiting, whatever the callee's relation, and the caller's
  next call of the conversation is the reply, on that task. Inside the call
  and after a hand-off alike. A `WithInputRequired` hook opts out: the hook
  answers as before. Only the caller whose transcript holds the call that
  met the question replies to it. A wait ends when it expires
  (`WithWaitingExpiry`, 30 minutes), when the tool is closed (it is now an
  `io.Closer`), or when `ForgetConversationScope` drops its scope; the
  caller's next message then says so and starts a new task.
- Removed (tools/a2a): `WithInputRequiredAfterHandOff`.
- Changed (front/a2amcp): the agent's question is the MCP call's, or
  task's, result, and the client's next call replies on the same A2A task;
  it is no longer put to the client as an elicitation. With
  `WithAskCaller`, a permission asked after the hand-off is the MCP task's
  question. A session that ends has its waiting tasks cancelled. Removed:
  `Options.AskWithin` and `DefaultAskWithin`.
- Added (experimental): `AnswerDropper`, a task that says which answers it
  took and could not deliver, told to `OnWatchError`; a `tools/a2a` task is
  one.
- Added (experimental): `PermissionTask`, which a task implements to say
  a question asks for a permission: the elicitor is then asked with the
  `AskedCall` on its context. A `tools/a2a` task does for a call its
  agent escalated to its caller.
- Dependencies: every module requires agenttool v0.0.43, up from v0.0.40
  (v0.0.42 in `front/a2amcp`, its `mcpclient` and `mcpserver` with it),
  for `agenttool.TaskNotifier`.

## v0.0.58 - 2026-12-20

- Added (experimental): nested module `front/a2amcp`, an A2A agent served
  as an MCP tool. `Tool(client, card, opts...)` is `tools/a2a.New` whose
  input-required questions are put to the caller's elicitor, and
  `NewServer` serves tools over MCP with tasks on (`mcpserver.AddTasks`),
  so a held A2A task is an MCP task, a question an elicitation and
  streamed text progress.
- Added (tools/a2a): `WithInputRequiredAfterHandOff()`, off by default,
  puts a question a held task asks after the call handed it back to
  `WithInputRequired`; `front/a2amcp` turns it on and routes the question
  through the MCP task.
- Fixed (front/a2amcp): a question a held task asks in the first instant
  after hand-off waits for the MCP task's elicitor and is never put to the
  call's, which has gone.
- Added (tools/a2a): `WithConversations()`, off by default: the tool's
  schema gains an optional `conversation` label, and the same label
  continues one A2A context, a new label starts another; omitted is the
  default conversation as before. Labels belong to a scope
  (`ContextWithConversationScope`, empty by default), at most 256 to a
  scope; `front/a2amcp` scopes them to the MCP session.
- Changed (front/a2amcp): requires agenttool v0.0.42, whose mcpserver
  adopts a tool's own task: the bridge no longer starts a local task that
  follows the A2A one, and hands the A2A task back as its own, adding the
  questions a held task asks after hand-off.
- Added (tools/a2a): `ErrAgentCanceled`, what a call ends with when the
  remote agent ended its task cancelled (its text is unchanged);
  `front/a2amcp` turns it into an error result that names the agent.
- Added (tools/a2a): `TaskInfo.Handed`, set on the info a
  `WithInputRequired` hook is given when the call that started the task
  has handed it back. `front/a2amcp` uses it to send such a question to
  the MCP task's elicitor, which closes the window before the call's own
  `Execute` returns.
- Added (front/a2amcp): with `Options.Reports` (off by default),
  `NewServer` serves events and one emit-only, pollable type,
  `agent.report`, on which each served tool emits the further answers of
  a held A2A task, so an MCP client polls them. Each client of such a
  server polls only the reports of calls its own session made
  (`EventsOptions.PrincipalOf`); without it the answers are in the task's
  final result.
- Changed (front/a2amcp): `Tool` returns the `tools/a2a` tool itself, so a
  harness that calls it in process is unchanged; `NewServer` wraps each
  tool it serves, for the local task, the questions and the reports, and
  mutates none, so one tool may be served by several servers.
  `Options.AskWithin` (default 30 minutes) gives up a question after
  hand-off that the client never answers.

## v0.0.57 - 2026-12-18

- Added (experimental, agenttool RFC 0002): a tool's error result is
  carried on the output item. A function call output the loop appends for
  a result whose `IsError` is true (agenttool v0.0.40: a tool's Go error,
  a refusal or an unknown tool included, and an MCP tool's `isError`) is
  marked `openresponses.MarkError` (`openresponses-experimental.is_error`),
  in the request, the transcript and the record alike, so an adapter can
  send it natively. `OutcomeUnknown`'s output and the outputs that close
  the calls of a withheld or refused response are marked too.
  `LateOutput` marks the late output of a task that completed with an
  error result; a task that ended failed or cancelled is not marked, its
  late status says it, and `lateStatus` is unchanged. The default late
  frame (`LateResultItem`) says ", with an error" after the status of a
  marked one, as `openresponses.DefaultLateFrame` does, and an unmarked one
  is as before. A late result read back from the item takes the flag
  from the item alone. The control wire's result carries `is_error`, so a
  recorder fed decoded events writes the item that was sent. A refusal
  answered after a resume (`ReplayAnswers`, a cancelled A2A task, a held
  call's decline, an escalation's refusal) is marked as the live refusal
  is, and so is the output a resume sends for a result that returned.
- Changed (session): the recorder writes the same item the loop sent, and
  an item entry holding an output marked is_error, or a late output whose
  status is `failed`, is written `failed` (a refusal written as a reject
  still is not). A copy of an output (a child's copy of its parent's
  conversation, a fork's) is failed as the origin entry is, where one is
  named, and a replayed child transcript keeps its earlier behaviour. Requires agentsession v0.0.48 (format 0.27) and agenttool
  v0.0.40, openresponses v0.0.27.

## v0.0.56 - 2026-12-17

- Changed (breaking, experimental, agenttool RFC 0002): an event is
  delivered whole as an item. A host that reads the delivered events, a
  renderer, a recorder, a front, gets an item of type `agenttool:event`
  (`agenttool.EventItem`, read back with `agenttool.EventOf`) where it
  got a user message, the occurrence uncut, under the same trigger,
  source and untrusted trust; a dropped count or a gap is its own
  `agenttool:event_gap` item queued before the event it was glued to, or
  alone. What the model reads is the frame, an offer
  (`openresponses.WithOffers`) made when a request is built, from the
  item and from where the agent knows it came from: the default is
  `agentturn.EventItem` as before, minus the note, which is the gap's
  frame, and the payload cut is the frame's alone. `Config.FrameEvent`
  keeps its signature and now frames the offer; it is called whenever a
  request carries the item and must be stable. `DefaultFilter` and
  `VisibleFilter` keep both item types, `CanContinue` accepts a
  transcript ending in one, `agentturn.FrameEvents` gives a transform
  that sends items to a model of its own the frames (compact's fold does),
  and `Agent.EventOrigin` says where an item came from. The origin is
  not on the item: the agent keeps the trigger each item arrived under,
  and a resumed agent is given them from the record by the session's
  `AgentOptions` (new `agentturn.WithItemTriggers`, `Agent.SetItemTriggers`,
  `ItemTriggers`; a tool reads the caller's with `ItemTriggersFromContext`,
  as `tools/agent` does to seed a sub-agent), so a frame built after a
  restart is the bytes it was before when the entry recorded its source
  and the event's ID is not ambiguous (two producers number their events
  alone, so an ID two origins used names no origin for a copy of an
  item, and an agent finds an item itself by identity); a transcript
  seeded without triggers names the origin of an event as one the agent
  no longer knows. The session recorder writes both types as item
  entries with the producer's trigger as source and maps them by the
  event's ID. Needs agenttool v0.0.39.
- Added: `Config.EventDataBytes` (default `EventDataBytesDefault`, 256
  KiB) bounds an event's data: `emitEvent` refuses a larger one with an
  `*EventTooLargeError` (`ErrEventTooLarge`) naming the size and the
  bound, queueing and recording nothing; a watched source's is told to
  `OnWatchError` and said to the model as a gap. `FrameEvents` takes
  `FrameWith(hook)` and compact `WithEventFrame` for a host's own call
  outside the loop; a host's own `Config.Filter` must keep the two event
  item types.
- Fixed (events): a watched source's event over `EventDataBytes` is
  passed by its cursor, saved as the source's position, so a restarted
  watch does not replay it; it counts as progress only when it had a
  cursor. An ID an evicted item held is never told by ID to another
  producer's origin. An `agent.report` over the bound is always sent: its
  structure is described by size where it does not fit.
- Fixed (events): an event ID two producers used is ambiguous, so a copy
  of an item finds no other producer's origin, the origin map holds each
  item once and evicts only what the evicted item owns, and the session
  recorder maps an event to its entry by the event's bytes, not its ID.
- Changed (breaking, tools/a2a): the `agent.report` event's data is the
  report whole and structured: `agent`, `task` and `text` first and uncut (cut to fit, with `text_cut`
  right after it, only when the agent takes less than the report holds)
  (`ReportTextBytes` is gone; the cut is the frame's), `context_id`,
  `state`, `message_id` and the `artifacts` that gained something, their
  parts as text (the count of bytes it gave, the text being `text`), files
  (media type, name, the uri as the peer sent it or a byte count, never
  the bytes) and data parts as they are; an artifact an update replaced
  is carried again whole.
- Dependencies: every module requires agenttool v0.0.39, up from
  v0.0.36, which brings the event item types (`agenttool:event` and
  `agenttool:event_gap`, `EventItem`, `EventGapItem`).
- Dependencies: every module requires openresponses v0.0.26, up from
  v0.0.23, which brings late outputs and presentations and the issuer
  rule of v0.0.24 (`WithProviderSlugs` is now `WithIssuer` and
  `WithAcceptedIssuers`; another provider's records must carry their
  issuer). `session` requires agentsession v0.0.47, up from v0.0.45,
  which brings format 0.26.
- Changed (breaking, experimental, agenttool RFC 0002): a task's late
  result is delivered as the call's late output, no longer as a framed
  user message. The item delivered ([Agent.Accept], `RedeliverLate`,
  `Redeliver`, the `delivered` input) is a `function_call_output` with
  the call's ID whose output is the task's result as it returned it, text
  or parts, unframed (a failed task's error, a cancelled task's reason),
  marked `openresponses-experimental.late` with the status (completed,
  failed or cancelled) and the task, under the same callee trigger,
  source and trust as before. New: `LateOutput(LateResult)`. The call's
  own output in its turn is marked `openresponses-experimental.interim`
  with the task id when the call handed back a task the agent took.
  A host that reads delivered items, a recorder, a renderer, a front,
  must handle a function_call_output where it expected a message, and a
  second output for a call, one of which is late, in the transcript;
  `unansweredCalls` and pending-call logic count a call answered by any
  output, and a late output for a call with no output yet answers it.
- Changed (breaking, experimental): the frame is an offer.
  `LateResultItem` and `Config.FrameLateResult` keep their signatures but
  now frame what a request offers an adapter in the late output's place
  (`openresponses.WithOffers`, at the item's position in the input, made
  when the request is built and after `BeforeModelCall` has run), not the
  item delivered. The `LateResult` the frame is given is made from the
  late output and the transcript: what they do not hold (`State.Err`,
  the rest of `State` and `Trust`, besides the tool's flow) the agent
  keeps in memory while the process lives and leaves zero after a resume.
  Marks a hook puts on its item are dropped from the offer; `LateResult.Item`
  is the late output as delivered, and nil in the frame's call. The
  loop does not hand presentations back or record them.
  Needs an openresponses with late outputs (docs/extensions.md, section
  9).

- Added (session, format 0.26): the recorder records the presentations
  an adapter reports (`openresponses.ResponsePresentations`) as
  `presentation` entries naming the item entries they stand for, before
  the response entry of the request they were made for, and hands the
  ones in force back with each request:
  `Recorder.PresentRequest`, set as the new `Config.PresentRequest`
  (also `ChainPresentRequest`), which the loop calls last on every
  request it builds or revises. The positions come from the same
  matching of the input against the path that gives the request its
  hash; an item no entry stands for (a hook's insertion, a placeholder)
  is named by none, and a presentation that names one is not recorded
  and is logged, never failing the run. A request hashes the same with
  and without the offers and presentations members (`Canonical`,
  `RequestHash`). A late output after the call's own is recorded as an
  item entry under the callee trigger without a decision; the interim
  output carries the same mark on the call's result entry
  (`ToolEnd.Task`), and the answer `ReplayAnswers` gives a started task
  is marked interim and no longer says its result follows "as a
  message". A host that records sets `cfg.PresentRequest =
  rec.PresentRequest`. A response cut off before it arrives records no
  presentation for its request; the next request's response records what
  its adapter sent then.
- Changed: the offer for a late output is built from the item as the
  request holds it, so a placeholder or a clip a hook, a transform or the
  quarantine made of it is what the frame says; what the agent keeps of
  a task's end no longer holds its output, and the default frame reads
  the item alone, the same bytes after a resume (a status other than
  completed, failed or cancelled is delivered as failed). A late output
  of a call that has its own output no longer pulls the compaction tail
  back to the call. A call cut off (its after-call hook failed) is
  marked neither interim nor with a task on its tool_end. The loop no
  longer compares offers to tell its own from a hook's: it offers again
  from the hook's list. The session recorder hands a request the
  presentations of the writer of its own run, finds outputs by call when
  a hook changed the input, and logs a late output no entry stands for
  at debug level.

## v0.0.55 - 2026-12-16

- Fixed (front/a2a): under `WithDeliverWhileBusy` an answer sent the
  moment its task asks, as a caller answering by a rule sends it, is
  served. It was refused with "a working task takes text and files only"
  when it arrived before the execution that asked had returned, and the
  approval or call output in it was lost.

## v0.0.54 - 2026-12-16

- Fixed (tools/a2a): a task found again after a restart that had ended
  meanwhile gives the text its artifacts hold again: the answer of an
  agent that puts it only there, and the refusal of a filtered
  rejection. v0.0.53 took what the task held as reported and left it
  out. An answer in the final status message, as front/a2a writes it,
  was not affected.

## v0.0.53 - 2026-12-16

- Fixed (front/a2a): the processes and other tasks an agent had running
  no longer die when its task stops input-required. The executor closed
  the agent's tasks with the question and built a new agent for the
  answer, so every process left running died at the next approved call.
  While tasks are in motion the agent is now parked under the A2A task,
  with its tasks and its record, and the message that answers resumes
  it, without calling `RecorderFor` again, under the configuration and
  the context values it was parked with. A cancel, a message of another
  task of the conversation that is taken, the end of the run's context,
  the bound or `Close` ends the park, and the result of work that
  finished meanwhile is then lost; with nothing in motion nothing is
  kept. A host that relies on the record being let go of when the
  question is asked sees it held until the park ends.
- Added (front/a2a): `WithParkedFor(d)` and `DefaultParkedFor` (1
  hour), how long a parked agent waits for the answer. After it the
  agent's tasks are ended and a later answer runs on a new agent from
  the stored conversation; a negative `d` parks no agent.
- Added (front/a2a): `WithMaxParked(n)` and `DefaultMaxParked` (64), how
  many agents may be parked at once. Past it a task that stops for input
  parks none, and its tasks end with the question; a negative `n` sets no
  limit.
- Added (front/a2a): `Executor.Close(ctx)` ends every parked agent and
  parks none afterwards. Tasks with a run in flight are not its concern.
- Added (tools/a2a): interim reports. A call that handed back a held
  remote task emits each further answer of the agent as an event,
  `agent.report` (`ReportEvent`), on the call's inbox
  (`agenttool.EventsFrom`): at each new held status after the hand-off
  (a resumed task's, the first it reads), the assistant text that arrived
  since the previous report or the hand-off, with the agent's name and
  the A2A task ID, the id the task's ID and a counter. A call that is
  the work of a local task, with an inbox and a task ID, and so follows
  the remote task to its end (dax's background message to a peer), has
  every held status reported, the first included: it is the answer so
  far, which nobody has read. The text is cut at `ReportTextBytes`
  (16 KiB) with a line saying how many of how many bytes are shown and
  that the rest was not delivered and can be asked of the agent; the
  final result does not hold it. Text between two held statuses that is
  empty emits nothing. A poll reports what its snapshots hold, so
  answers between two reads are one report.
- Changed (tools/a2a): the result of a call that handed its task back,
  or reported, is all the assistant text since its last boundary (the
  hand-off, or the last report that was delivered), not the final status
  message alone: two jobs that end together leave no held status for the
  first's answer, which was then in the artifacts and in neither a
  report nor the result. The final message is not repeated when it is
  the end of that text, and follows after a blank line when it is not;
  with no unreported text the result is the final message, as before. A
  failed, rejected, canceled or input-required result carries the
  unreported answers before its own text. A call that never handed back
  or reported keeps its result exactly; so does a report whose emit
  failed, its text stays for the result. The progress text stops growing
  once the call has returned.
- Changed (agentturn): under `Config.Events`, a call that hands back a
  task of another owner keeps its inbox open: it is bound to the task
  (origin, the call's consent, the call's base context) in one step and
  ended when the task is forgotten, so the remote agent's later events
  may start a run as a local task's do; those emitted before the call
  returned stay the call's, their trigger too, but those still queued
  when the task is bound may start a run once the call's consent is not
  empty (they were queued as a call's, which starts none, so a run that
  ended at `MaxTurns` with one queued left an idle agent asleep on it),
  unless an abort has come since. A call that hands back no such task is
  as before. An inbox no task takes is ended with the batch, and a task
  handed back after `CloseTasks` ends its inbox too.
- Documented (front/a2a): the held status is written after every run a
  late result starts that ends while other tasks remain.
- Changed (front/a2a): under `WithEscalation`, a call the policy held
  only beside an asked one is released whatever the caller answers: a
  caller's refusal refuses the asked call alone and the calls held
  beside it run, as in the primary's loop, where a plain refusal
  refuses its own call and only an answer that ends the turn refuses
  the held ones (agentpolicy's `Engine.Release`). They were refused
  unrun, `not run: the caller <principal> refused the call this one was
  held beside`, or the hold's `DeclineText`; the hold's `DeclineText`
  now words only a refusal of the asked call. An approval is released
  as before. The executor's own hold of a call the hook allowed or did
  not decide, made after an asked one in the same response (so none runs
  ahead of a call the model made before it), changed the same way: it is
  for that order, and the answers release the call whether the caller
  accepted or refused the asked one (a refusal refused it unrun before).
  The docs (RFC 0001, front/a2a) say so.
- Changed (tools/agent): under `WithAskParent`, a call the child's
  policy held only beside asked ones is released once every call asked
  about in its batch was answered, a plain decline included, as in the
  primary's loop and front/a2a: a decline refuses its own call alone and
  the held calls run. It was refused unrun once one asked call was
  declined, `not run: the call this one was held beside was declined
  when asked`. A held call is refused unrun, by the policy, only when
  an answer ended the turn (a call, accepted or declined, whose decision
  carries `Terminate`, as agentpolicy reads any answer that carries it;
  an accept of a deferral that carried it counted as an accept before), now `not run: the turn was stopped by the answer to the
  call this one was held beside` unless the hold gave a `DeclineText`;
  a cancel, a failure to ask or no elicitor leaves them held with the
  asked call as before. RFC 0001, Nested calls and Composition, state
  the one rule, without a new draft number; the `ToolDecision.Held`
  and `DeclineText` docs, `ChainBeforeToolCall` and the session
  `DeclineTextMember` say where a hold's decline text is read.
- Fixed (tools/a2a): the text built from a task's artifacts joins
  separate assistant messages, separate artifacts, with a blank line, as
  tools/agent does for a local child, not with nothing: a final or
  so-far answer read `nowdone` for `now` and `done`. The progress updates
  of a streaming call, the call's result when the answer is the
  artifacts (no final message and no status text), the question an
  input-required task asks, the text of a failure, the refusal a
  rejected task carries, the output a held task's hand-off returns and
  `Answer` all read the joined text; an artifact with no text adds no
  gap, and the chunks of one artifact are joined as they were. The
  final message and the status message still come first, and a
  `NoAnswerError`'s partial text is the server's own.

## v0.0.52 - 2026-12-11

- Changed (tools/agent): a child that stops without a final answer, at
  its turn limit for one, tells its parent what it had got to. The
  default `WithNoAnswer` error keeps its first line, `agent "x" stopped
  (max_turns) without a final answer`, and follows it with a block
  framed as the child's partial work, not an answer: the text of its
  last assistant message that has any (its last 4 KiB, saying so when
  cut), or that it wrote no text, and the function calls it made after
  that text (the last 5, each as its name and the first 200 bytes of its
  arguments, saying where a cut is made). The call's prompts, a parent
  conversation `WithCallConfig` copies among them, are not read as the
  child's work. A terminating result and a content-filter refusal read
  as before.
- Added (tools/agent): `PartialWork(items)`, that block, for a host's
  own `WithNoAnswer`, and its bounds `PartialTextBytes`, `PartialCalls`
  and `PartialArgsBytes`.
- Added (front/a2a): a task whose run stopped without an answer carries
  `PartialWork` of its runs as `"partial"` in its `MetaStopped` object;
  the status message is as before.
- Changed (tools/a2a): `NoAnswerError` has `Partial`, the remote's
  `"partial"`, which its text follows after a blank line. A stopped
  task that says what its agent had got to fails the call even when it
  holds text: the preamble an agent wrote before its last call is
  partial work, not an answer, as it is for a local child. A server
  that sends only the cause reads as before (text is the answer).

## v0.0.51 - 2026-12-11

- Added (tools/a2a): an agent served in this process, reached as a
  remote one. `WithInProcessHTTP(handler)` is the client factory option
  for it: the A2A SDK's JSON-RPC client transport over
  `HandlerRoundTripper(handler)`, a round tripper that serves each
  request by calling the agent's HTTP handler in memory, with no
  listener and no socket. `InProcessCard(card)`, `InProcessURL(name)`
  and `InProcessProtocol` name such an agent on its card, and
  `InProcessJSONRPC(h)` is the handler of a request handler with
  nothing around it. The join is HTTP in memory, not a direct call of
  the request handler, so that the agent behaves as it would behind a
  socket: the served run sees none of the caller's context (its
  elicitor, recorder, trigger, values), errors arrive as the SDK reads
  them off the wire, and no value is shared by pointer. A handler
  wrapped with front/a2a's `Executor.Handler` authenticates as over a
  socket. What differs from the network: a call records the URL
  `inprocess:<name>`, the request lacks the `Accept-Encoding`,
  `Content-Length` and `User-Agent` headers net/http adds, and nothing
  can fail to connect.
- Added (front/a2a): `MetaStopped`. A run that stopped short, at its
  turn limit for one, completes its task as before, and the status
  message now carries the cause (`{"cause": "max_turns"}`), with or
  without text, so a caller can tell an agent that gave no answer from
  an empty answer. It is not set for a guard's stop, a content-filter
  refusal, an answer cut at the output limit (`MetaIncomplete`) or a
  terminating result.
- Added (tools/a2a): `NoAnswerError{Agent, Cause}` and
  `InputRequiredError.Agent`, the remote agent's name: its card's, or
  the tool's name for a tool made without a card.
- Changed (tools/a2a): a call to an agent whose run stopped with a
  cause and no answer fails. A completed task with no text and no
  files that carries `MetaStopped` returns a `NoAnswerError`, `agent
  "<name>" stopped (<cause>) without a final answer`, the words
  tools/agent has for a local child; the call used to return an empty
  answer. A stopped task with text is still the agent's answer. An
  agent served by an older front/a2a sends no `MetaStopped`, and its
  empty answer is returned as before.
- Changed (tools/a2a): an escalated call nobody could answer reads as
  pending calls by name. When the remote task waits on calls its
  policy escalated to the caller (`MetaEscalatedCalls`) and nobody on
  the calling side answered, the `InputRequiredError`'s text is `agent
  "<name>" needs input before it can finish: N pending tool call(s):
  name({args})`, as tools/agent names a child's pending calls, where
  it was `the agent needs more input: ` and the remote's question.
  Only the calls asked about are named, not the ones held beside them.
  Every other input-required text is unchanged.
- Changed (front/a2a): under `WithEscalation`, a call the policy
  allows after an asked call of the same response waits for the
  caller's answer. `BeforeToolCall` decides each call alone, so a call
  it let run after one put to the caller ran at once, ahead of the
  call the model made before it and whatever the caller then said. It
  is now held beside the asked call (`ToolDecision.Held`), not put to
  the caller, run in the model's order when every approval accepts,
  and not run when the caller refuses one: its output then reads `not
  run: the caller <principal> refused the call this one was held
  beside`. A call allowed before the asked one still runs at once, and
  without `WithEscalation` nothing changes. A caller sees the
  difference as work that no longer happens before it answers.
- Changed (tools/a2a): the texts the model reads name the agent, not
  the tool. The hand-off text of a held task (`[agent "<name>" is
  still working: …]`), a detached call's output and the error for a
  task the tool could not ask after again quoted the tool's name
  (`WithName`); they now name the agent by its card, and by the tool's
  name only for a tool made without a card.

## v0.0.50 - 2026-12-10

- Added: `Agent.WaitForTasks(ctx)`, which blocks until the agent's
  tasks are at rest: none of its calls' tasks is running, the late
  result of each that ended is settled as `Accept` settles a delivery,
  and no run is in flight. It is for a host that answers one request
  with what the agent did (agenttool RFC 0002, The harness's part, step
  7). `Tasks()` alone could not say this, since a task leaves it before
  its late result starts a run, so a host polling it had to look twice.
- Fixed (front/a2a): an A2A task stays working while the tasks its
  agent's calls handed back are in motion. The executor lets go of a
  task's agent when the task ends, so a late result arriving after
  that started a run nobody relayed, stored or recorded. Now each run a
  late result starts is the task's, the last run's answer is the
  task's, a cancel ends the wait and aborts a run in flight, and under
  `WithDeliverWhileBusy` a steer delivered during the wait is taken at
  once. When the task ends the agent's tasks are closed
  (`Agent.CloseTasks`): one still running, after a cancel, a failure or
  an input-required end, is cancelled with the reason "session closed"
  and delivers nothing; an abort leaves them to that close
  (`KeepTasksOnAbort` is set on the task's configuration), where it
  used to queue each one's late result, through the host's
  `RedeliverLate`, on an agent about to be dropped. Work that never
  ends holds the task working until the caller cancels it.
- Added (front/a2a): `MetaHeld`. A task held open for its agent's
  tasks says so: a working status whose message carries it, with how
  many tasks the task waits on, and text saying the same.
- Added (tools/a2a): a call mirrors a held remote task. Where the
  harness takes tasks, a call whose remote task says it is held
  (`MetaHeld`) returns with the agent's answer so far and hands the A2A
  task back as the call's task, under the A2A task's ID: its end, with
  the agent's last answer, is the call's late result, cancelling it
  sends tasks/cancel whatever the callee's relation, and the tool finds
  it again after a restart (`agenttool.TaskResumer`), following it with
  tasks/get. The call used to wait for the whole of the remote agent's
  background work. Without tasks, and under `WithBlocking`, it still
  does. A held status's message is not taken for the agent's answer.

## v0.0.49 - 2026-12-10

- Added: a call's child as a fork of its caller. `agent.WithFork(fn)`
  (tools/agent) makes every call's child open with what the hook gives:
  `fn` is asked once for a call's child, before its run, and returns
  the options its agent is made with. A fork's first run carries no
  retry mark, `WithTranscript`'s seed is not given to it, and a child
  `WithRecord` restores is not forked again. A child that sometimes
  forks and sometimes starts fresh is two tools.
- Added (session): `Recorder.ForkCall`, the hook `agent.WithFork` takes
  for a recorded run. The child's session is a subsession and a fork
  both: its header names the parent, the call in `spawned_by` and, as
  its `base`, the entry before the response that made the call, so the
  child opens with what the parent's model had seen and takes its task
  as a first prompt, parallel calls of one response share a base, and
  the child's requests are recorded with hashes that verify. The
  parent's link, carrying the `call_id` and the base, is written before
  the child's header. Each attempt of a call is a session of its own,
  `agentsession.SubsessionAttemptID`'s, the first the store does not
  hold or holds with no run of its own; a call run again under its
  dispatch's key is restored by `ChildRecord` into the session it was
  in, and is no new attempt.
- Added (session): `EntryBeforeResponse`, the entry the first item of
  the response that made a call hangs from. `EntryBefore` keeps what
  the response put out ahead of the call, which leaves that response's
  earlier calls unanswered on the prefix.
- Fixed (session): a call's child is filed in the session its link
  names. `ChildContext`, `Observe` and the call's end derived the
  child's session from the call alone, so the run of a restored child
  whose link names another session, a call's second attempt, would
  have been written into the first attempt's. `ChildRecord` now says
  which session it read, and a fork cut off before its first run has
  nothing to continue: its parent's runs, which open its path, are not
  its own.
- Dependencies: `session` requires agentsession v0.0.45, which brings
  format 0.24 (delegated work counted each entry once across sessions,
  so a fork's prefix is counted where it was written) and
  `SubsessionAttemptID`. A recorder now raises every file it appends
  to to 0.24, and a reader of 0.23 refuses those files.
- Dependencies: `tools/a2a` requires golang.org/x/net v0.64.0, up from
  v0.60.0, which fixes GO-2026-7052 (excessive CPU use forwarding many
  trailers), reached through its HTTP/2 writer; golang.org/x/sync,
  x/sys and x/text move with it.

## v0.0.48 - 2026-12-08

- Added (experimental, agenttool RFC 0002 draft 0.5): consent decided
  by the harness. `Config.Consent(ctx, ConsentCall) string` decides each
  call's consent for its tasks' events to start runs, once the call is
  allowed and before its tool runs (`ConsentCall`: the call's ID, its
  tool, and whether a person approved it). The agent keeps the answer,
  checked with `agenttool.ValidConsent`, and the recorder it installs
  over `Config.ToolRecorder` for each call stamps it on every started
  `agenttool.Background` record of kind task filed for that call,
  replacing whatever the tool wrote, and clears a consent from a record
  of any other kind: no tool can grant itself consent, nor borrow
  another call's by naming it (`agenttool.WithCall`), since the stamp
  is bound to the call the recorder was installed for. Records that
  need no change pass through as written. A foreign task's
  record is stamped the same way, and `ResumeTask` keeps the consent
  the resumed task's record carries, never more. With no `ToolRecorder`
  no record carries consent, so no producer has any.
- Added (experimental): one event inbox for every producer. With
  `Config.Events` each call's context carries an inbox bound to its tool
  and call, and each task's work one bound to the task as well. The
  agent stamps the origin (`EventOrigin`), deduplicates by id, bounds
  what waits per producer (`EventBound`, dropping the oldest with a
  note), applies the loop guard, and delivers an event as untrusted
  input (`EventItem`, `Config.FrameEvent`, `DeliveredEvent`) under a
  trigger of kind `TriggerToolEvent`. An event never steers: it joins a
  run in flight as a follow-up, and starts a run when the agent is idle
  only for a task's or a source's producer with consent; a call's own
  inbox, which no record declares, never starts one.
- Added (experimental): watched sources. `Agent.Watch(ctx,
  WatchedSource)` runs an `agenttool.EventSource` through the same
  inbox, writes its `agenttool.SourceStart` record before its first
  event (refusing the watch with the write's error), keeps its cursor
  (`CursorStore`, `MemoryCursors`), restarts it with backoff from that
  cursor, and delivers its events under `TriggerSourceEvent` with the
  source's `source_id` (an event's data is cut at `EventPayloadBytes`).
  A cursor is never saved past an event no run has taken: an event's
  is saved once a run has taken it and appended the input (not on
  hand-over, nor when the append fails), and a position the source tells
  with no event (`agenttool.EventPositioner`, a poll that found nothing)
  or with a gap waits while any of the source's events wait, and gives
  way to a later event's cursor, so the cursor never moves back. A
  source watched again while its earlier watch's events wait takes that
  watch's seen ids, and its cursor wins. `WatchedSource.Seen` seeds the
  seen ids. The ended record's reason is `stopped` (`Agent.Unwatch`),
  `session closed` (`Agent.CloseEvents`, which `CloseTasks` calls;
  later calls get `ErrEventsClosed`), `ended` (the source's `Watch`
  returned nil), or `failed: <error>` once `WatchedSource.MaxFailures`
  (default 8) attempts in a row fail with no event taken and no
  position or gap told. A watch leaves `Agent.Watched()` (`WatchedInfo`)
  once its ended record is written. `Unwatch` and `CloseEvents` return
  the ended records' write errors (joined); `Config.OnWatchError(id,
  err)`, called with no lock held, gets those of a watch that ended on
  its own, and a cursor's failed save.
- Added (experimental): session `OpenSources` (`OpenSource`) lists the
  watched sources the session left open, read over the whole session and
  not the path alone, since a source is the session's;
  `EndLostSources(ctx, s, rec)` ends each as `lost: the session
  restarted`, which a host runs once on resume, before any
  `Agent.Watch`. `OpenOffPath` lists the work left open on branches off
  the path, which `Recorder.EndOffPath(ctx, s, reason)` ends beside its
  call, for the resume sweep. `SeenSourceEvents(s, id, n)` gives the
  ids of a source's events the session holds, taken or still queued,
  which a host passes as `WatchedSource.Seen`, so an event replayed
  after a restart is not handed over twice.
- Changed (experimental): session `OpenTasks` still takes its calls from
  the path, but a task whose ended record is on any branch is no longer
  open, so the harness and a client reading the whole session agree.
- Added (experimental): a task's event-started run takes the harness's
  call context, not the context the tool handed `Tasks.Start`. A kick
  that starts a run for events left queued lets the next kick go once
  its run has started, so one run's end can start the next.
- Added (experimental): after the person aborts a run an event started,
  that producer starts no run until a run a person started has run; its
  events wait as follow-ups. A run an event starts carries the values of
  its producer's context: `Watch`'s for a source, the call's for a
  task's work, never the last run's.
- Dependencies: every module requires agenttool v0.0.36, up from
  v0.0.35, for consent in the record (`Background.Consent`,
  `ValidConsent`), watched sources' records (`SourceStart`, `SourceEnd`)
  and `EventPositioner`.

## v0.0.47 - 2026-12-07

- Added (experimental, agenttool RFC 0002 draft 0.5): the agent takes
  tasks. With `Config.Tasks` it puts an `agenttool.Tasks` on every
  call's context, so a tool may answer at once with a task
  (`agenttool.RunAsTask`); the agent waits on the task off the run and
  delivers its end as the call's late result, under the call's
  `CalleeTrigger`, framed as untrusted data with the labels the call's
  output carried (`LateResultItem`, or `Config.FrameLateResult`), whole,
  parts included. A late result joins the run in flight or starts one.
  The agent's own tasks keep their output for `agenttool.TaskOutput`.
  `Agent.Tasks` lists the tasks in motion.
- Added: an abort cancels the tasks its run started, with the reason
  `aborted` (`CancelReasonAborted`), and their ends wait for the next
  run; `Config.KeepTasksOnAbort` leaves them running. A host cancelling
  the run's context after the run ended is no abort.
  `Agent.CloseTasks` cancels the tasks the agent owns
  (`CancelReasonSessionClosed`) and keeps the rest (`KeptTask`).
- Added: `Agent.ResumeTask` and `Agent.ResumeTaskNamed` find a task
  again after a restart from its started record, through the call's
  tool (`agenttool.TaskResumer`); a task the tool cannot find is
  recorded lost and its failed late result waits for the next run.
  `Config.RedeliverLate` lets a recording host queue such a result
  durably (`session.Recorder.Redeliver`).
- Added: `session.ReplayAnswers` never runs again a call that started
  a task, ended or not: it answers it with an output saying its result
  follows. `session.OpenTasks` lists the tasks a session started and
  never ended, for a host to resume.
- Added: `tools/agent`'s `WithDetach` child runs as a task under a
  parent that takes tasks: the parent delivers the child's answer as
  the call's late result, and the `WithDetach` function is not called.
  Without one, `WithDetach` is as before.
- Dependencies: agenttool with RFC 0002 (tasks and events).

## v0.0.46 - 2026-12-06

- Fixed: `Agent.DropQueued` replaced the steer signal even when no
  steer was queued, so a tool waiting on `Steered` while only
  follow-ups were dropped never heard a later steer; it now replaces
  the signal only when it drops steers, as a drain does. It also no
  longer subtracts a subscriber's own withdrawn reports from the count
  of outside accepts a delivery under way keeps reporting.
- Fixed: front/control's `Client.DropQueued` answers `ErrNoDrop` only
  when the server says so with its `no_drop` code. It turned every bare
  404 or 405 into `ErrNoDrop`, so a proxy's error or a wrong URL looked
  like an agent with nothing to drop and the cancel silently skipped
  the drop; such a status, from a server that predates `POST /drop`
  too, is now an ordinary error naming it.
- Fixed: front/control's `Client.Accept` answers `ErrNoDelivery` only
  when the server says so with its `no_delivery` code, for the same
  reason: a bare 404 or 405 from a proxy or a wrong URL made a caller
  that falls back on `ErrNoDelivery` send the items another way past an
  error it never saw. Such a status, from a server that predates
  `POST /accept` too, is now an ordinary error naming it.
- Added: `ErrNoDrop` in the root package, the answer to a drop when the
  Control asked is no `Dropper`; front/control's `no_drop` code decodes
  to it, so a client recognises it without importing front/control
  (and net/http).
- Deprecated: front/control's `ErrNoDrop`, now the same value as
  `agentturn.ErrNoDrop`, so `errors.Is` matches either; use the root
  one.
- Docs: `Agent.DropQueued` and the session recorder's `DropQueued` say
  which comes first, the in-memory drop or the record of the
  withdrawal, and what a crash between the two leaves: the input
  dropped but not withdrawn on the record, so a session resumed from
  it hands it back as queued input. The order is unchanged.

## v0.0.45 - 2026-12-05

- Dependencies: every module requires agenttool v0.0.32, up from
  v0.0.30, and openresponses v0.0.22, up from v0.0.20; `session`
  requires agentsession v0.0.43, up from v0.0.38.
- Added: `Agent.DropQueued` and the `Dropper` interface, which empty
  the steer and follow-up queues and return what they held, so a
  front's cancel can withdraw input queued behind a run; `Abort` still
  leaves the queues for the next run. A delivery waiting on a dropped
  item is settled with the new `ErrDropped` and starts no run, and the
  new `QueueDropped` event (`queue_dropped`) tells views to clear their
  queued list; a dropped item whose `Queued` report was not yet
  delivered is never reported.
- Added: session's `RecordedControl` is a `Dropper`: its `DropQueued`
  writes the drop, a custom entry in the new `agentturn:dropped`
  namespace (`DroppedNS`, data `Dropped`) naming the withdrawn queued
  entries, before it returns, and the recorder writes the same for a
  `QueueDropped` report of a drop made on the agent itself. The format
  owes a resume every queued entry no run end closed, so without it a
  session resumed after a cancel handed the dropped input back; the
  recorder now skips the entries such an entry names wherever it reads
  the input a path owes. Interim until agentsession defines a
  withdrawal of queued input.
- Added: front/control serves `Dropper` as `POST /drop`, under the
  control scope that queues, and its `Client` implements it with
  `DropQueued`, so a remote front's cancel clears the input queued
  behind the run it aborts. A Control that offers no drop, or a server
  that predates the route, answers the new `ErrNoDrop`; `ErrDropped`
  crosses the wire as the `dropped` code.

## v0.0.44 - 2026-11-27

- Added: `TurnInput.Provenance`, the provenance an input was handed in
  with (`WithProvenance`): its instruction layers, what sent it and
  what its content holds. A `BeforeTurn` hook and `TurnStart.Arrived`
  carry it, a copy for each reader, for a prompt, a steer and a
  follow-up alike, so a hook can tell a message composed from a layer
  from the person's words. agentturn/front/control carries it on
  `turn_start`'s arrived inputs (`provenance`, absent when there is
  none). (#325)

## v0.0.43 - 2026-11-26

- Added: agentturn/session starts a child the host runs as a fork of
  its parent's session. `Recorder.ForkChild(ctx, spawnID, at)` writes
  the spawn's link, as `StartChild` does, and creates the child's
  session with the parent's entry `at` as its base, so the child's
  path opens with the parent's path to there. An agent seeded from the
  child's session with `AgentOptions` holds the parent's conversation,
  and its requests are recorded with hashes that verify; a child of
  `StartChild` seeded with those items is still recorded with none.
  `ContinueChild` continues a forked child as any other and makes a
  fork a stop cut off after its link, from the base the link names
  under `agentturn:fork_base` (`ForkBaseMember`). `EntryBefore(s,
  callID)` is the base that forks before a call, and `OwnPath(s)` the
  path without the prefix: what the child itself wrote, whatever was
  folded since. `Recorder.ForkChildBefore(ctx, spawnID, callID)` is
  `ForkChild` at that base, for a host forking for a call the parent's
  model holds, and refuses a call the path does not hold with
  `ErrNoCall`. `PrefixPath(s)` is the other part of the path, what the
  fork inherited. `StartChild` is unchanged.

## v0.0.42 - 2026-11-16

- Added: a tool's output carries the trust its tool's flow gives it
  (agentsession RFC 0001, `item`, `trust`). When `agenttool.FlowOf`
  reports a flow for the tool a call was handed to, the output's item
  events carry `Provenance.Trust` with the flow's labels, an empty
  list for a flow that reads neither, and `ToolEnd.Trust` carries the
  same; a tool that states no flow, and a call blocked, deferred or
  never run, carry none. agentturn/session writes it as `trust` on the
  output's `item` entry and on the call's `result` entry, and an output
  a resume appends from a result carries the result's, so a resumed
  session or an evaluator tells a web page's output from a file
  read's. The control front carries
  `ToolEnd.Trust` as `trust`. RFC 0001 draft 0.11. Closes #321.

## v0.0.41 - 2026-11-15

- Changed (breaking for a host that built with `compact.WithBudget(0)`):
  a budget of 0 is no budget: the transform folds nothing for the
  transcript's size, and only a fold asked for, by `FoldNext` or by the
  loop's retry after a context-length refusal, is made. v0.0.40 folded
  on every call under a budget of 0. Under no budget the summary
  request's `max_output_tokens` is `DefaultSummaryMaxOutputTokens`, and
  the person's kept messages are held to `WithPersonTotal`, as given,
  or to the default under `DefaultBudget`: a quarter of it, at most half
  of what the request's settings leave of it. (#318)
- Changed (breaking for a host that read such a run as answered): a
  final answer the provider ended `incomplete` with
  `incomplete_details` whose `reason` is empty ends the run
  `ReasonStopped` with `StopMaxOutputTokens`, as one with no details
  does and as RFC 0001 already had it; v0.0.40 ended it `done`, while
  the record wrote `aborted` and read it back as the output limit's
  stop. `RunEnd.Incomplete` names `max_output_tokens` for both forms,
  live and read back from the record. Part of #317.
- Added: `ChainAfterToolCall` joins several `Config.AfterToolCall`
  hooks: in order, each seeing the result as the hooks before it left
  it; a hook returning no override passes the result on unchanged; the
  first error stops the chain and is returned. RFC 0001 draft 0.10,
  Hooks, which also states the transform's chain rule that
  `ChainTransform` already follows. (#319)
- Added: `(*compact.Transform).SetBudget` changes the budget while the
  conversation goes on, from the next call, under the lock `FoldNext`
  takes; the transform keeps its fold memory and its back-off, a fold
  in flight keeps the budget it began with, `NewLocal`'s default
  `WithMinFold` follows the new budget, and 0 is no budget, as above.
  A host can build the transform before it knows the model's context
  window. RFC 0001 draft 0.10, The request, step 2. (#318)
- Added: `compact.WithModelOfRequest` asks each fold of the model the
  request being folded for names (`agentturn.RequestFromContext`), and,
  for `NewLocal`, under that request's reasoning, so a model switched
  mid-session writes the next summary. `WithModel` wins over it, in
  either order, the reasoning not taken either; `WithRequest` still
  edits the summary request last. (#318)
- Added: `compact.Fold.Budget` and `compact.Fold.Model`, the budget a
  fold, failed or not, was made under and the model its request named,
  `New`'s compaction request included. `session` writes both on every
  compaction's `fold` member (`FoldCall.Budget`, a pointer, nil in a
  record written before this; `FoldCall.Model`, now set for `New` too)
  and on failed and unplaced fold entries; the `fold` member is written
  on every compaction. agentturn writes no entry for the setting change
  itself, which is the host's. RFC 0001 draft 0.10, The record. (#318)

## v0.0.40 - 2026-11-15

- Changed (breaking for a host that read such a run as answered): a
  response the model's provider ended `incomplete` with
  `content_filter` stops the run, `ReasonStopped` with the new
  `StopContentFilter`, before the batch. Its function calls are never
  dispatched: each is answered with the new `RefusedCallOutput`, with
  its item events and no tool events, so `RunEnd.Pending` is empty, the
  next prompt goes ahead and Anthropic is sent a `tool_result` for
  every `tool_use`. No `turn_end` follows its `response_end`, items
  steered in during the turn stay queued, and `RunEnd.Answer` reports
  none. v0.0.39 ran the calls and called the model again, or ended
  `done` with the text beside the refusal as the answer. RFC 0001
  draft 0.9, The turn, phase 7. (#314)
- Changed (breaking for a host that reads only `ReasonDone` as an
  answer): a final answer the provider ended `incomplete` at its output
  limit (`max_output_tokens`), or incomplete naming no reason, ends the
  run `ReasonStopped` with the new `StopMaxOutputTokens`, its details
  on `RunEnd.Incomplete`. `RunEnd.Answer` still returns the cut text;
  the cause and `Incomplete` say it was cut. v0.0.39 ended it `done`,
  and nothing on the end said so. A response cut after calls runs them
  as before. `front/responses` ends the caller's response incomplete
  with reason `max_output_tokens` and the text; `front/a2a` completes
  the task with the text and the details under the new
  `MetaIncomplete` on its status message, A2A having no state for a
  partial answer; a status message with no text carries it when the
  limit came before any. A run the stop hook, the turn limit or a
  terminating result stopped after a response so cut carries the
  details on `RunEnd.Incomplete` too, read back from the record as
  well, and the fronts and `tools/agent` mark its answer the same way. RFC 0001 draft 0.9, The turn, phase 14. (#314)
- Added: `RunEnd.Incomplete`, the refused response's
  `incomplete_details` as the provider gave them, `Extra` members such
  as `anthropic.refusal_category` included, and `RunEnd.Refusal`, the
  text of its refusal parts as the transcript kept them, an
  OutputGuard's replacement in place of the message it replaced. `front/control` carries both on `run_end`
  as `incomplete` and `refusal`. (#314)
- Changed: `front/responses` ends a full run's response incomplete with
  the refused response's details whole, extension members included, and
  a single turn passes a model's incomplete details through whole where
  it kept the reason alone. A full run counts a response's usage at its
  `response_end`, so a refused response's tokens are in the total.
  (#314)
- Added: `tools/agent.ChildInfo.Incomplete` and `ChildInfo.Refusal`,
  the child's `RunEnd.Incomplete` and `RunEnd.Refusal`, also read back
  from the record for a call that runs again. A child the provider's
  content filter stopped now fails the call with
  `agent "x" was refused by its model's provider (content_filter,
  <each extension member of the details, such as
  anthropic.refusal_category: cyber>): <refusal text>`, where v0.0.39's
  default said only that it stopped without a final answer; a host's
  `WithNoAnswer` gets both members. A child whose answer was cut at the
  output limit answers with the cut text followed by the line
  `[agent "x"'s answer was cut short at its model's output limit
  (max_output_tokens)]`, live or answered from the record, and
  `ChildInfo.Incomplete` says it was cut. (#314)
- Changed: `tools/a2a` marks a completed task's answer that front/a2a
  says was cut (`MetaIncomplete`) with the line `[the agent's answer
  was cut short at its model's output limit (max_output_tokens)]`, and
  a task rejected with `FilteredText` fails the call with the refusal
  text from the task's artifacts after it. (#314)
- Added: `front/a2a` rejects the task of a run a content filter
  stopped, with the new `FilteredText` as its status message, as it
  rejects a guard's stop with `RefusedText`. The model's refusal text
  stays in the task's artifacts, with or without an OutputGuard, so
  the caller reads why. (#314)
- Changed (breaking for a reader of the record): `session.Recorder`
  writes a run whose last response ended `incomplete` as `aborted`, as
  agentsession's cascade reads its segment: a content filter's stop,
  an answer cut at the output limit, or any other stop after a
  response so cut, with the cause as `ref`. v0.0.39 wrote `done` or
  `stopped`, which `agentsession.Run.Verify` refuses. The outputs
  closing a refused response's calls are written as the policy's
  rejects, as a withheld response's are. A recorded child run read
  back for a call that runs again reads an `aborted` end whose ref
  names a stop cause other than a guard's as that stop, so a
  terminating tool's output after a cut response is still the child's
  answer and a host's `WithNoAnswer` is still asked; ref `incomplete`
  reads as `max_output_tokens`. This also reads such an end that an
  earlier release wrote for a run with no response of its own as the
  stop, where it read as a failure. RFC 0001 draft 0.9, The record. (#314)
- Dependencies: every module requires openresponses v0.0.20, up from
  v0.0.19: its adapters refuse an input that would end on an assistant
  turn their provider continues as a prefix, and never send an input
  their provider reads with another meaning (openresponses
  docs/extensions.md section 1.8). Nothing here broke: the loop and its
  tests use no provider adapter.

## v0.0.39 - 2026-11-06

- Changed: an abort that arrives after a delivery, `Deliver` or
  `Accept`, is accepted and before the run that takes its items starts
  settles that delivery as aborted and starts no run, though it finds
  no run to stop: the run in flight was past its last drain, delivering
  its end, or had ended. The items stay queued for the host's next run,
  and the delivery returns joined false, no end and `ErrAborted`,
  below, wrapping the abort's cause. An Esc pressed as a run ends is no
  longer ignored when a forwarded steer's run is about to start, and a
  view that aborts at exit no longer leaves that run going under a
  closed store. RFC 0001 draft 0.8, Queues. (#312)
- Added: `agentturn.ErrAborted`, the error of a delivery an abort
  stopped before a run took its items. It wraps the abort's cause, so
  `errors.Is(err, context.Canceled)` still holds for `Abort`, and comes
  with the aborted run's end when the abort reached the run in flight,
  and no end when it found no run to stop. `front/control` carries it
  as the `aborted` error code, so a remote `Delivery.Wait` tells an
  abort from the end of its own wait; an older client still matches
  `context.Canceled` by the cause's code. (#312)
- Changed (breaking for a caller of `Deliver` or `Accept` that read an
  abort as an aborted end with no error): a delivery whose run in
  flight is aborted before taking its items returns the aborted end
  with `ErrAborted`, where v0.0.38 returned it with a nil error. A run
  that took the items and was then aborted still returns its end with
  no error. No released caller reads the outcome: agentconsole's
  `client.Direct` discards the `Delivery`, and dax uses neither yet.
  RFC 0001 draft 0.8, Queues. (#312)

## v0.0.38 - 2026-11-06

- Added: `tools/agent.WithRecord` (`Record`) continues the child a call
  started from the host's record when the call runs again under the
  key of the dispatch that started it, and the tool then reports
  itself keyed (`agenttool.ReplayKeyed`), so the replay rule runs a
  call that was in flight when the process stopped again under its
  key. The child's agent is seeded from the record and its run is not
  marked a retry, so its session goes on at its leaf rather than on a
  new root; its pending calls are answered by the replay rule, and a
  call its policy was deciding goes back to `BeforeToolCall`, so under
  `WithAskParent` the question open when the process stopped is asked
  again under the parent's call. The inputs it had accepted and not
  taken (`Record.Queued`, `QueuedInput`) are handed back to it before
  its run, which takes them under the entries its record holds; a child
  still held, whose call fails input-required without running, keeps
  them queued in the agent `WithSpawn` hands the host, so the run that
  answers its held call takes them. A child that had ended with nothing
  pending returns that end and runs nothing; a call under a new key,
  and a detached one, start afresh as before. A call that repeats a
  hand-off whose child the record does not hold, a recorder made with
  `WithoutChildSessions` or a process that stopped before the parent's
  link, fails with `agent.ErrNoRecord`, the outcome unknown, rather
  than start the child afresh and repeat its work. A nested call to the
  tool, made through `agentturn.Invoke`, is matched by the same rule
  from its `agentturn:nested_call` entries. `session.Recorder.ChildRecord`
  is the loader for a child recorded with `Observe`: it closes the
  child's run the process cut and reads the child's state as
  `AgentOptions`, `Pending` and `ReplayAnswers` do. A recorded end the
  call returns is not written into the child's session again. RFC 0001
  draft 0.7, Composition, As a tool. agentkit wires it in agentkit#124.
  (#297)
- Changed: requires openresponses v0.0.19 and agenttool v0.0.30 in every
  module, and `session` requires agentsession v0.0.38, so a session the
  recorder writes is format 0.21. Nothing here broke: the recorder
  exports no sidecar session to ATIF, and the root does not use
  agenttool's `mcpclient`.
- Changed (breaking for a reader of the record): `session.Recorder`
  writes an owed queued input's marks in agentsession RFC 0001 0.21's
  `visible`, `trust` and `instructions_part` on its `queued` entry,
  where v0.0.37 wrote `agentturn:visible`, `agentturn:trust` and
  `agentturn:instructions_part`. It still reads those from a session
  v0.0.37 recorded, so an input owed across the upgrade is handed back
  marked, and a run end that queues such an input again writes the
  marks in 0.21's members and drops the interim ones.
  `VisibleMember`, `TrustMember` and `InstructionsPartMember` are
  deprecated, kept for a reader of such a session. RFC 0001 draft 0.7.
  (agentsession#278)
- Changed: `session.Recorder` merges a provenance's trust labels into
  a copied item's trust, which agentsession RFC 0001 0.21 lets hold
  more labels than its source, where v0.0.37 refused the item and
  ended the run with its error. An empty provenance trust adds none.
  RFC 0001 draft 0.7. (agentsession#279)
- Added: `TriggerHuman`, agentsession RFC 0001 0.21's trigger kind for
  input a person sent. A host starts a run or queues an input under it
  only for what the person typed. (#303)
- Changed (breaking): `WithProvenance` refuses, with `ErrProvenance`, a
  source of kind `human` beside instruction layers: a message composed
  from layers is not the person's words. (#303)
- Fixed: `session.Recorder` wrote the run's trigger as the `source` of
  every item a run was prompted with, and a queue's context trigger as
  the `trigger` of every queued entry, so a template or a reminder the
  host composed from instruction layers and prompted beside what the
  person typed was recorded under kind `human` beside its
  `instructions_part`, a pair format 0.21 forbids a writer to compose.
  The kind `human` is no longer written for an item that names
  instruction layers, is copied or is hidden, since a message kept out
  of the person's view is not what they typed; such an item keeps the rest of the
  trigger, its `ref` and `source`, without a kind, so a composed
  steer's `queued` entry still says where it arrived from. An owed
  input recorded so by v0.0.37 is queued again as recorded. RFC 0001
  draft 0.7. (#303)
- Added: `Queued.Copied`, set for an item queued with the `Copied`
  mark, carried by front/control's `queued` event as `copied`, and
  `IsCopied`, which reports the mark. (#303)
- Fixed: `session.Recorder` wrote a copied input's `queued` entry
  under the person's trigger with the provenance's trust alone, so the
  copy that drained it was recorded `human` beside `copied_from`, and a
  copy whose source had trust did not match its entry, which
  agentsession's record check reports. The entry now carries the
  trigger without the kind `human` and the copy's merged trust. RFC
  0001 draft 0.7. (#303)
- Added: `compact.Fold.Requested`, set only for a fold
  `Transform.FoldNext` asked for, apart from `Forced`, which a fold the
  loop asks for to retry a request the provider refused as too long
  also sets. `Instructions` is set only beside it. (#306)
- Added: `session.Recorder` writes a requested fold's `compaction` with
  agentsession RFC 0001 0.21's `requested` and `instructions`; a fold
  the budget or an overflow's retry forced carries neither. A requested
  fold that fails says so too: `session.FailedFold` gains `Requested`
  and `Instructions`, written in the same members. RFC 0001 draft 0.7.
  (#306)
- Fixed: `DefaultRetryable` judges an openresponses error by its code
  before its status, and an `insufficient_quota` error is final
  whatever its status: OpenAI sends it as a 429, which was retried
  through the whole backoff before the user saw it. RFC 0001 draft
  0.7, Retry. (#308)
- Added: `Answer.Item`, an output answer as an item for `Prompt`,
  marked with its decider, reason, origin and failure. A prompt that
  opens with such outputs for the pending calls puts them on the run's
  context as `Resume` does, so `session.Recorder` records the answer's
  decision with its decider and reason and marks an `OutcomeUnknown`
  output failed, where a prompt's output could say none of it. RFC
  0001 draft 0.7. (#305)
- Added: `ToolDecision.DeclineText`, the host's text for a declined
  question about a deferred call. `Ask` uses it in place of "declined
  when asked: <reason>", and still ends it with the answerer's note
  named for whoever gave it, so a nested call, a child's call under
  `tools/agent`'s `WithAskParent` and `front/a2a`'s own held call read
  the host's wording without it being put in the person's mouth. A
  call `WithAskParent` refuses beside a declined one uses its own
  hold's text, and so do `front/a2a`'s refusals under `WithEscalation`:
  a call the caller refuses reads the deferral's text, the caller's
  note after it, and a call held beside it its own hold's.
  `ChainBeforeToolCall` takes it only from a deferral of the kind that
  stands, so an asked call never reads a hold's text, and
  front/control's decision carries it as `decline_text`.
  RFC 0001 draft 0.7, Nested calls. (#304)
- Added: `session.Recorder` writes a deferral's decline text on its
  hold decision as `agentturn:decline_text` (`session.DeclineTextMember`),
  and `Pending` and `AgentOptions` read it back, so a call reopened
  from the record, a child's held call among them, is refused in the
  host's words. RFC 0001 draft 0.7, The record. (#304)
- Added: `tools/a2a.WithAskCaller`, which answers a remote task that
  waits only on calls front/a2a's `WithEscalation` put to its caller:
  each is asked of the elicitor of the call that started the task,
  through `Ask`, naming the call, the remote's reason and the remote
  agent, and answered on the same task with an `Approval` carrying the
  answerer's note. `WithSendBy` adds who decided, for a remote whose
  `WithChosenBy` accepts it. With nobody to ask, or other input
  waited on, the call still fails input-required; a round is sent whole
  or not at all, so one cancelled question leaves every escalated call
  of the round to `WithInputRequired`. A detached call's
  task asks nobody, even with an elicitor on the context the host
  prompted with, and keeps `WithInputRequired`. `AskedCall.Callee`
  names the agent that would run an asked call that is not this run's;
  `Ask` names it in the question, quoted, with its reason said to be
  its own (`Agent "<callee>" says: ...`), and leaves the answerer's
  note for its caller to send on. RFC 0001 draft 0.7, Composition. (#296)
- Added: the transform's context names the person's own messages,
  `PersonMessagesFromContext` (`PersonMessages`): the user messages a
  run appended under a trigger of kind `human` that the host did not
  compose from layers, copy or hide. The agent keeps them across runs;
  `WithPersonMessages`, `Agent.SetPersonMessages` and
  `ContextWithPersonMessages` give them for a rebuilt transcript.
  `compact`'s folds keep them verbatim after the summary, as pinned
  items, each up to `WithPersonBound` bytes (`DefaultPersonBound`,
  8 KiB), so after two folds the request still holds what the person
  asked. Only the newest are kept, up to `WithPersonTotal` tokens in
  all (a quarter of `WithBudget` by default, never more than half of
  what the request's settings leave of it, which leaves the summary
  and the kept tail room), so
  the kept messages cannot grow from fold to fold until the request no
  longer fits; the older ones fold into the summary. `WithPin` adds to
  them. `session.TranscriptMarks` reads them from a
  record, a message a fold pinned included, and `session.AgentOptions`
  and `MoveTo` seed the agent with them. A host that relied on a fold
  summarising every message the person typed under `human` passes
  `compact.WithPersonBound(0)`. RFC 0001 draft 0.7, The request.
  (#298)
- Added: `handoff.Team.Offer`, applied on every request to each
  agent's whole tool list, its own tools of the moment and its
  transfers, so a host's filter that removes a tool, a policy's, and
  its tool wrappers reach the transfer tools too. A wrapper must keep a
  transfer's name and result as they are, or the call runs without
  handing off. A tool of the moment that takes a transfer's name fails
  the turn by the loop's distinct-name check, with or without Offer.
  `Config.Tools` still lists every transfer; `ResolveTools` gives the
  offer. The configurations `Team.Config`, `Team.Route` and the switch
  hand out carry it; unset, nothing changes. RFC 0001 draft 0.7,
  Composition. (#307)
- Added: `Agent.Accept`, a delivery in two steps: it returns once the
  items are queued, with a `*Delivery` whose `Wait` (and `Done`) gives
  what `Deliver` returns once the agent has settled it, which it does
  whether or not anyone waits, starting the run that takes the items
  on the caller's values without its cancellation. `Accepter` names it
  for a `Control`, and `NewDelivery` lets another implementation hand
  one back. `front/control` serves it as `POST /accept`, the accept and
  then the outcome on one response, `Client.Accept` takes it, and
  `session.Recorder.Accept` and `RecordedControl` write the `queued`
  entry before the agent accepts. A view forwarding a person's steer
  answers once the agent has it, so a second steer typed while a quiet
  tool runs is not held behind the first's outcome. RFC 0001 draft
  0.7, Queues. (#302)
- Changed: a delivery, `Deliver` or `Accept`, whose run in flight is
  aborted before taking its items starts no run: it reports the aborted
  end and leaves the items queued for the host's next run, so an
  interrupt does not restart the agent with a steer forwarded through
  `Accept`. RFC 0001 draft 0.7, Queues. (#302)
- Changed: a run in flight reports a `Queued` event without waiting
  for its next event: at once, on a goroutine of its own, when no
  event is being delivered as `Queue`, `Steer`, `FollowUp`, `Deliver`,
  `Accept` or `Redeliver` accepts, and otherwise right after the event that is, so a steer accepted while a quiet tool
  runs is reported while it runs. Only a subscriber's own accept made
  while such a report is delivered, with the context it was handed or
  by `Steer` or `FollowUp`, which carry none, waits for the next event;
  a second caller's accept arriving then is reported right after it,
  up to four passes per event, so a subscriber that queues on every
  report under a context of its own cannot stall the run.
  A subscriber's error on such a report ends the run at its next
  event. RFC 0001 draft 0.7, Queues. (#302)
- Changed (breaking for a wrapper that embeds `*Agent`): a type that
  embeds `*agentturn.Agent` and overrides `Deliver` to write first, as
  `session`'s `RecordedControl` does, now also has the embedded
  `Accept`, which skips its write; such a wrapper overrides `Accept`
  too. (#302)
- Fixed: `front/control`'s `POST /accept` and `GET /events` stream
  behind a middleware whose response writer does not implement
  `http.Flusher` but unwraps to one, as `http.ResponseController`
  finds it, rather than answering 500. (#302)
- Added: `front/control` carries `ErrHeld` across the wire as the code
  `held`. (#302)
- Added: `front/control` carries the caller's trigger claim. `Client`
  sends the trigger on its caller's context as a `trigger` member of
  `POST /prompt`, `/queue`, `/deliver`, `/accept` and `/resume`, and
  `WithTriggerClaims(scope)` lets a principal holding scope run its
  input under the claim, its kind and ref defaulting to `control` and
  the principal's name; a claim whose Extra cannot be written is
  refused with `ErrTriggerExtra`. Without the option, or for any other
  principal, input still runs under kind `control`, so a person at a
  terminal whose host trusts their principal now records `human` for
  what they type, where everything through the control front read as
  composed under format 0.21. Both directions are additive on the
  wire: an older server ignores the member, and an older client sends
  none. RFC 0001 draft 0.7, The record. (#303)
- Added: `front/control`'s `Client.Reply` sends the answerer on its
  caller's context (`ContextWithAnswerer`) as an `answerer` member of
  `POST /reply`, which the handler records as who answered under the
  same `WithTriggerClaims` scope, so a person answering a question at
  a terminal reads as `human` rather than `control`. (#303)

## v0.0.37 - 2026-11-04

- Added: `WithProvenance(item, Provenance{Layers, Source, Trust})` lets
  a host or a hook say where an item it composed from text the person
  did not write came from and whether it is trusted: the instruction
  layers a message was composed from (`Layer{ID, Source}`), what sent
  it, as a `Trigger`, and its trust labels (`Trust{Reads}`, agenttool's
  labels; an empty list says the host judged it clean). It marks the
  item as `Hidden` does, wherever the loop takes an item from the host
  (a prompt, `Steer`, `FollowUp`, `Queue`, `Deliver` and
  `Config.BeforeTurn`'s items), and refuses with `ErrProvenance` what
  the record cannot hold: layers on an item that is not a message, a
  layer with no source, an instruction file's with no ID, a layer named
  twice, an empty or repeated label, a source `Trigger.Validate`
  refuses. `ProvenanceOf` reads it back. `ItemStart`, `ItemEnd` and
  `Queued` carry it as `Provenance`, the item's source stands over the
  trigger it was handed in under for that item alone, `Queued.Trigger`
  included, and `front/control` carries it on the wire. (#300)
- Added: `session.Recorder` records an item's provenance on its entry
  in agentsession RFC 0001's members: its layers as
  `instructions_part`, one object for one layer and a list for several,
  so a replay does not send the message again as the person's input;
  its trust as `trust`, except on a copied item, which keeps the trust
  it was copied with; and its source as `source`, over the run's
  trigger, and as the `trigger` of the `queued` entry
  `Recorder.Queue`, `Deliver` and `Redeliver` write for it. Before, a
  message a host composed from an instruction file, a template or an
  MCP server's prompt was recorded as the person's words. (#300)
- Added: an input queued hidden or with a provenance, and still owed
  when the process stops, keeps its marks across the restart.
  agentsession RFC 0001's `queued` entry has no member for them, so
  `session.Recorder` writes them on every queued entry it writes for
  the input, a run end's included, as `agentturn:visible`,
  `agentturn:trust` and `agentturn:instructions_part`
  (`session.VisibleMember`, `TrustMember`, `InstructionsPartMember`),
  and a recorder seeded from the path reads them back, so
  `Recorder.Requeue` hands the input back marked and the item that
  drains it is recorded hidden, with its layers and trust, not as the
  person's visible input. Layers read back in a form the provenance
  rules refuse, as a redaction may leave them, are dropped alone; the
  hidden mark and the trust are kept. The members give way to
  agentsession's own when its `queued` entry defines them
  (agentsession#278). (#300)
- Added: a turn's inputs (`TurnInput.Trigger`, `TurnStart.Arrived`)
  name a prompted or hook-added item's provenance source over the
  run's trigger, as its queued report and its record do. (#300)
- Added: `session.Recorder` refuses a copied item whose provenance
  trust names a label the trust it was copied with does not hold,
  ending the run with an error, rather than drop the label: the format
  has a copy carry its source's trust as written. The item is then in
  the agent's transcript and not in the record, until agentsession lets
  a copy's trust be wider (agentsession#279). `front/control`'s
  doc says the items a client hands in carry no marks to the server,
  by design: a client is the person, and text the person did not
  write is the host's to mark. (#300)
- Fixed: the inputs a cut run owed, queued again after the end a
  `session.Resume` writes for it, are queued as they were. A delivery
  lost `deliver` and its `ref`, so `Recorder.Requeue` handed it back as
  a plain steer that started no run; it is now written again with
  agentsession's `QueuedEntry.Requeue`, members of its own and the
  `agentturn:visible`, `agentturn:trust` and
  `agentturn:instructions_part` marks included.
- Changed: RFC 0001 is draft 0.6. The record states the rule: a loop
  MUST let a host that adds text the person did not write say where it
  came from and whether it is trusted, MUST carry it unread on the
  item's events and refuse instruction layers on an item that is not a
  message, and a recorder MUST record both on the item, never
  `instructions_part` on a non-message. The item's trust MUST hold the
  labels the host knows of each layer it names, a union only the host
  can supply, and a recorder MUST NOT drop a label from a copy. The new
  MUSTs are breaking for a loop or a recorder that does not. (#300)
- Changed: RFC 0001 states the rule for a batch hold, naming the
  members normatively, in The record, the `tool_start` row and Pending
  calls, which
  `session.Recorder` already met: a hold written for a call deferred
  only because another call of its batch was asked about MUST be
  marked held (`agentturn:held`, `session.HeldMember`) and SHOULD carry
  the part of the call the deferral is about (`agentturn:subject`,
  `session.SubjectMember`), and a reader that seeds pending calls MUST
  read both back. A test pins it for a sidecar session read with the
  recorder's read options, through `Pending`, `AgentOptions` and a
  resumed recorder. The new MUST is breaking for a recorder or reader
  that does not. (#299)

## v0.0.36 - 2026-11-03

- Added: `session.Recorder.StartChild(ctx, spawnID)` records a child
  agent the host starts itself, not through a model's function call,
  such as a memory pass after a turn, as a subsession of the session
  it serves (agentsession RFC 0001 0.19, `link` with `spawn_id`). It
  writes the parent's `subsession` link carrying the spawn ID before
  the child's header exists and returns a context naming the child's
  session, derived as `agentsession.SpawnedSessionID`; a run prompted
  with that context and observed by `Recorder.Observe` is written
  there, its header naming the parent in `parent_session` and the
  spawn in `spawned_by`, so verify, the ATIF export and
  `DelegatedWork` reach its work. A spawn ID the session already
  carries is refused with `agentsession.ErrSpawnIDRepeated`, by a
  resumed recorder too, and one outside the format's form with an
  error. A later run of the child under the context continues its
  session, and a child it runs through a tool is its subsession. The
  context carries the spawn, so a recorder resumed on the parent files
  a run under it too, and `Recorder.ContinueChild(ctx, spawnID)` gives
  a context for a spawn the parent's path links, writing nothing and
  reserving the child's call IDs, for a host that kept none, and is
  where a new agent continuing the child takes its context from, since
  StartChild's reserves nothing; a spawn the path does not link is
  refused with `session.ErrNoSpawn`. Made outside the parent's run, or
  after a call child's run ended, the context carries what the
  parent's record quarantined, so a child seeded with the parent's
  items leaves them out: for a session with a live run, what that
  run's writer holds beside what its earlier run's left. An agent a
  hook of the child starts with its context and no call is not the
  spawn again but a child of the child's session, which the recorder
  links there by a spawn ID of its own at its run's start, so
  `DelegatedWork` and the export count it. (#294)
- Fixed: a call child a child session's agent started, prompted again
  through `agent.WithSpawn` after that child's run ended, continues its
  own session under that child's, where it was filed under the
  recorder's own session with an ID derived from the wrong parent. The
  observed run's parent is the session the recorder remembers for the
  ended run, reopened at its leaf, and that reopened writer knows the
  calls its path already links. (#294)
- Fixed: a child session reopened at its leaf, for a record a job
  writes after the child's run ended or an idle child's queued input,
  takes its media form and working directory from its header, where it
  had neither: in a sidecar child the queued entry's media is stored as
  a blob, as RFC 0001 has a recorder do, rather than left inline, and a
  session linked from it takes its media form and directory. (#294)
- Fixed (security): a quarantine made in a request the recorder could
  not describe was not recorded, so it leaked after a reopen. When a
  hook added to the input, or a child's run on a root of its own
  (`agent.ContextWithRetry`) sent the run before it, the response was
  rightly left unhashed (`agentturn:unhashed`) but no `omit` was
  written for what the run's guard quarantined. An agent attached after
  `Resume` and seeded with the conversation whole sent the quarantined
  output to the model again, and from this release so would a child
  `StartChild` or `ContinueChild` starts after the run. This predates
  #294: v0.0.35 and earlier leak after `Resume`. `TurnStart` and
  `ModelRetry` now carry the run's quarantine as `Quarantined`, a copy
  of the items it holds, and the recorder records it as `omit`, outputs
  as the placeholder and other items left out, whether or not it can
  describe the request. A quarantine made after a run's last request,
  by a tool of its last batch before `input_required` or a stop, a hook
  after that request or `Agent.Quarantine` during the run, reached no
  event and leaked after `Resume` the same way, on a hashed path too,
  as did one a `BeforeModelCall` made before refusing the request:
  `RunEnd` and `ModelBlocked` carry `Quarantined` as well, and the
  recorder writes it after their entries as a `config` carrying only
  the `omit` it adds. `Agent.Quarantine` made while no run is active,
  or after its run's end was delivered, raises the new
  `QuarantineAdded` event at once, under the values of the context the
  agent's last run was started with, which the recorder writes the same
  way, in a child's session for an idle child too, one `StartChild`
  started among them, so a resume before
  the agent runs again does not send the item. `front/control` writes
  `quarantine_added` as its type alone and puts no quarantine on the
  wire. (#294)
- Changed: RFC 0001 is draft 0.5. The record states the rule for a
  child the host starts: a subsession linked by a `spawn_id`, the link
  before the child's header, a `spawn_id` never repeated in the
  session. The new MUST is breaking for a host that starts such a
  child and does not record it. (#294)
- Dependencies: `session` requires agentsession v0.0.37, up from
  v0.0.33, so the sessions it writes are format 0.20 and a reader of
  0.18 or 0.19 refuses them. agentsession's `ConfigFromRequestParts`
  now refuses a part carrying a `Hash` or a `Keep`, which it used to
  drop. The recorder clears a host part's `Keep`, and a `Hash` equal
  to its text's, and records the parts with their sources and trust as
  before; a part whose hash is not its text's falls back to the
  instructions string, as parts that do not join do, rather than fail
  the run. (#294)

## v0.0.35 - 2026-11-02

- Fixed: `front/a2a`'s steer into a working task goes through what
  records the conversation when the task's `RecorderFor` returns a
  context carrying a `Redeliverer` (`ContextWithRedeliverer`), so the
  steer is written before the agent holds it and survives a quit, and
  the steers a task left for the message answering its calls go
  through it too. Added `session.Recorder.Redeliver`, which writes the
  queued entry, with `deliver`, first, and hands over an input the path
  already owes under its entry rather than writing it twice, and does
  nothing for one `Requeue` already handed back. A steer's trigger
  names its A2A message in a `message` member, so two steers with the
  same text are two. (#244, #287)
- Fixed: `front/a2a.MaxSteers` counts only the steers a task holds
  untaken: one the agent has taken no longer counts, where all the
  steers since the last run's end did. (#287)
- Fixed: RFC 0001 and `session.MoveTo` say what a rewind does to the
  quarantine: the transcript at the entry is shaped by the `omit` in
  force there, so what was quarantined before it stays out and what the
  branch left quarantined after it does not. (#281)
- Changed, breaking: `Agent.Deliver` starts no run once the last run
  ended on a terminating result, `StopTerminate` or
  `StopPartialTerminate`, and none has started since. It returns the new
  `ErrTerminated` with that run's end and leaves the items queued for
  the host's next run, which takes them before its first model call. A
  detached call's result arriving while the sender's run stops on a
  handoff's transfer therefore reaches the receiver, where it used to
  start a run under the sender's configuration and leave
  `handoff.Team`'s, `front/a2a`'s or the host's switch refused with
  `ErrRunning`. A host whose terminating result was the run's answer
  starts the run with `Continue`. `front/control` carries the
  `terminated` code; the `WithDetach` docs of `tools/agent` and
  `tools/a2a` say so. When no handoff follows the stop, or the handoff
  bound stops it, `handoff.Team` and `front/a2a`'s relay continue the
  agent so it takes the queued delivery, past the bound in one run
  whose own transfer is not followed. (#244, #274, #290)
- Fixed: a quarantine holds for the rest of a conversation served over
  a wire. `front/a2a` keeps each conversation's quarantine across its
  tasks, and `front/responses` across the requests the new
  `WithQuarantineScope(fn)` gives one `QuarantineScope`, the principal
  the host authenticated and a key among that principal's (at most
  `MaxQuarantineScopes`, 256, keys per principal, the least recently
  used let go, so one caller's keys never evict another's; without a
  scope a quarantine lasts one request).
  Each matches the copies of an item a store or a caller hands back, so
  a tool output a guard quarantined in one task or request is sent as
  `QuarantinedOutput` in the next rather than whole. Added
  `WithQuarantineSet`, which gives an `Agent` a host's set, and
  `QuarantineSet.Bind`, `Merge` and `Has`. The session recorder's
  `Attach` has the agent quarantine what the record's `omit` says a
  quarantine left out, so an agent seeded from a store that keeps the
  conversation whole, as `front/a2a`'s is, does not send it again
  after a reopen; it matches as `Bind` does, every copy. A quarantine
  matches reloaded items by content, so a quarantined "yes" leaves out
  every "yes" of the conversation loaded, as RFC 0001 now says. A
  quarantined call leaves out its own output, the one after it, and no
  other call's output under the same call ID. (#281)
- Fixed: `front/responses`' single turn, a request carrying the caller's
  tools, calls its transform under `agentturn.ContextWithRequest` with
  the settings the request will carry, the caller's tools included, as
  the loop does, so a fold against a share of the context window counts
  them. (#279)
- Changed, breaking: `session` writes format 0.16 sessions, which a
  reader of format 0.15 or earlier refuses once the file is raised: the
  recorder writes `result`, `deliver`, `copied_from` and the 0.15
  header promises, and 0.16's `omit.outputs` groups.
- Fixed: a request that sends function call outputs under two
  placeholder texts, a host's trim clearing one as `[cleared]` and a
  quarantine sending another as `QuarantinedOutput`, is described with
  format 0.16's `omit.outputs` groups, a group to each text, rather
  than leaving every later response without a hash. A single text is
  still written as the default group, as format 0.14 reads it. (#233,
  #281)
- Dependencies: every module requires openresponses v0.0.18, up from
  v0.0.15, and agenttool v0.0.28, up from v0.0.24; `session` requires
  agentsession v0.0.33, up from v0.0.28. openresponses' `Reasoning` now carries members of its own, so the
  recorder compares two reasoning settings by their JSON when it writes a
  config delta.
- Fixed: RFC 0001's Composition no longer says a recorder cannot write
  a request that leaves items out of the middle of its history. Format
  0.11's `omit.items`, and 0.14's `omit.outputs` and `omit.images`,
  describe such a request, and only an input the format cannot describe
  costs the responses after it their hash; the reference recorder
  writing those omissions is #233.
- Changed: RFC 0001 is draft 0.4. The record states how the sessions a
  recorder creates are described, the root and each child alike. A
  section, Changes in draft 0.4, lists what the draft added and marks
  the new MUSTs a draft-0.3 loop, front or recorder can fail as
  breaking, as Versioning calls them. The draft is made coherent: a
  resume's answer has no default decider while a question's answer is
  `human` when it names none; a resume's approved batch runs at turn 0;
  the record table names `agentturn:unhashed` and the decider on a
  question's answer; the conformance recorder rule names the `omit` and
  `result` MUSTs; resolved open questions are gone. The scenario corpus
  adds `deliver`, `pending-returned`, `model-blocked`,
  `call-completed-by-response`, `calls-pair-by-item-id` and
  `fold-retry`, and its runner a `fold` transform, `no_done`,
  `at_index_zero`, `guard` and `code` errors and `deliver_at`; the RFC says which rules a scenario cannot express.
  `TranscriptFromContext`'s doc says it is the quarantined view.
- Fixed: `session.Start` writes the harness `WithHarness` names in the
  root session's header when the header names none, as every child
  session's already did; a header that names one keeps it. (#219)
- Fixed: a child session the recorder creates takes the media form of
  the session whose call spawned it, so a sidecar parent's child is a
  sidecar session too. (#283)
- Changed: a child session the recorder creates for a named
  configuration starts with an `info` entry carrying `Config.Name`, so
  a store lists children by name; a child session reopened for a later
  run keeps the name it has. Observed children and children written
  from their items alike. (#292)
- Fixed: `Recorder.Observe` writes an observed child's `queued` reports.
  One that names the child's run goes to that run's session; one that
  names no run, an input steered or delivered while the child was idle,
  is held until the run that takes it starts and written to its
  session, so the drained item carries `queued_from` and its trigger as
  `source`. Before, the observer dropped them and the item was written
  bare. (#289)
- Fixed: with the instructions recorded as parts, the recorder writes a
  configuration change as a delta whenever one describes it, rather than
  a replace whenever the delta is no shorter. A switch between agents
  with disjoint tools was a replace, which starts the parts afresh, so
  the hand-back after it repeated every part's text; it now names them
  by hash. (#235)
- Added: `Answer.Failed`, `Answer.WithFailed`, `ContextWithFailures`
  and `FailedFromContext`. An output answer may say it reports that the
  call failed; `OutcomeUnknown` sets it, and `Agent.Resume` carries it
  unread on the run's context, as it carries an answer's reason and
  origin. `front/control` carries it on the wire as `failed`.
- Changed: `session`'s recorder marks an output's item entry `failed`
  (format 0.14) when the call's `tool_end` carried the tool's error, or
  when the answer it is reports a failure, as an outcome-unknown output
  does, whether a host gives it or `ReplayAnswers` does. A refusal, a
  block or the loop's own for an unknown tool or bad arguments, is
  recorded by its reject and not marked. (#278)
- Changed: a dispatch a later subscriber refuses is withdrawn with the
  format's withdrawal, a `reject` carrying `withdrawn: true` with the
  refusal as its reason, in place of the `agentturn:withdrawn` custom
  entry, so any reader of format 0.14 reads the call as never started.
  `Pending` and the recorder still read the custom entry on paths an
  earlier version wrote, and no longer read a withdrawn dispatch on the
  path as one off it. RFC 0001's open question on such a dispatch is
  closed. (#119, #278)
- Fixed: in a fork whose own dispatch of a call in its prefix was
  withdrawn, `Pending` reads the call from the session the fork was made
  from, as for a call the fork never dispatched, with the origin's key
  and, when it completed there, its output as `Ran`. It read the call as
  one the file cannot say about.
- Added: `ToolEnd.Cut`, set when a cancellation or a failure cut the
  call off before it had a result of its own, so its output is not
  appended; `front/control` carries it as `cut`.
- Changed: `session`'s recorder writes format 0.15's `result` for a call
  whose tool returned while another call of its batch still runs,
  durable before its `tool_end` returns, since the batch appends the
  outputs only once every call has settled; the last call of a batch to
  settle, and a batch of one, write none. `ReplayAnswers` answers a call
  with a result and no output with that output, so a process that dies
  mid-batch no longer runs a finished call again, and the recorder
  appends it with no decision before it. An answer `ReplayAnswers` takes
  from a branch's output, or from a result, is marked failed when that
  output was. (#273)
- Changed, breaking: a call a record holds a `result` for and no
  output is pending as the new `PendingReturned`. `Pending` gives it,
  with the result as `Ran`, in place of `PendingAborted`, so
  `MayHaveRun` is false and `Agent.Resume` refuses an approval of it
  with `ErrCallAnswered`. The recorder refuses a decision or a
  dispatch for a call whose result is on the path, one it wrote itself
  included, with agentsession's `ErrCallReturned`, so its tool does
  not run again. A host that answers pending calls itself answers a
  returned call with `Ran`. (#273)
- Changed: the header `session.Start` writes when the caller's names no
  records, and a child session written from its events, promise `result`
  as well, since the recorder writes one for every call that settles
  while the rest of its batch runs: a reader may take a dispatched call
  with neither a result nor an output as one whose tool had not
  returned. (#273)
- Docs: `Config.ToolProvider` says the loop never closes what a
  provider returns, and that a provider building tools that own a
  resource caches them per session and closes them itself; RFC 0001's
  configuration section states it as a SHOULD and its open question on
  who closes a provided tool is closed. (#95)
- Added: `RunEnd.Failure`. A subscriber or a hook that fails for a
  reason of its own while the run is being aborted is still joined into
  `Err` beside the cause, and is now reported on its own as well, so a
  consumer that reads the reason still finds a recorder that could not
  write. `front/control` carries it as `failure`; RFC 0001 states the
  member and closes its open question on it. (#83)
- Fixed: the item an `ItemStart` or `ItemUpdate` of a streamed item
  carries is a snapshot of it as accumulated at that event. It was the
  accumulator's own copy, so a subscriber that kept the event, as a
  view's render queue does, drew the item as later deltas left it: an
  assistant message's `ItemStart`, sent empty, drew the whole answer.
  The copy shares strings and copies the item, its content lists and
  their streamed parts, nothing proportional to the text. RFC 0001's
  Events states the rule. (#218)
- Added: `ContextWithTurn` and `TurnFromContext`. The context of
  everything a turn calls, its hooks, the transform, the model and the
  tools, carries the turn's number beside the run ID; it is 0 outside a
  turn and in a resume's approved batch. (#275)
- Changed, breaking: a model call that fails with an error wrapping
  `ErrGuard`, as a moderation wrapper around the model marks its
  refusal, stops the run with `ReasonStopped` and `StopGuard` and the
  error on `RunEnd.Err`, without a retry, and closes the calls the stream completed before it
  with `WithheldCallOutput`. It ended `ReasonError` before. (#275)
- Fixed: a model guard error after the response began is the output
  guard's stop in the record too: the loop delivers that response's
  `ResponseEnd` marked withheld before the outputs that close its calls
  and marks the end withheld, so the recorder writes the response
  incomplete with `content_filter` and the outputs as `policy`'s rejects
  after it. It wrote anonymous rejects before a failed response, and the
  run end disagreed with its segment. (#275)
- Added: `compact.MarkFold` and `compact.IsFold`. The model call a fold
  makes for itself, `NewLocal`'s summary and `New`'s compaction call,
  runs on a context marked so, and a model, a wrapping streamer or a
  replay tells it from a turn's by `IsFold` when the call arrives,
  rather than by a request with no tools and no instructions.
  `WithRequest` no longer asks callers to leave those empty. RFC 0001
  states the rule and closes its open question. (#88)

- Fixed: the session recorder describes a request whose input differs
  from what the path holds by edits the format can describe, rather
  than leaving it unhashed. Item entries left out with their order
  kept, function call outputs sent as placeholder texts and the
  image parts of all but the last few sent as one placeholder are
  written as a `config` entry whose `omit` names them, `items`,
  `outputs` and `images`, before the response, and the response
  carries its hash. A handoff that trims the transcript between runs,
  a transform that keeps a window, or a host that clears old tool
  results now verifies; an item left out and sent again is a replace.
  Only an input the format cannot describe, an item added or
  rewritten, is still unhashed. RFC 0001's The request states the rule
  and drops the paragraph that said a transform's change to the input
  could not be described. (#233)
- Added: `session.Recorder.Omit(ctx, ids...)`, for a host that names
  the entries it trimmed instead of leaving the recorder to find them,
  and `session.ErrNotOmittable` for an ID that names no item entry of
  the context. (#233)
- Fixed: a recorder seeded from a path whose `omit` sends outputs or
  images as placeholders holds those items as the path holds them, not
  as the placeholder.
- Changed: `session.Transcript`, `TranscriptModels`, `AgentOptions` and
  `MoveTo` give the agent the context as the `omit` in force sends it:
  the item entries it lists left out, and the outputs and image parts
  it reaches as its placeholders, so a host's trim the record describes
  holds after a restart instead of coming back whole. Reasoning the
  `other_models` rule leaves out is still given, since the loop leaves
  it out by its attribution and sends it again to its own model. (#233)

- Fixed: the context a hook or tool runs under carries the run's
  reasoning attribution, so a run a tool starts over the parent's
  items, such as a `tools/agent` child on another model that
  `WithCallConfig` opens with the conversation so far, leaves out the
  reasoning the parent's model produced instead of sending it to a
  provider that refuses it. The child's recorder describes the
  omission with `omit.items`, so its request still verifies. The
  hooks' contexts carry it as well, `BeforeTurn`, the transform,
  `BeforeModelCall`, `OutputGuard` and `ShouldStopAfterTurn` beside the
  tool hooks. (#242)

- Fixed: in a sidecar session the recorder converts media as it
  writes. Each inline medium an item, queued, result or compaction
  entry holds, an image, video or file carried as a data URL, base64 or
  percent-encoded, in a message, a tool output or an item type the
  library does not model such as `computer_call_output`, is stored as a blob before
  the entry and named by its `sidecar:` reference, and the request hash
  is computed over the request with the same substitution. The loop and
  the model keep the data URLs. A host no longer converts media in an
  after-call hook and resolves it again in a model wrapper. Each blob
  is put once per recorder, with the media type of the data URL it
  replaced (agentsession's `TypedBlobWriter`), and the session is given
  that type for it when the store holds types per session, or, over an
  RFC 0003 client, the blob is put again the first time a session names
  it, so a child naming its parent's blob after the upload's grace still
  reaches it with its type; a data URL
  whose type a store cannot keep stays inline. (#284)
- Fixed, breaking: a resumed, reopened or rewound sidecar session no
  longer hands the agent `sidecar:` URLs, which every provider, and
  openresponses' `ClientAdapter`, refuses. `session.AgentOptions`,
  `Transcript`, `TranscriptModels`, `Pending`, `OwedNotes`,
  `ReplayAnswers`, `MoveTo` and `Recorder.Requeue` resolve each
  reference to a base64 data URL of the type the session holds for the
  blob (agentsession's `ReadSessionBlob`, which over RFC 0003 reads the
  blob for the session), `application/octet-stream` for a blob held
  with none, through the reader `session.WithBlobs` names;
  `Recorder.ReadOptions` carries the recorder's: a `WithMedia` writer
  that reads gives the bytes, and the store holding the session its
  type, so a remote client kept for media alone resumes. Reading a sidecar
  session's media with no reader is now `session.ErrNoBlobReader`
  rather than a transcript a provider refuses, so a host calling
  `AgentOptions(s)` on one passes `rec.ReadOptions()...`.
  `Transcript`, `TranscriptModels` and `OwedNotes` take `ReadOption`s.
  (#284)
- Added: `session.WithMedia(bw)`, the blob writer a sidecar session's
  media is stored with when it is not the store's; `session.WithBlobs`
  and `session.ErrNoBlobReader`. (#284)

- Changed: the session recorder no longer encodes the whole transcript
  several times a turn. It keeps the canonical JSON of each item as it
  recorded it, encodes each item a request carries at most once a turn
  and compares the two, builds the request hash from those bytes, keeps
  the request's settings without its input for the retry comparison,
  and leaves the input out before it builds a config entry. An item a
  hook edits in place after it was recorded is compared and hashed as
  it was sent, never as the bytes recorded before the edit. The kept
  bytes of items a fold or an `omit` takes out of the context are let
  go. (#282)

- Added: `Agent.WhileIdle(fn)`, which runs fn while no run is active
  and refuses every run start until fn returns, the check one step with
  a run's start, and `Agent.SetReasoningModels`, the setter beside
  `WithReasoningModels`. (#220)
- Changed, breaking: a rewind is one operation, as RFC 0001 now
  requires; added `session.MoveTo(ctx, agent, recorder, entryID)`: it
  rebases the record and replaces the agent's transcript, pending
  calls, owed notes, reasoning attribution and reserved call IDs with
  what the record holds at the entry, under `WhileIdle`, so a prompt
  raced into it is refused rather than failing the move. A failure
  after the record moved puts the record back, and the error names an
  undo only when the undo failed. It replaces the five calls a host
  made by hand. (#220)

- Fixed: `Recorder.Rebase` takes an input the agent holds as already
  queued on the new branch only when the branch owes an entry holding
  the same input in the same mode under the same trigger, so a `MoveTo`
  that fails after the record moved and moves it back writes no
  duplicate `queued` entry and leaves the leaf where it was; an entry
  for the same item that something else brought is left to that input,
  and this one is queued on its own entry with its trigger. (#220)

- Changed, breaking: a model call refused with a guard's error before
  the attempt committed to an answer raises `ModelBlocked` in place of
  its `response_end`, where it delivered an empty withheld
  `response_end`; the event carries the request sent and the new
  `ModelBlocked.Usage`, what the provider reported. The session
  recorder writes the refused call as an `agentturn:model_blocked`
  record with the request's hash and that usage, as for a
  `BeforeModelCall` guard, rather than an empty response, so a call
  that may have been billed is counted. `front/control` carries `usage`
  on the wire. (#275)

- Changed, breaking: a nested call made again when its parent runs
  again keeps its ID and its key. Under one parent, the k-th
  invocation of a tool with JSON-equal arguments matches the k-th
  nested call of that tool with those arguments on the pending call's
  new `PendingCall.Nested` (`NestedRecord`), in any order: one that
  ended is given its recorded result without running, its `ToolStart`
  and `ToolEnd` marked `Replayed`; one handed to its tool that never
  ended runs again under its recorded key as agenttool's replay rule
  allows, else is given the outcome unknown; an invocation with
  nothing left to match is new. `ToolStart.Invoked` carries the
  arguments a nested call was invoked with. A run that leaves a call
  pending carries the nested calls it made under it. `session`'s
  recorder writes a nested call's hand-off as a `dispatch` phase entry
  carrying its key, durable before the tool runs, and its end with the
  output's parts and whether it was cut or withdrawn, and
  `session.Pending` reads them into `Nested`. RFC 0001's open question
  on a key for a nested call is closed. (#261)

- Added: `Deliverer`, the delivery a `Control` may offer beside `Queue`,
  which `*Agent` implements. `front/control` serves it as `POST
  /deliver` under `ScopeControl`, answering whether the items joined the
  run in flight and the end of any run the delivery started, and
  `Client.Deliver` implements it; a served `Control` that offers none
  answers `ErrNoDelivery`. A remote party cannot tell from `/queue` and
  `/state` whether a run will still take a steer. (#288)

- Fixed: a delivery is recorded as one. `Queued.Input` says how an input
  arrived, and `session`'s recorder writes format 0.15's `deliver: true`
  on a delivered input's `queued` entry, again after a run end that
  closed it. `Recorder.Deliver` writes the entry before the agent takes
  the input, as `Recorder.Queue` does, so a delivery that arrives while
  the agent waits on an approval survives a quit. `Recorder.Requeue`
  hands an owed delivery back with the new `Agent.Redeliver`, so the
  turn that takes it reads it as `deliver`, not as a steer; the host
  starts the run that takes it with `Continue` when nothing else will.
  `front/control` carries `input` on the queued report. (#244)
- Fixed: a child session written from an observed child's events
  promises `queued` in its header, as the root does, since the recorder
  writes the child's queued reports. An input an observed child accepts
  while its run's end is being delivered, reported naming no run, is
  written to the child's session when it is reported, so it is on the
  record whether or not the child runs again; before, it waited for a
  run that might never come.

- Fixed: a child opened with its parent's conversation records that
  conversation as copied, not as its own. The new `Copied(item)` mark,
  carried unread as `Copied` on the item events, is set by
  `tools/agent`'s `WithCallConfig` on the items it takes from the
  parent, the placeholder outputs of the calls in flight among them;
  `session`'s recorder writes them with format 0.15's `copied_from`,
  naming the parent session and the entry each repeats, with its
  `trust`, and writes no decision for the copied call, where it wrote a
  `reject` for its placeholder output before. agentsession's ATIF export
  then reads them as copied context. (#243)
- Fixed: an answer a fork gives a call in its prefix with the output
  its origin recorded writes that output with `copied_from` naming the
  origin's entry and carrying its `trust`, so a reader reaches the
  origin's child session for the call, which the fork's own record
  cannot link. (#237)
- Changed: `front/control` carries `copied` on the item events.

- Fixed: `Agent.Continue` runs when the steered items queued for its
  first turn end in something the model can answer, so a delivery a
  host handed back with `Redeliver` starts the run that takes it,
  although the transcript ends with the model's answer; before, it was
  refused with `ErrCannotContinue`. (#244)
- Changed, breaking: `session.Recorder.Requeue` returns `(int, bool)`,
  the count of the inputs it handed back and whether a delivery is
  among them, so the host knows to start the run that takes it with
  `Continue`. (#244)

- Fixed: a delivery the agent refuses leaves nothing owed. `Agent.Deliver`
  refuses during a `WhileIdle` hold with the new `ErrHeld` (still
  `ErrRunning` to `errors.Is`), and `State.Held` says a hold is in
  force; `Recorder.Deliver` writes no `queued` entry then, and an input
  whose entry was written before the agent refused it, or before a
  write failed, is neither handed back by `Requeue` nor written again
  after the next run end. Before, it was owed after every run end and
  delivered again after a restart, twice when the caller had retried.
  `Recorder.Queue` does the same for a refused queue. `front/control`
  carries `held` on the state. (#244)

- Fixed: a copied item that names no entry, such as the placeholder
  output a child's copy gives a call in flight, carries the trust of the
  parent path it was copied from, as format 0.15 asks, so a label the
  parent read reaches the child. The recorder reads the parent session
  for it, and fails the write rather than name an entry without its
  trust when it cannot. (#243)

- Fixed: `ReplayAnswers` gives an output a fork's origin recorded whole,
  its item ID and members of its own included, so the fork's copy is the
  entry it names; the recorder names a copy's entry only when it writes
  that entry's item unchanged, and otherwise the session alone with its
  path's trust, so `VerifyCopies` holds. (#237)

- Fixed: a prompt holding an item type that cannot be compared no
  longer panics the loop when the hidden and copied marks are stripped.

- Fixed: a nested call given its recorded result after a restart gets it
  whole: the terminate hint, its recordable details as
  `RecordedDetails`, and for a refusal `Blocked` and its reason on the
  replayed `tool_end`, beside the output and the error's text. The
  recorder writes them on the nested call's end entry. The error's Go
  type does not survive the record; its text does. (#261)

- Added: `session.Recorder.Control(a)`, the agent's `Control` with
  `Queue` and `Deliver` going through the recorder's, which write the
  `queued` entry first. A host serves it with `front/control.Handler`,
  so a remote delivery made while the agent waits on an approval
  survives a quit. (#244)

- Fixed: a function call the stream opened and never completed, which
  only the terminal response lists whole, is put in the transcript with
  its `item_end` before `response_end`, under the ID decided when it
  opened, and a call the response lists that the stream never opened is
  decided and put there the same way. Before, the batch ran such a call
  though the transcript did not hold it, and after a reused output index
  ran it under another call's ID, so the next request sent an output
  with no call and a recorder failed the run. The response's calls pair
  with the attempt's by item ID, the model's call ID or open order,
  never by output index, the completed calls first, by item ID or by
  call ID and arguments, so a call completed at an index another call
  opened at first runs once, under its own ID. RFC 0001 The model call
  and Invariants. (#236)

- Changed, breaking: a retry the policy's `Revise` moves to another
  model, and a `BeforeModelCall` hook that does, keeping the input the
  loop built, sends that input rebuilt for the model the request
  names, without the reasoning another model produced; and the
  reasoning an attempt produced is credited to the model its request
  named, not to `Config.ModelName`. Before, the fallback was sent the
  primary's reasoning, the next turn on the primary was sent the
  fallback's, and a recorder left both responses unhashed. Provider
  refusals of another issuer's reasoning were already answered by
  openresponses v0.0.18. RFC 0001 The request step 3 and Retry. (#286)

- Added: `(*compact.Transform).FoldNext(instructions)` makes the next
  `Transform` call fold whatever its budget, with instructions for that
  fold alone, which `NewLocal` sends after the summary prompt; the fold
  is reported to `WithOnFold`, so a recorder writes it, and
  `Fold.Forced` and `Fold.Instructions` say it was asked for.
  `WithMinFold` still guards it; the back-off after a failed fold does
  not. It is what a host's compact-on-request command calls. (#277)
- Added: an attempt the server refuses as `context_length_exceeded` is
  never sent again unchanged. With a transform configured, the loop
  rebuilds the request once with a fold asked for, marking the
  transform's context with `ContextWithFoldRequest` (`FoldRequested`),
  and sends it as a retry reported by `model_retry`, whatever the retry
  policy and without counting against it: `MaxAttempts`, the backoff
  and `Revise` see the policy's attempts alone, while `model_retry`
  numbers every call. After a `Revise` the fold-retry keeps the revised
  model and settings, which the transform weighs. A transform that
  cannot shorten it ends the run with the refusal, as before. RFC 0001
  The request step 2 and Retry. (#277)

- Changed: the transform's context carries the settings the request
  will carry, built before the transform runs, as
  `RequestFromContext` (`ContextWithRequest`), a copy. `compact`
  counts the instructions and the tool definitions in its budget with
  `EstimateSettings` (`WithSettingsEstimator` replaces it; a transform
  given `WithEstimator` alone weighs items alone, since its units are
  its own), so long instructions or many tools now fold a transcript
  sooner. `compact.Estimate` weighs each image, an `input_image` part
  or an image `input_file`, in a message or a function call output, by
  its visual cost, `ImageTokens` from a PNG, JPEG or GIF header and
  `DefaultImageTokens` (1600) otherwise, not by its base64, so a
  screenshot no longer folds the transcript at every step. RFC 0001
  The request step 2. (#279)

- Changed: RFC 0001 The transcript says an item under a provider's
  slug, such as `anthropic.redacted_thinking`, is kept by the filter and
  sent for whichever model is configured, and that leaving it out for
  another provider is the adapter's (openresponses v0.0.18,
  docs/extensions.md section 1.6). `Config.Model`'s doc says a host
  whose model is an `openresponses.ClientAdapter` over a provider's own
  API builds it with `WithProviderSlugs`, without which it forwards such
  an item and the provider refuses the request. Nothing in the loop or
  the record changes. (#285)

- Added: a quarantine. `Agent.Quarantine(items…)`, or
  `agentturn.Quarantine(ctx, items…)` from a hook such as a
  `BeforeModelCall` guard that found an injected instruction, names
  items, by identity, that every request from then on leaves out, or,
  for a function call output, sends with `QuarantinedOutput` in place of
  its output; a quarantined call is left out with its outputs. The
  loop applies it after the transform and the filter, keeps every item
  in the transcript, applies a hook's quarantine to the request that
  hook was given, and passes it to runs a tool starts over the
  conversation. The session recorder writes it as `omit.outputs` and
  `omit.items`, so every later response still verifies, a host's trim
  that clears other outputs under another text included: each text is
  a group of format 0.16's `omit.outputs`.
  `Agent.Quarantined` lists the items. A quarantine covers everything
  a request is built from: the transform reads it,
  `QuarantineFromContext`, a `QuarantineView`, and `compact` leaves
  quarantined items out of what a fold sends its summarizer and folds
  again when a quarantine
  reaches a prefix it already summarised; when a `BeforeModelCall`
  guard quarantines an item the transform folded into that request,
  the loop builds the request once more. A tool's
  `TranscriptFromContext` is the quarantined view. A run a tool starts
  takes the quarantine as it stands then. `QuarantineSet` with
  `ContextWithQuarantineSet` carries one through `Run` and `Continue`,
  and `front/responses` carries one across a handoff's legs and builds
  its single caller-tools turn under one, so a guard's `Quarantine`
  there leaves that request (`QuarantineSet.Apply`). The record
  and its exports keep the items as they arrived. RFC 0001 The request
  step 3. (#281)

- Changed, breaking: a decision an answer to an asked call makes is by
  the decider the answer names, agenttool's `Answer.By` (`human`,
  `policy`, `agent`), or `human` when it names none, where `Ask` wrote
  `human` whatever answered; an answer naming a decider the session
  format does not know is refused, and the deferral stands. The
  answer's note reaches the model as a user message only for `human`,
  and as a developer message for a rule or another model, on a
  question `Ask` puts and on a tool's own question alike; outside a
  run, and in a decline's reason, it is named for whoever gave it
  ("The policy said: …"). `front/control` carries `by` on a `Reply`'s
  answer, kept only for a principal holding the `WithChosenBy` scope,
  as for `Resume`, and `human` otherwise; a chosen decider the format
  does not know is refused on both routes. RFC 0001 Nested calls,
  Pending calls and resume. (#267)

- Added: `front/a2a`'s `WithChosenBy(func(ctx, principal) bool)` lets
  a host name the principals that may say who decided an approval, as
  `front/control`'s `WithChosenBy` does. `Approval.By` (`human`,
  `policy`, `agent`), a `by` member of the `agentturn.approval` data
  part, is recorded on the decision only when the host's check passes;
  without the option, or when it says no, an approval naming a decider
  is refused as before, and an unknown decider is refused always. A
  rule's or another model's approval note reaches the model as a
  developer message. RFC 0001 Pending calls and resume. (#291)

- Added: `agentturn.InputRequired`, an interface a composition tool's
  input-required error implements, with `PendingCalls()` naming what
  its callee waits on in one shape, `WaitingCall{ID, Name, Args,
  Callee}`: tools/agent's `InputRequiredError` names each deferred call
  of the child, the child's run as the callee, and tools/a2a's each
  call the task's status message lists, else the question, the task as
  the callee. One `errors.As` replaces a type switch per tool; the `Is`
  methods stay. (#84)
- Added: `tools/agent.WithAskParent` puts a call the child's own hook
  defers to the elicitor of the call that started the child, with
  `agentturn.Ask`, so an accept runs it and a decline refuses it inside
  the child. A call the child's policy held only beside an asked one
  follows its batch's answers: once every call asked about in its batch
  was accepted, a resume of the child approves it as the policy decided
  it; once one was declined, it is refused, unrun, by `policy`, and the
  child goes on; only when nobody answered does it stay held. Only when
  nobody can be asked does the call fail with input-required, naming
  what waits. `ChildInfo.Items` holds the items of every run of the
  call. RFC 0001 Composition (as a tool, as a peer) states the rule,
  and its open question "Input required as an interface" is closed.
  (#84)

- Fixed: a task `front/a2a` starts under `WithStart`'s or
  `WithTransfers`' receiver, the conversation's next message after a
  transfer, gives the receiver the executor's `ToolElicitor` and
  `ToolRecorder` when it has none, as a `WithHandoff` switch within a
  task already did, so a call its hook holds is asked rather than
  refused. `front/responses` does the same for a request's start and
  for a `WithHandoff` receiver, which inherited neither. RFC 0001
  Composition. (#234)

- Docs: `front/a2a`'s package doc has a Durability section: the
  conversation store and the SDK's task store are the host's, a durable
  task store goes in through `RequestHandler(a2asrv.WithTaskStore(…))`,
  and when a task is lost the next message on its context lists the
  calls it left pending again under a new task. A test pins that path.
  RFC 0001 Composition (as a peer) states the rule. (#257)

- Added: the `handoff` package, the in-process handoff every product
  with more than one agent wrote again. `handoff.New(agents…)` builds a
  `Team`, each agent's configuration gaining a terminating
  `transfer_to_<agent>` tool (`ToolName`) per handoff it offers
  (`To{Agent, Filter, Enabled}`); `Team.Run` prompts an agent and
  follows each transfer: it applies the handoff's filter once with
  `SetTranscript` (`RemoveAllTools` is the Agents SDK's
  `remove_all_tools`), switches with `SetConfig`, the receiver
  inheriting the sender's `ToolElicitor` and `ToolRecorder` where it
  has none, and continues under a `handoff` trigger naming the sender,
  returning the path of agents. At `MaxHandoffs`, by default
  `front/responses.DefaultMaxHandoffs` (10), it takes the last transfer
  without running the receiver, so the next input goes to the agent the
  transcript names, and returns `ErrTooManyHandoffs`. `Team.Route` is the
  `front/responses.Route` both fronts' `WithTransfers` take, so the same
  team is served over either. This reverses #96's "a handoff needs no
  package". RFC 0001 Composition states the rules a host taking a
  handoff meets, and its open question on the handoff is closed. (#274)
- Changed, breaking: `front/a2a` and `front/responses` bound the
  `WithHandoff` switches one task or request follows,
  `WithMaxHandoffs(n)`, `front/responses.DefaultMaxHandoffs` (10) by
  default, where a pair of agents handing back and forth ran until the
  host declined or the task was canceled. At the bound the caller is
  told: `front/a2a` fails the task with a status message, and
  `front/responses` fails the response with a `model_error` of code
  `too_many_handoffs`, both matching `ErrTooManyHandoffs`
  (front/responses', which front/a2a and `handoff` share); the
  conversation keeps the last transfer, so under `WithTransfers` its
  next input starts with the receiver. (#274)
- Fixed: RFC 0001, the README and `Agent.SetTranscript` say a handoff's
  trim between runs must leave a transcript the loop can continue. When
  a trim leaves the sender's preamble, a model output, last, the
  receiver's run takes a developer message naming the transfer, the
  sender and the receiver, `front/responses.HandoffNote`, as its input,
  in `handoff.Team.Run` and both fronts, rather than the trim adding it
  to the transcript: the loop appends it and a session recorder writes
  it once, so every later request in the conversation keeps its hash.
  `Team.Trim` and `TrimHandedOff` add no note, and a later task or
  request finds it in the history. Added `responses.HandoffNote` and
  `responses.TransferName`. (#276)

- Fixed: `session.Recorder.Elicitor` writes the decider the answer
  names (`agenttool.Answer.By`) on the answer entry, and the label it
  was built with only when the answer names none; a rule's answer was
  recorded under the wrapper's label while its decision said `policy`.
  (#267)

- Fixed: an answer to a tool's own question that names a decider the
  session format does not know is refused, as agenttool RFC 0001
  requires and as `Ask` already did: the tool gets an error, and the
  note is not said, where it was passed to the tool and its note said
  as a developer message. (#267)

- Security, breaking: a nested call a tool makes with `Invoke` that the
  policy defers is put to the run's elicitor, and its decision hook sees the
  run's elicitor, never one the invoking tool put on its own context.
  A tool could install an elicitor of its own and approve the call its
  policy deferred, under any decider it named. A host that relied on a
  tool's own elicitor answering its nested calls sets
  `Config.ToolElicitor`, or puts it on the context the run is prompted
  with, instead. RFC 0001 Nested calls.

- Added: `handoff.Team.Resume` answers pending calls and follows the
  transfers the resumed run ends on, as `Run` does; `Team.Handoff` and
  `Team.Trim` are what the fronts' `WithHandoff` and the new
  `WithHandoffTrim` take, so a team served through `front/responses` or
  `front/a2a` relays a transfer within a request or task with the
  handoff's filter applied, where serving it through `Route` alone
  dropped its filters. A front's trim applies to the receiver's runs in
  that request or task; the stored conversation keeps the history whole.
  (#274)

- Fixed: under `front/a2a`'s `WithEscalation`, a call the policy held
  only beside an asked one is released only when every approval in the
  caller's message accepts; when the caller refuses one, the held call
  is answered with a refusal, unrun, by `policy`. It was released, and
  ran, whatever the caller answered.

- Fixed: a handoff's trim through a front holds for the receiver's
  later tasks and requests. Under `WithTransfers` and `WithHandoffTrim`
  each starts from the conversation trimmed at every handoff the route
  finds (`front/responses.TrimHandedOff`), as the receiver saw it when
  it took the handoff, while the stored or sent conversation keeps the
  history whole for routing. Before, a later task showed the receiver
  the sender's tool history again. RFC 0001 Composition states it.
  (#276)
- Added: `tools/a2a.WithDetach(fn)`, the background remote call. A
  detached call returns once the remote agent names a task it has not
  finished, with an output saying it is running; its callee is recorded
  as a peer; the task is followed on the run context, by its stream or,
  under `WithBlocking`, by a send that returns at once and `tasks/get`
  every `WithPollInterval` (at least `MinPollInterval`, 50ms), and `fn`
  gets its end, the task completed, failed or waiting on input or
  credentials. An abort of the
  parent's run cuts it (tasks/cancel, recorded); the batch or the run
  ending does not. Until it returns on a running task the call is an
  ordinary one: its own context ends it, its callee is its subsession,
  and a task it fails on is cancelled. The `WithInputRequired` hook is
  called on the run's context. `tools/a2a.Answer(final)` is the output a call would
  have returned. The host delivers the result with `Agent.Deliver`
  under the new `agentturn.CalleeTrigger(callID, task)` (kind
  `TriggerCallee`), and `session.Recorder` writes an item that arrived
  under it with format 0.14's `from_link` naming the call's `peer`
  link, after a restart too. RFC 0001 Composition and the record's
  `item_end` row state it. (#290)
- Added: `front/a2a.WithDeliverWhileBusy()`, an opt-in steer of a
  working task (A2A §3.3.3); refusing a busy conversation stays the
  default. A message naming the working task is handed to its agent as
  a delivery under the caller's trigger and answered with the task; the
  task continues the agent while the delivery is still queued after a
  run, keeps it for the answering message when the run stops for input,
  and drops it when the run fails or is cancelled, or the input-required
  task is cancelled; a task holds at most `MaxSteers` (16) steers not yet
  taken and refuses the next. A message naming
  only the context is still refused as busy; a data part or declared
  caller tools are refused while the task runs. The steer is served by
  `Executor.RequestHandler`; a handler built with `a2asrv.NewHandler`
  refuses it, as before. `tools/a2a.Steer(ctx, client, info, parts...)`
  sends one, to the task a `WithDetach` call follows among others. RFC
  0001 Composition, as a peer, states it. (#287)
- Fixed: `front/responses`' single turn, served when the caller
  declares tools, builds its request once more when a
  `BeforeModelCall` guard quarantines an item the transform folded into
  that request, as the loop does, so the summary the model is sent
  never carries the quarantined text. RFC 0001 The request, step 3,
  says a front building its own request does so. (#281)
- Changed, breaking: `front/a2a`'s `Executor.RequestHandler` returns the
  A2A server's handler wrapped in one of its own, inside the
  interceptors, so a steer's caller is authenticated and its ownership
  of the task checked before the message reaches a running agent; a
  host that type-asserts the handler, or relies on it being the SDK's
  own, gets the wrapper. (#287)

## v0.0.34 - 2026-10-26

- Added: `control.WithChallenge`. A `front/control` handler sends the
  value as the `WWW-Authenticate` header on every 401 it writes: its
  authenticator's refusal and the refusal with no authenticator
  configured. RFC 9110 §15.5.2 requires the challenge on a 401; the
  package ships no authentication, so the program names its scheme, for
  example ``WithChallenge(`Bearer realm="dax"`)``. Without the option
  no challenge is sent, as before.

## v0.0.33 - 2026-10-25

- Changed: `front/control` and `front/a2a` ship no authentication
  (breaking). Each says what a request may do and the program decides
  who it is from. Removed: `control.BearerTokens`, which a program
  replaces with a `control.Authenticator` of its own over the
  credentials it issues, returning `control.ErrUnauthenticated` for one
  it does not accept; `control.WithBearerToken`, which a program
  replaces with `control.WithHTTPClient` and a `RoundTripper` that adds
  its Authorization header; and `front/a2a`'s `BearerTokens`, which a
  program replaces with a `front/a2a` `Authenticator` whose
  `Principal` checks its tokens and whose `Name` and `Scheme` say what
  the card declares (`"bearer"` and a2a-go's
  `a2a.HTTPAuthSecurityScheme{Scheme: "Bearer"}` for what
  `BearerTokens` declared). Scopes and which method needs which,
  `Principal`, `Authenticator`, `WithAuthenticator`,
  `WithInsecureNoAuth`, `PrincipalFrom`, `ErrUnauthenticated` and
  `ErrForbidden` with their wire codes, the refusal of every request
  without an authenticator, front/a2a's ownership guard and the
  `WWW-Authenticate` challenge are unchanged.
- Changed: `front/a2a`'s `WithAuthenticator` no longer names an
  `Authenticator` with an empty `Name` "bearer". `New` panics on one
  with a `Scheme` and no `Name`, rather than serve a card that leaves
  the scheme out; one with neither authenticates and declares nothing.
  `Executor.Secure` declares the scheme the program names.

## v0.0.32 - 2026-10-25

- Fixed: `session`'s recorder writes through `agentsession.Writer`
  when the store has it, falling back to `Append`, so it learns what
  the store reports (#268). An append reported with `Reopen` is
  durable but left the session out of step: the recorder opens the
  session again at once, or before the next entry, which fails if the
  reopen still does. Before, `Recorder.Rebase` of the session the
  store had replaced moved a leaf the store no longer appended at, so
  the next entry landed at the store's head and not at the rewind; and
  `Start`, `Resume` and `Continue`, whose appends a store can report
  with `Reopen` too, seeded from and returned the replaced session.
  They now use the store's. `Durable` is not read: a header that
  promises dispatch records, as `Start`'s does by default, has the
  jsonl and cas stores make a dispatch durable before they acknowledge
  it, and `false` is also what a store that does not report durability
  says. `Unresolved` is not read either; what is unresolved is the
  host's to supply. The recorder's doc says both.
- Added: `session.WithReopened`, called with the root session the
  store opened again, for the host to use from then on.
- Added: `session.ErrSessionReplaced`. `Recorder.Rebase` checks its
  session against the store's `Open` and refuses any other with it.

## v0.0.31 - 2026-10-24

- Changed: a batch's calls wait for the calls agenttool's
  `Executor.Preceding` says they run after, in place of the one before
  each in its chain from `Executor.Chains`. A call of an
  `agenttool.Barrier` tool is dispatched once every call before it in
  the batch has been settled, `AfterToolCall` included, and the calls
  after it once it has been; the calls between two barriers run
  alongside each other. So `read read bash read read`, with a barrier
  `bash`, takes three steps where a `Sequential` `bash` took five. A
  batch with no barrier runs as before. RFC 0001's execution and
  cancellation rules say so, and a new scenario, `cancel-mid-barrier`,
  pins the cut order: the segment that was running ends first, then
  the calls of each segment not yet started, in the batch's order. The
  scenario tools take a `barrier` property.
- Dependencies: agenttool v0.0.24, up from v0.0.23, in every module:
  the release that adds `Barrier` and `Executor.Preceding`.
- Dependencies: `session` requires agentsession v0.0.28, up from
  v0.0.27. A redacted session now hashes independently: a redactor
  gives each redacted response the `request_hash` of the request the
  redacted session rebuilds for it, so readers verify and replay it
  with no exception for redacted entries. The test that resumes a
  redacted session now redacts as that rule says, with
  `SetRequestHash`, and expects every response to verify, the
  redaction's included.

## v0.0.30 - 2026-10-17

- Added: the scenario corpus RFC 0001 promised, `testdata/loop/`, and
  RFC 0001 draft 0.3, which specifies it (#259). Each scenario is a
  JSON file that drives an agent through its runs against a scripted
  model and scripted tools, with the decisions, the cancellations, the
  subscriber failures and the queued items it needs, and gives the
  events, the end and the transcript the agent must deliver, matched as
  subsets so a scenario pins only what its rule says. The eighteen
  scenarios cover the set the Conformance section listed and a few its
  rules need: a clean `done`, tools then `done`, preflight's settled
  calls, a deferred call resumed by output, by approval and by a
  refusal that terminates, a prompt refused over a pending call,
  blocked, unanimous and partial terminate, the turn limit, a retry
  that delivered nothing and one that held a reasoning item, a
  cancellation mid-batch, a subscriber failing during one, a nested
  call, a steer and a follow-up. `TestConformance` runs them against
  the reference loop through the exported API alone, as another
  implementation's runner would against its own. The RFC now invites
  other implementations, and says a scenario changes only with the
  rule it pins. Writing the scenarios turned up two rules the reference
  kept and the draft did not state, now written down: a batch a
  cancellation or a failure cuts off has no `turn_end`, and a deferred
  call's place in `turn_end`'s tool results holds an empty result; in a
  sequential batch the cut calls end in the batch's order.
- Dependencies: `session` requires agentsession v0.0.27, up from
  v0.0.24, so the sessions it writes are format 0.13, which a reader of
  0.12 refuses once the file is raised. Every module requires agenttool
  v0.0.23, up from v0.0.22, and openresponses v0.0.15, up from v0.0.14.
- Fixed: `session`'s recorder writes no `redacted` member on an entry it
  appends, so a redacted session it resumes takes its run as native
  entries. Two entries it copies from ones it read could carry the
  member when agentsession held it among the members it does not
  define, as it does one in a form the format does not define: a
  callee link copied onto another branch, and the copy of the env in
  force a child is written. Both now clear it
  (`agentsession.ClearRedacted`).

## v0.0.29 - 2026-10-13

- Fixed: a `front/a2a` cancel of a task its last run left input-required,
  arriving with no run active, settles what the task left pending in its
  conversation instead of only marking the task canceled (#255). Each call
  the task's status message listed, the caller's own and those put to it
  under `WithEscalation`, the call held beside one included, is refused
  with `agentturn.Refuse`: the output, and the answer's reason, say "the
  caller <principal> canceled the task, so this call was not run". The
  refusal runs on the conversation's agent with what `WithRecorderFor`
  attached, under the caller's `{Kind: "a2a", Ref: principal}` trigger
  and naming nobody as the decider, as an `Approval`'s refusal does, so a
  session recorder writes each as a refusal of the held call, and the run
  ends without calling the model. The stored conversation holds no
  unanswered call, the calls put to the caller are forgotten, and the
  conversation's next message starts clean. The cancel is refused as not
  found for a principal who may not write the conversation; a
  conversation another task has moved on in, answering the calls or
  listing them again under its own task, is left as it is; a cancel with
  a run active aborts it as before. The settlement runs apart from the
  cancel's request, so a caller that hangs up after sending it still has
  the calls settled.
- Added: `front/a2a`'s `WaitingStore`, kept beside the transcript as
  `EscalationStore` is, names the task each conversation waits on; a
  cancel settles only that task's calls. `MemoryStore` implements it;
  with a store that does not, the executor keeps it in memory, and after
  a restart a cancel settles the calls the task listed when they are
  every call the conversation holds unanswered. A store that outlives
  the process should implement `WaitingStore` and `EscalationStore`,
  ideally writing the waiting task with the transcript; the in-memory
  fallbacks keep one entry per conversation that waits on its caller.
- Fixed: a `front/a2a` run lets go of its record and its conversation
  before it writes the task's final status, so a cancel sent the moment
  a caller sees input-required finds no run and settles, rather than
  finding the finished run still registered and settling nothing. A
  cancel that comes before the status reaches the SDK settles too, since
  the conversation waits on the task by then. a2a-go v0.3.15 can still
  answer a cancel that arrives while it holds the finished execution
  with `ErrTaskNotCancelable` (the TODO in its local manager's
  `handleCancelWithConcurrentRun`): the conversation is settled, but the
  SDK's task store keeps the task input-required, so a later message on
  it is refused as answering no pending call, or runs as a new turn, and
  a retried cancel ends it canceled.
- Fixed: a `front/a2a` message on a task that a cancel ended while the
  message was on its way ends canceled without running, and a cancel
  finds a run from the moment the run holds its conversation. The mark
  that does this serves one message and lasts a minute.
- Changed: a `front/a2a` message carrying a `function_call_output` when
  the conversation has no pending call is refused as invalid params,
  rather than stored as a second output of a call already answered. A
  caller that retries an answer after the callee lost its conversation
  now gets invalid params, where its output used to be stored as an
  orphan the model could not take.
- Changed: `session` requires agentsession v0.0.24, so the sessions it
  writes are format 0.12, which a reader of 0.11 refuses once the file
  is raised.
- Added: `session`'s recorder writes the records `tools/a2a` writes as
  link entries of the call, where it wrote custom entries: a `Callee`
  record (`agentturn:a2a_callee`) as the subsession link
  (`agentsession.NewCalleeSubsessionLink`) for relation `subsession` and
  the peer link (`NewPeerLink`) for `peer`, naming the URL, task and
  context; a `CancelSent` record (`agentturn:a2a_cancel`) as the cancel
  notice (`NewCancelSentLink`) naming the latest link of the call to the
  same URL and task on the path, so `agentsession.Session.Callees`
  reads each callee, its dispatch, whether a cancel was sent and whether
  the output came from it. It reads the records' JSON by namespace and
  imports neither `tools/a2a` nor a2a-go. A record it cannot write as a
  link is the custom entry it was, so none is dropped: one that does not
  decode, carries a member the link has no place for (a newer
  `tools/a2a`'s), names another relation or none, or names no URL or no
  call the session holds; one a nested call made through
  `agentturn.Invoke` wrote, since a link would say the callee answered
  the outer call; and a cancel whose callee's link is not on the path.
  A call dispatched again after a restart reaches a new task and gets a
  link of its own beside the first.
- Added: an output `session.ReplayAnswers` gives from a branch a rebase
  left brings that dispatch's callee links with it, as it brought a
  child's subsession link, each copied whole, members the library does
  not define included, and each cancel notice is written again naming
  the copy, since a notice names its link by entry ID. A copy cut short,
  by a failed append or a crash before the answer, is finished on the
  next attempt rather than written again. Nothing is copied once the
  call has a dispatch on the new branch, so a stale answer given after
  the call ran again there does not file the branch left's links under
  that dispatch; the same holds for a child's link. The copies precede
  the answer decision, so `Callees` reads each as belonging to no
  dispatch of the new branch and not answered: the output is the
  harness's answer, and the answer's reason ties it to the branch left. A fork copies none of
  its origin's, as it copies no child's link: it started none of that
  work and sent none of those cancels, and its `fork_of` reaches the
  origin, which holds them.
- Fixed: `session` read a subsession link naming a callee in another
  system, or a cancel notice, as a link to a child session of the store
  when it looked for the child a replayed output came from.
- Changed: a `tools/a2a` subsession call that ends input-required (with
  no `WithInputRequired` hook, a hook that returned
  `agentturn.ErrInputRequired` or its `WithInputRounds` spent) or
  auth-required gives its task up: the model's next call starts a new
  task, so nothing would come back to this one. It sends `tasks/cancel`
  for the task as a given-up call does, not waited on and bounded by
  `CancelTimeout`, and records a `CancelSent` after the `Callee`; the
  `InputRequiredError` and the model's output are unchanged. A peer's
  task under `WithoutCancelOnAbort` is left asking, and a call aborted
  while its hook holds the question cancels once. A host that resumed a
  subsession's task by the IDs in `TaskInfo` must now build the tool
  with `WithoutCancelOnAbort`. Where the `session` module's recorder
  writes the records as links, such a call now reads in agentsession's
  `Callees` as cancel sent and not answered; the callee's question is in
  the call's output.
- Changed: a `tools/a2a` subsession call cancels every task it leaves
  unfinished, not only the one it ends on: when the remote agent's reply
  to an answer moves to a new task or comes as a message, the task it
  answered was last seen asking and is cancelled too, on the abort path
  as on a normal end. Each task gets its own `tasks/cancel` and its own
  `CancelSent` naming it, after its `Callee`, and none is cancelled
  twice. A task known only from a message answer is not cancelled.
- Changed: when the remote agent's reply to an answer is a message, the
  call writes a `Callee` record for the message, with the URL and
  context and no task, once per call, besides the task's; it comes
  before the `CancelSent` of the task left asking and before the output,
  so agentsession's `Callees` reads the message's link as the one that
  answered.

## v0.0.28 - 2026-10-11

- Added: `tools/a2a` records the callee a call reaches, through
  `agenttool.WriteRecord`, as soon as it is known: a `Callee` record
  (namespace `agentturn:a2a_callee`) with the URL the call was sent to,
  the task and context IDs, or the context alone for an answer that is a
  plain message, and the relation, `subsession` by default and `peer`
  under `WithoutCancelOnAbort`. A call dispatched again reaches a new task
  and writes a new record; the answers on one task do not. The URL is the
  endpoint the client sent to when the client carries the new
  `ObserveEndpoint` interceptor, and none otherwise, since the tool cannot
  tell which endpoint a client it did not build calls; `New` changes
  nothing on the client. A record whose write failed is written again.
- Added: a record that cannot be written while the task runs fails the
  call, which gives the task up; once the remote agent has answered, the
  answer is returned and the failure is on `TaskInfo.RecordErr`.
- Changed: a `tools/a2a` call given up before its task ended, its context
  ended, the call failed, or the call returned while the task still
  worked (a stream that closed early, a polling client's answer), sends
  `tasks/cancel` for the task from a goroutine of its own, bounded by
  `CancelTimeout`, and returns without waiting for the task to reach
  canceled; it records a `CancelSent` (namespace `agentturn:a2a_cancel`),
  after the `Callee` if that was not yet written, which says the stop was
  asked for, not that the work stopped. `WithoutCancelOnAbort` leaves a
  peer's task running and records no cancel. A task waiting on input is
  left as it is, and a call that ends with a message answer cancels
  nothing. A blocking call given up before the remote agent
  answered has no task ID to cancel.
- Added: `tools/a2a`'s `WithInputRequired(fn)` answers a task that enters
  input-required inside the call, on the same task, at most
  `WithInputRounds` times (`DefaultInputRounds`, 8); a hook that cannot
  answer returns an error matching `agentturn.ErrInputRequired` and the
  call ends with an `InputRequiredError` as before.
- Added: `front/a2a`'s `WithAuthenticator`, with `BearerTokens` (the
  token compared as a hash with every known one, the scheme in any
  case): `Executor.Interceptor`, installed by `Executor.RequestHandler`,
  authenticates every call from its metadata on every method and
  transport and refuses an unauthenticated one before the executor or the
  task store sees it; each task and conversation belongs to the principal
  that created it, claimed as soon as the answer names it (`Owners`, kept
  by a `ConversationStore` that implements it, as `MemoryStore` does,
  else in memory, or `WithOwners`), and a call about another's, a
  message continuing it or referencing another's task, tasks/get,
  tasks/cancel, resubscribe or the push configuration, is refused as not
  found, as is a stored conversation whose owner was lost; tasks/list is
  not served; the executor runs no task for a call that did not pass the
  interceptor; each task's run is prompted under the
  trigger `{Kind: "a2a", Ref: principal}`. `Executor.Handler` answers an
  HTTP request early with 401, and `Executor.Secure` returns a copy of a
  card that requires the scheme once.
- Added: `front/a2a`'s `WithEscalation`, which requires
  `WithAuthenticator` (`New` panics without it), puts a call of the
  agent's own tool its policy defers to the caller instead of the serving
  side's elicitor: the task enters input-required with the call among the
  status message's data parts, the policy's reason as text and under
  `MetaEscalatedCalls`, and the caller answers with an `Approval` data
  part (`ApprovalPart`). Only the calls the policy deferred in that task
  may be approved, as the policy decided them, its rewrite of the
  arguments, which the question shows, and its note included; a call held
  only beside an asked one is not put to the caller but released by the
  policy with the caller's answers; they are kept beside the conversation
  (`EscalationStore`, which `MemoryStore` implements), so a re-ask keeps
  the policy's reason. The answer's run is under the caller's principal,
  the decision names nobody (the executor cannot tell a person on the
  caller's side from a program), and an approval naming its decider is
  refused; the caller's note reaches the model as "The caller
  <principal> said: …" in the user's voice, or in a refusal's output.
  `MetaPendingCalls` lists only the calls to the caller's own tools.
- Changed (breaking): `front/a2a`'s `ItemsFromMessage`, which reads a
  caller's message, takes from a typed data part only a user message or a
  `function_call_output`; a developer, system or assistant message, a
  `function_call` or any other item is refused as invalid params, so a
  caller cannot give the agent instructions in the developer's voice or
  forge its past turns.

## v0.0.27 - 2026-10-11

- Fixed: a person's accept note on a call `Ask` puts to them about a
  nested call the loop never runs through `Invoke` reaches the model
  again, once, as a user message after the asking call's batch outputs.
  Since v0.0.24 it was held under the nested call's ID, which no batch
  call reads. `Ask` now ties the nested call to its `Parent` as `Invoke`
  does, and a note about a call nothing ties to a batch is held with the
  call whose tool asked.
- Fixed: a note said under a call no call of the batch takes is held
  with the batch, in the order said, rather than left where nothing
  reads it; a note that names no call is kept by `SetTranscript` and by
  agentturn/session's `OwedNotes`, since nothing says it is gone.

## v0.0.26 - 2026-10-11

- Added: `Recorder.Elicitor` writes who answered on the answer entry,
  as `Elicitation.Source`, when the replier named itself on
  `Agent.Reply`'s context with `ContextWithAnswerer`, as `front/control`
  names its principal. (#240)
- Added: `Pending` sets `PendingCall.Question` from the record's open
  question, and `ReplayAnswers` takes the reason it appends from there
  (`OpenQuestion.Reason`), so a host or a front that reads the pending
  call, rather than the record, knows the call was waiting on a person.
  (#241)
- Added: the recorder writes an `agentturn:withdrawn` custom entry
  (`WithdrawnNS`, `Withdrawn`) after a dispatch the loop withdrew
  (`ToolEnd.Withdrawn`), and `Pending` reads a call whose every dispatch
  was withdrawn as `PendingUndispatched` rather than `PendingAborted`,
  so a subscriber registered after the recorder that fails on
  `tool_dispatch` no longer leaves a call the record says may have run.
  Its replay runs it, not as a run again. A live recorder counts
  withdrawals as one seeded from the path does, so both write the same
  decisions. (#119)
- Added: the hold decision keeps the deferring decision's own note as
  the member `agentturn:note` (`NoteMember`), and `Pending` reads it back
  onto `PendingCall.Decision`, so after a restart the loop says a held
  call's policy note once when an approval releases it (agentturn's
  release note).
- Added: the notes waiting on the pending calls, or owed after outputs a
  failed run appended, are on the record as `agentturn:held_notes`
  entries (`HeldNotesNS`, `HeldNotes`, `HeldNote`), each note with its
  item, mode, trigger and call. The recorder writes the whole set on
  every `notes_held` event, an empty one included, and at the run's end
  when it differs. agentturn v0.0.25 reports every note held before the
  first output it waits on and gone only after its own item, so the
  record holds each note from before its outputs until after its item,
  and a process that dies anywhere between, with no run end, loses
  nothing a person said. `Pending` puts the last entry's
  notes on the last pending call; with nothing pending the new
  `OwedNotes` gives those whose call's output is on the path, and
  `AgentOptions` seeds them with `WithNotes`. Notes whose items the path
  already holds after the entry, from a run that died before reporting
  them gone, a flush cut part way or a rebase to an entry in between,
  are not restored, so they are not said twice. A restored note keeps
  its call, so a note an answer brings again after the restart is said
  once. The `Rebase` doc and the README's recipe restore owed notes with
  `SetNotes(OwedNotes(s))` beside `SetPending(Pending(s))`.

## v0.0.25 - 2026-10-11

- Fixed: every note is reported held (`notes_held`) before the first
  output or item it waits on is appended, and reported gone only after
  its own item is, so a recorder that keeps the last report holds each
  note from before its outputs until after its item, and a process that
  dies in between loses nothing. v0.0.24 appended a Resume's output
  before reporting its note, and reported nothing at all for a Resume
  with no approvals or for a batch that completed, whose notes went
  straight from the hook, the approval, a released call or a question
  under the call to the transcript. A Resume's note whose output then
  fails to go in is not kept held, as before.

## v0.0.24 - 2026-10-11

- Changed, breaking: `PendingCall.Notes` is a `[]Note`, each note with
  the item, how it arrived (`Mode`) and the trigger its `item_end`
  carries, so a note held across runs is appended as it would have been
  had nothing waited: a hook's note stays the tool's, not the Resume's.
  `front/control` carries them.
- Fixed: a note is held once per call. A call's held notes stay with it
  until it runs or is refused, and a note equal to one already held for
  that call (same mode, same message) is not held again
  (`Note.CallID`). So a hook that decides a cut or withdrawn call again
  and gives the same note, or a host that retries an approval with the
  same note, says it once, where v0.0.23 said it twice; a different note
  is said too, after it. A person's note on an approval the hook defers
  again stays held with the call and follows its output when it finally
  runs, or the refusal when it is refused: a person's words are never
  dropped.
- Changed, behaviour: the note of a decision that held a call
  (`ToolDecision.Note` on a Defer) is the policy's, and the loop says it
  itself, as a developer message after the batch's outputs, once, when
  an approval through `Resume` releases the call, in process or from
  `PendingCall.Decision` after a restart. The restart half needs the
  record to keep the hold decision's note, which agentturn/session does
  in its next release; until then a resumed session's held call carries
  no note. `Answer.Note` is only what the
  answerer said at answer time: a policy engine releasing the calls it
  held must not put its hook's note there, or it is said twice. The
  release note goes through the same per-call de-duplication, so a note
  already held for the call is said once. The docs of `ToolDecision.Note`
  and `Answer.Note` say so.
- Fixed: a note leaves the waiting set only once it is in the
  transcript, so a subscriber failing part way through leaves the rest
  waiting, and an answer's note waits from the moment its output is in
  the transcript, even when a subscriber then fails on that output's
  `item_end`; with no call left pending the run's end carries them as the
  new `RunEnd.Notes`, which the agent appends first in its next run
  (`SetTranscript` drops them). A Resume's note on an output answer
  waits from the moment that output is appended, so a Resume that fails
  after it keeps the note.
- Changed, behaviour: an answer's note is said in its answerer's voice.
  A note on an answer `By` "human", or by nobody, is a user message as
  before; one on an answer by anyone else, `policy` or `agent`, is now a
  developer message, so a policy's or a reviewing model's words no
  longer reach the model as the user's. This holds for output answers
  and approvals alike. The docs of `Answer.Note` and `Resume` say so.
- Fixed: `ChainBeforeToolCall` makes a call held (`ToolDecision.Held`)
  only if every deferring hook held it. A call one hook held beside
  another and a later hook asked about was kept held, so a front, or a
  kit after a restart, released it without asking; now the ask stands,
  with its reason and subject.
- Added: the `notes_held` event (`NotesHeld`), the whole waiting set
  each time it changes, when it grows and when it shrinks or empties, so
  a recorder that keeps the last report holds exactly what waits and a
  process that dies after an output loses no note. `front/control`
  carries it.
- Added: `WithNotes`, `Agent.SetNotes` and `State.Notes`, to seed and
  read the notes a failed run owed (`RunEnd.Notes`), with their mode,
  trigger and call, for an agent rebuilt from a record. `SetTranscript`
  keeps each owed note while its call's output is in the new transcript.
  A note with no item is left out wherever notes are seeded or decoded.
- Changed, behaviour: a person's words are a user message on every path.
  What a person says answering a tool's own question, and with an
  accept `Ask` puts to them under a run's hook or tool, is now a user
  message of its own, held with the call and said after its batch's
  outputs, where v0.0.23 made it a developer message "The user said:
  ..." (for `Ask`, folded into the decision's `Note`). The decision's
  own `Note` stays the policy's, a developer message. `Ask` outside a
  run still folds the note into the decision's `Note`.
- Changed, breaking on the wire: `front/control` sends a pending call's
  `notes` as objects (`item`, `mode`, `trigger`, `call_id`) where
  v0.0.23 sent bare items. A new client reads either; a v0.0.23 client
  fails to decode a `run_end` or `state` from a new server that carries
  notes, so upgrade clients with servers. `state` carries the owed
  notes.
- Fixed: the README says the replier names itself with
  `ContextWithAnswerer`, not with the run's trigger.

## v0.0.23 - 2026-10-11

- Fixed: the recorder writes a hold decision's `Subject` and `Held` as
  the members `agentturn:subject` and `agentturn:held`
  (`session.SubjectMember`, `session.HeldMember`), and `session.Pending`
  reads them back onto `PendingCall.Decision`, so a front over a
  resumed session asks about the part of the call it asked about
  before the restart, and asks nothing about a call held only beside
  another. A hold written by v0.0.22 or earlier has neither. (#238)
- Added: `PendingCall.Question`, an `OpenQuestion`: the question a
  person was asked under the call and had not answered when its run was
  cut, with its message, the ID of the entry that asked it and the call
  it was about. `OpenQuestion.Reason` is the text a replay's answer
  carries for it. `front/control` carries it, so `State` over the wire
  says the call was waiting on a person. agentturn/session's `Pending`
  sets it from the record in the release after this one. (#241)
- Changed: one rule for a note. Whatever a person said reaches the
  model after every output of the batch it belongs to, and nothing
  comes between a model's calls and their outputs:
  - An accept's note on a nested call, which `invoke` dropped, follows
    the batch of the call that made it, at any depth (#245).
  - A Resume's notes follow every output of the Resume, the approved
    calls' included, where an output answer's note used to come before
    the approved calls' outputs and split them from their calls, which
    Chat Completions and Messages refuse (#239).
  - What the user says answering a tool's own question reaches the
    model as `The user said: <note>` after its batch, whatever the
    tool does with it.
  - A run's notes go to its own batch: a child agent run inside a tool
    takes the notes its tools' questions get, rather than the parent.
  - A person's note on an approval and the note the hook then gives
    the call both reach the model, the person's first; a hook that
    defers the call holds the person's note with it.
  - A batch with a deferred call, or one cut by an abort or a failure,
    the cut calls' own notes included, holds its notes until the run
    that answers the waiting calls has appended their outputs. The new
    `PendingCall.Notes` carries them on the last pending call, so
    `RunEnd`, `State`, `WithPending` and `front/control` hand them out:
    a caller of `Run` passes them back after its outputs, and an agent
    seeded with the pending calls appends them. A Resume's own notes
    are held only once its outputs are appended, so a Resume that fails
    before then leaves the notes as they were. `SetTranscript` keeps
    them while one of the calls they wait on is still pending, and
    drops them with the calls. agentturn/session keeps them in the
    record in the release after this one.
  The docs of `ToolDecision.Note`, `Answer.Note`, `Resume`, `Ask`,
  `Config.ToolElicitor`, `PendingCall.Notes` and `SetTranscript` say so.
- Changed, breaking: `Control.Reply` and `Agent.Reply` take a context,
  on which the replier names itself with the new `ContextWithAnswerer`.
  `QuestionClosed.By` carries it, and `WatchAnswerer` hands it to an
  elicitor that wraps the agent's, so a recorder can write who answered
  beside the answer. Nothing else names the answerer: not the run's
  trigger, which a question's event context carries, so a subscriber
  that replies with that context without naming itself is unattributed.
  `front/control` names its principal on `Reply`'s context, so an answer
  names the principal as a run start does, and `Client.Reply` takes the
  caller's context. agentturn/session writes it on the answer entry in the
  release after this one. (#240)
- Changed, breaking: `front/control` records an answer to `Resume` as
  decided by `human`, whatever `By` the client sent, unless the
  principal holds the scope the host names with the new `WithChosenBy`.
  A host whose client answers over the wire with `By: "policy"` (or
  `agent`) records `human` until it gives that principal a scope and
  names it with `WithChosenBy`. A client holding only `answer` can no
  longer make a person's decision read as a rule's. (#240)
- Changed: a subscriber observes. `Control`'s doc says an error a
  subscriber returns is a failure, never a decision; it ends the run
  with `ReasonError`, except on a nested call's `tool_dispatch`, whose
  failure goes to the invoking tool: refusing a call is `BeforeToolCall`'s and asking a
  person is a `Question`. `tool_dispatch`'s doc no longer tells a host
  to register a vetoing subscriber before the recorder. (#119)
- Added: `ToolEnd.Withdrawn`, set when a subscriber failed on the call's
  `tool_dispatch`, so the tool never ran, and carried by
  `front/control`. A recorder that wrote the dispatch first can now say
  the hand-off was withdrawn; agentturn/session does in the release
  after this one, so such a call reads as never started rather than as
  one that may have run. (#119)

## v0.0.22 - 2026-10-10

- Added: `ToolDecision.Subject`, the part of the call a decision is
  about when the hook decided on a part (one command of a compound
  shell line), so a front that has only the run's end shows the
  question with the part it asks about (#231). `front/control` carries
  it.

## v0.0.21 - 2026-10-10

- Added: **`front/control`**, `agentturn.Control` over HTTP (#229).
  `Handler` serves any `Control`: JSON requests for its methods, with
  `Prompt` and `Resume` returning the run's end, and `Subscribe` as a
  server-sent event stream of the agent's events, unnarrowed and in
  order, questions included. `Dial` returns a `Client` that is itself a
  `Control`. Every request is authenticated (`WithAuthenticator`,
  `BearerTokens`, or `WithInsecureNoAuth` for tests); the handler
  refuses everything without an authenticator, and each method needs
  its scope: read, control, answer (`Resume`, `Reply`, which no other
  scope implies) or command. The principal rides on the call's context
  (`PrincipalFrom`), and a run it starts or answers carries a trigger
  of kind "control" naming it. A product's own controls are named
  commands (`WithCommands`, `Client.Command`). A run belongs to the
  agent, not to the request that started it: a dropped connection does
  not abort it, only `Abort` does. The client keeps the in-process
  meaning of its caller's context: cancelling it sends the abort, and a
  connection lost while the caller waits returns `ErrConnectionLost`,
  the run perhaps still going. A stream that falls
  behind is cut with an overflow rather than waited on, and a client
  reconnects and is sent a waiting question again; what is committed
  comes from the record.
- Added: `front/control.MarshalEvent` and `UnmarshalEvent`, the JSON
  form of every event. A field that is not data travels as its
  description: an error as its text, with `errors.Is` kept for
  agentturn's sentinels (`RemoteError`); a pending call's tool as its
  name, description, parameters and annotations (`RemoteTool`, which
  does not run); a result's `Details` as its JSON.

## v0.0.20 - 2026-10-10

- Added: `ToolDecision.Held`, on a Defer: the call is deferred only
  because another call of its batch waits on someone, and is decided
  with the batch. It travels on `PendingCall.Decision`, so a front with
  only the run's end can tell the call a rule asked about from the ones
  held beside it. agentpolicy sets it next. The session format has no
  member for it yet, so a resumed session's held calls carry none.
  (#227)
- Added: `session.Pending` sets `PendingCall.Decision` from the record's
  hold decision (its reason, who held it, the arguments it held), so a
  front over a resumed session shows the rule that asked, as it does
  for a call held in this process. (#224)

## v0.0.19 - 2026-10-10

- Added: **`Control`, the human plane's contract.** The methods a
  person at a client, or a controller that answers by rule, drives an
  agent with: `Prompt`, `Resume`, `Queue`, `Abort`, `State`,
  `Subscribe` and `Reply`. `*Agent` implements it; a front that serves
  it over a wire, or a host that wraps an agent with its own
  bookkeeping, implements it too. `Queue` stands for `Steer` and
  `FollowUp` in the contract, since a wire and a recorder need its
  context and error. (#224)
- Added: **questions as events.** `Agent.QuestionElicitor` is an
  elicitor that asks through the agent's subscribers: a tool's question,
  or a nested call `Ask` puts to the user, is delivered as a `Question`
  event, answered with `Agent.Reply`, and closed with `QuestionClosed`,
  whose `Answer` is nil when the call gave up (an abort). A subscriber
  that attaches while a question waits is sent it first. A host turns
  it on by installing it as `Config.ToolElicitor`; the loop never does.
  (#224)
- Added: **`PendingCall.Decision`**, the `BeforeToolCall` decision
  that deferred a call, so a front that has only the run's end can show
  the rule that asked. The loop keeps it while the call stays deferred.
  (#224)
- Added: **what the user said reaches the model.** `Ask` passes on
  agenttool's `Answer.Note`: a refusal's note ends the reason the model
  is told ("declined when asked: <rule>; the user said: <note>"), and an
  approval's is the decision's `Note`, read with the call's result. The
  session recorder writes it on the elicitation's answer entry
  (`Elicitation.Note`). Requires agenttool v0.0.22, up from v0.0.15. (#224)
- Security: `tools/a2a` requires golang.org/x/net v0.60.0, which fixes
  GO-2026-6617, GO-2026-6612, GO-2026-6611 and GO-2026-6603 in its
  HTTP/2 code. That version of x/net needs Go 1.26, so `tools/a2a` now
  requires Go 1.26; every other module keeps the 1.25 floor.

## v0.0.18 - 2026-10-04

- **A child's progress shows only what its model said.** The updates a
  `tools/agent` call reports collected every assistant message the
  child's run carried, so a child that `WithCallConfig` opened with the
  parent's conversation reported the parent's last answer as its own
  progress, at the head of every update. Messages that end before the
  run's first turn, the items it was prompted with, are left out; the
  call's output and `ChildInfo.Items` are unchanged.

## v0.0.17 - 2026-10-04

- **`tools/agent.WithCallConfig` decides each call's configuration and
  opening items from its arguments.** A child tool's configuration was
  fixed at `New`, so a call could not pick its model or start from the
  conversation so far; `WithArgs` shaped only the first message and
  `WithTranscript`'s seed never saw the arguments. The hook receives the
  decoded arguments, the parent's transcript (in-flight calls answered
  with placeholders) and the configuration `New` was given, and returns
  the configuration the call runs under, which the observer's
  `ConfigFromContext` and so a recorder see, and the items its run opens
  with. Items taken from the parent's transcript go in as the run's
  prompt, which `session` records as the child's own, so a child that
  starts from the parent's conversation verifies with request hashes,
  where a `WithTranscript` seed is recorded without them. A
  configuration that renames the child fails the call.

## v0.0.16 - 2026-10-02

- **Requires `openresponses` v0.0.14, up from v0.0.12, `agenttool`
  v0.0.15, up from v0.0.14, and `agentsession` v0.0.20, up from
  v0.0.19.** openresponses v0.0.14 adds the `Accumulator.Position` and
  `ItemAt` the loop and the Responses front now read; agentsession
  v0.0.20 is format 0.11, which the recorder now writes.
- **A call to the agent's own tool that its hook held is never handed
  to the A2A caller.** `front/a2a` listed a `Defer` of a call to one of
  the agent's own tools to the caller as input-required and took the
  caller's `function_call_output` as the tool's, so a held transfer
  became a handoff with nobody asked, and a held `issue_refund` read as
  done without running. The caller answers only calls to the tools it
  owns. The executor's hook now puts such a call to
  `Config.ToolElicitor` with `agentturn.Ask`, as the loop does a nested
  call the hook deferred: an accept runs it and a decline refuses it,
  both by `human`, and without an elicitor, or on a cancel or a failure
  to ask, the call is refused with a reason saying it cannot be handed
  to the caller. After a `WithHandoff` switch the receiver's hook asks
  the sender's elicitor when its own configuration has none. A pending
  call to a tool the agent owned when it made the call and the caller
  does not own, which only an older release or a seeded store can hold,
  is dropped when the conversation is loaded, as an aborted run's
  unanswered calls are, and a message answering it is refused as
  invalid params; a call whose name the caller owns, or that the
  configuration that made it did not offer, stays the caller's. The package doc says which calls a caller answers
  (#209).
- **The batch runs the calls the transcript holds, whatever the stream
  knew them by.** The response the turn acts on was renamed by output
  index, so a stream that opens every call at index 0 with no item
  IDs, as Ollama 0.23 and a text-call parser do, ran one call twice,
  failing under a session recorder with "call has its output", or,
  once the loop had renamed a repeated call ID, ran each call with the
  other's output and said nothing. Each function call of the completed
  response is now paired with the one the attempt completed, by item
  ID when both carry one, else by the model's call ID, else by order,
  and the completed call stands in its place; a completed call the
  response leaves out, as a terminal response built one item per output
  index does, makes the response's calls give way to the completed ones
  in the order they opened, so every call the transcript holds is run
  and answered where it was left dangling before. `response_end` and
  `turn_end` carry the result, so the items they carry are the
  transcript's own and read-only (#210).
- **`compact.WithBackOff(false)` turns the back-off after a failed fold
  off.** A recording made across a restart before v0.0.15, or by a
  host that resumed without `session.CompactOptions`, asked again about
  a prefix whose fold had failed; a replay in one process backed off
  there and diverged, and `WithMinFold(0)` did not move it. With the
  option off the transform asks again on every call over budget and
  ignores a seeded failed fold; the failed fold is still reported with
  its prefix hash (#211).
- **The call put to the elicitor is on its context as data.**
  `Ask` puts a call to the `agenttool.Elicitor` on a context as the
  loop puts a nested call the hook deferred, with the question naming
  the call and the first 500 bytes of its arguments, and an `AskedCall`
  on the elicitor's context, read with `AskedCallFrom`: parent, call
  ID, name, whole arguments and the deferral, so a front answering
  "for this session" or "always" can make a rule of it without parsing
  the question. `Invoke` asks through it; `ContextWithAskedCall` is for
  a front asking through another route (#212).
- **The session recorder writes a question before it is put and its
  answer after.** `Recorder.Elicitor` wrote one `agentturn:elicitation`
  entry once the answer was in, so a process killed while a person was
  deciding left the parent call's dispatch and nothing else, and the
  question named neither the nested call nor its tool. It now writes
  an entry with `phase` `ask` before the elicitor is called and one
  with `phase` `answer` after, naming the ask entry in `asked`; both
  carry the asked call's `call`, `tool` and `parent` from
  `agentturn.AskedCall` when the context has one. A reader treats an
  ask with no answer in a cut run as a question still open, and
  `ReplayAnswers` names it in the reason of the outcome-unknown answer
  it gives the in-flight call. An entry with no phase is one an
  earlier release wrote (#213).
- **A child's first env entry is what `WithEnv` returns for the
  child's context.** A child session's first run start copied the env
  in force in its parent's and never asked the host's function, so a
  child the host gave a sandbox of its own, a container per delegate
  or a worktree per task, was filed under its parent's workspace, and
  its first `Recorder.Env` wrote its real one as a move that never
  happened. The recorder now asks the function with the context the
  observer receives for the child, the call's; a non-nil entry is the
  child's first, and nil keeps the copy of the parent's. An error at a
  child's start ends that child's record where it is, since an
  observer cannot fail the child's run (#214).
- **`ToolCallInfo.Parent` names the call whose tool made a nested
  call.** A hook deciding a call made through `Invoke` saw a batch of
  one at index 0, which is what a turn of one call looks like, while a
  deferred nested call is settled inline by the invoking tool's
  elicitor and never becomes pending; a hook that remembers the calls
  it defers for a resume kept every deferred nested call as waiting
  forever. `ToolCallInfo` now carries `Parent` as `ToolStart` does,
  empty for a call the model made, in a child run started from a
  tool's context included. `front/a2a` reads it in place of a
  transcript scan (#208).
- **`BeforeTurn` is told how each of the turn's inputs arrived.**
  `TurnStartInfo` gains `Inputs []TurnInput`, each item with an
  `InputMode`: `prompt`, `resume`, `steer`, `follow_up`, `deliver`,
  `hook`, `tool` or `continued`, with the run's trigger on a prompt's
  item and the `Queued` trigger on a queued one. A run's first turn
  opens with the items the transcript already ended with that the
  model did not produce, as `continued`, so a `Continue` on a handoff
  sees the transfer's output. `TurnStart` keeps `Inputs` and gains
  `Arrived`, the same list with the hook's items and the continued
  ones. `Agent.Deliver`'s items arrive as `deliver`, so a hook that
  revokes on a user's message no longer mistakes a delivered output
  after a steer for a resume, or a delivered answer for the user
  (#157).
- **`Recorder.SessionOf` names the session a record made with a
  context goes to, and a late job's record follows its run.**
  `Annotate`, `RecordFunc` and `Env` filed a record written after a
  child run ended in the child session the context named, which only
  `ChildContext` puts there; a child built with `WithObserver` alone
  had its late records sent to the root with no `call_id`, and a hook
  in it could not learn which session it wrote. The recorder now
  remembers the session of every child run it finishes writing,
  `SessionOf` answers for any context, and a record made with an ended
  child run's context is filed in the child's session with its call
  (#158).
- **`session.WithContext` has `Pending` and `AgentOptions` read a
  fork's origins under the caller's context.** They read under
  `context.Background()`, so a front calling `AgentOptions` from a
  request handler on a slow store never saw the request's deadline.
  `ReplayAnswers` reads under its own context whatever the option says
  (#207).
- **A replayed output keeps its child-session provenance.** An output
  `ReplayAnswers` took from the branch a rebase left, or from the
  session a fork was made from, was written on the new branch as an
  answer and an output alone, so a `tools/agent` child's work read as
  an output from nowhere. `Answer.Origin` names where an output taken
  from a record was taken from, carried unread on the run's context
  with `ContextWithOrigins` and read with `OriginFromContext` as
  reasons are; `ReplayAnswers` sets it to the entry of the output it
  repeats, and the recorder writes the same subsession `link` for the
  call on the new branch before the answer when the branch is this
  session's; in a fork no link is written, since the child is the
  origin's and the fork reaches it through the origin's link in its
  prefix. `tools/agent` clears it for a child's context as it clears
  reasons and deciders (#206).
- **A second `tools/agent` execution under one call ID opens a new
  root in the child's session.** `Execute` builds a fresh child per
  call whose request is the new input alone, while the recorder
  continued the child's session at its leaf, so the second run's
  responses could not be hashed and the first attempt's open call
  stayed at the leaf; the realistic case is `Agent.Resume` running a
  cut-off call again after an Esc. `Execute` now marks every run it
  starts with `ContextWithRetry`, so the recorder opens a new root,
  every response verifies and the leaf owes nothing. This changes the
  record beyond the filing: a second execution under one call opens a
  new root even when both runs complete, where the session package's
  doc promised a continuation at the leaf; only an observed child is
  affected, since a child written from `ChildInfo.Items` runs under the
  parent's unmarked context. A host prompting again the agent it kept
  through `WithSpawn` still continues at the leaf, since that agent
  holds its context (#87).
- **`PendingCall.Ran` and `RanWhere` carry the output a call has where
  it ran off the path.** The session package answered a call that
  completed on a branch a rebase left, or in the session a fork was
  made from, with that output, but held it on an unexported field, so
  `RunEnd.Pending` and `Agent.State().Pending` never carried it and a
  host reading those told the model the call may have run. `Pending`
  and `AgentOptions` now fill both, `ReplayAnswers` reads them, and the
  loop carries them onto the pending list of a run that leaves the
  call pending, where it dropped them before. `PendingCall.Refused`
  carries, for a call pending as `PendingRejected`, the reason the
  reject decision gave, which `Pending` reads from the record and
  `ReplayAnswers` gives as the owed output, so a host answering such a
  call itself writes the record's refusal rather than fixed text
  (agentpolicy#63, agentpolicy#53).
- **`Recorder.CompactOptions` seeds a compact transform from the
  recorder.** `session.CompactOptions(s)` needs the session, which a
  host handed only the recorder does not hold, so it asked the failed
  summary again. A recorder seeded from a path, by `Resume`,
  `Continue`, a `Start` on a based header or `Rebase`, carries the same
  options; nil on a fresh session (agenteval#48).
- **`session.MarkedItem` decodes the custom entry written for an item
  the filter kept from the model.** Since #202 such an output item is
  a custom entry in the namespace of its type marked with
  `ResponseIDMember`; the rule reading it back was private, so a
  replay that rebuilds a response's output from the path dropped those
  items. `MarkedItem` gives the item and its response ID, and false
  for any other entry (agenteval#50).
- **The handoff is documented as the fourth composition.** The README
  and the plan name `Agent.SetConfig` then `Continue` beside the model,
  tool and peer compositions, and `Config.Transform`'s doc says a
  one-shot change to the history belongs in `Agent.SetTranscript`
  between runs (#96). `front/a2a.WithRecorderFor`'s doc says a host
  whose hooks record verdicts of their own puts its recorder on the
  run's context beside the session ID (agentkit#74).
- **The loop asks the executor which call a call follows.** The loop
  kept a copy of the grouping `agenttool.Executor` runs a batch in, to
  have each call's dispatch wait for the one before it in its chain,
  and a test that pinned the copy; it now reads `Executor.Chains` with
  the executor that runs the batch, so the two cannot drift
  (agenttool#66).
- **Changed: `session` reads a call's origin dispatches through
  `agentsession.OriginDispatches`, and `Pending` can now fail on a
  chain of forks.** The walk up a fork's origins and its cache of the
  sessions read are gone; the depth bound is agentsession's
  `MaxOriginDepth`, still 64. A `parent_session` cycle, or a chain of
  more than 64 forks, is now an error from `Pending`, `AgentOptions`
  and `ReplayAnswers` with the origins, wrapping
  `agentsession.ErrOriginChain`, where it was silently taken as no
  dispatch found after 64; a recorder seeding itself still takes it,
  and an origin it cannot read, as none found. Each call in a fork's
  prefix reads its origins again rather than sharing one read.
- **A stream that reuses an output index still reaches the loop and
  the Responses front call by call, under openresponses v0.0.14.**
  The `Accumulator` of v0.0.13 keeps every item of a stream that
  reuses an index, appended behind the others, so a position in its
  `Output` is no longer an output index, and the loop's `item_start`,
  `item_update` and `OutputGuard` prefix read the first call at index
  0 for every call opened there, undoing #198 and #210. The loop and
  `front/responses` now ask the accumulator which item an index names,
  with `ItemAt` and `Position`, which v0.0.14 adds; the front hands an
  `OutputGuard` the items opened before a message, not those at the
  indexes below the message's.
- **A model switch, a Plan-to-Act switch or a handoff across models no
  longer leaves the rest of the session's responses unhashed
  (agentsession format 0.11).** The loop leaves the reasoning another
  model produced out of a request, and the record had no way to say so:
  every response after the switch was written without a `request_hash`
  and an `agentturn:unhashed` entry, for as long as that reasoning was
  on the path. The recorder now writes the omit setting,
  `reasoning: other_models`, in the config entry that changes the model
  when the context holds reasoning of another, and hashes each later
  request against the context rebuilt under the rule, so the response
  verifies and `Session.Verify` has nothing to report; a switch back is
  covered by the same rule. `Transcript`, `TranscriptModels` and
  `AgentOptions` still return every item the path holds, the omitted
  reasoning included, so an agent resumed on a different model than the
  leaf's keeps what that model may be sent. The `agentturn:unhashed`
  entry stays for the causes the format cannot describe.
- **A hand-back names what the path already holds.** An instruction part
  whose text the path holds, in force or not, is written as its hash, and
  a run of the omitted list an earlier config entry wrote is a keep
  carrying `of`, naming that entry, as format 0.11 lets a writer do,
  where each was repeated whole; the recorder keeps the histories the
  helpers need, and starts them afresh after a compaction, as the
  checkpoint does for a reader.

## v0.0.15 - 2026-10-01

- **Requires `agenttool` v0.0.14, up from v0.0.12, and `agentsession`
  v0.0.19, up from v0.0.18.** Neither changes what this module does.
  agentsession v0.0.19 adds `agentsession migrate` for a `cas` store
  v0.0.15 or earlier wrote: on such a store, stop every writer, take a
  copy, run it, then upgrade readers and writers together, as its
  changelog says.
- **A call streamed at the output index of an earlier call runs under
  its own ID.** The loop kept the ID it decided for a call by output
  index, so a stream that opens every call at index 0, as Ollama
  0.23's `/v1/responses` does for parallel calls, ran two calls under
  the second's ID, with one call's output given to the other; under a
  session recorder the run failed at the second output. A call is now
  known by its item ID, and by its output index when the event naming
  it carries none, so a call opened without an item ID and completed
  with one keeps the ID it opened with. The output guard sees every
  item that opened before the message, a call an index no longer
  holds among them (#198).
- **`RunEnd.Answer` looks past extension items after the final
  message.** An adapter that writes a namespaced item once the text is
  complete, such as a text-call parser's raw text, put it after the
  assistant message, and every consumer of `Answer`, `front/a2a` and
  `tools/agent` among them, saw no answer. Trailing items whose type is
  namespaced, as `DefaultFilter` tells them, are now skipped; a
  withheld run still has no answer (#203).
- **`Invoke` asks the user about a nested call the hook defers.** A
  deferred nested call was always refused, so under an ask policy a
  code-execution tool's script could not make a call the user would
  have been asked about. When the invoking tool's context carries an
  `agenttool.Elicitor`, `Config.ToolElicitor` among them, the loop now
  asks it with a question naming the call, its arguments (the first
  500 bytes) and the decision's reason; an accept runs the call and a decline refuses it,
  and the nested `tool_start` carries the answer as the decision, by
  `human`. Without an elicitor, or on a cancel or a failure to ask, the
  call is refused as before. The session recorder writes a nested call
  allowed with a reason as `proceed`, as it does a model's call, so an
  approval is on the record with who gave it. Under `front/a2a` a
  nested call to a caller-owned tool is blocked with a reason rather
  than deferred, since the caller answers only the model's calls, so
  no elicitor is asked to run a tool that cannot run there (#200).
- **The next call of a chain is dispatched only once `AfterToolCall`
  has settled the one before it.** The executor started a serial
  batch's next call, or the next call on the same resource, as soon as
  the loop received the last one's result, so it was dispatched and
  ran while the hook for the call before it was still running. A move
  of the workspace written from the hook with `session.Recorder.Env`
  landed after the next call's dispatch, and a checkpoint taken there
  could hold the next call's changes. A call's dispatch now waits for
  the settling of the call before it in its chain; calls in other
  chains are not held (#196).

- **`front/responses.WithToolItems` no longer tells a caller that
  sends the output back to leave it off.** Those are the callers
  `WithStart` serves, and it finds a handoff only in the transfer call
  the option includes. Its doc now says a caller that sends the
  conversation back keeps the tool items, and one that runs each
  `function_call` in an output skips the calls the output already
  answers. (#191)
- **`front/responses.HandedTo` and `front/a2a.HandedTo` find the agent a
  conversation was handed to, and `front/a2a` refuses a message carrying
  a `function_call` or declaring a tool that would stand in for the
  agent's.** The function both fronts documented for `WithStart` took
  any transfer call for a handoff: one the caller wrote, one a guard
  withheld with `agentturn.WithheldCallOutput`, one a hook blocked.
  `Handoffs` walks the transfer calls a `Route` names and takes one only
  when its output is the transfer tool's own text, and `HandedTo`
  returns the last; front/a2a re-exports both and the types from
  front/responses, where they live. A message whose data parts decode to
  a `function_call` is now refused with `a2a.ErrInvalidParams` before
  any task exists, so the stored conversation holds only the model's
  calls; a message that sent one before is now an error. So is a message
  whose `MetaCallerTools` declare a tool named as one the executor's
  configuration, or the one the task starts under, offers, or one the
  route `WithTransfers` gives takes: the caller would answer that call,
  and a declared transfer answered with the route's text routed the
  conversation past the agent that decides it. A handoff's receiver that
  offers a name a message declared runs its own tool. Under
  front/responses the input is the caller's, and the docs say
  `WithStart` chooses only among agents the caller may reach directly or
  checks the call against state the host keeps. A transfer `WithHandoff`
  declined keeps the tool's text, so a host whose `WithHandoff` declines
  declines the same calls in the route. (#190)
- **The loop leaves another model's reasoning items out of the
  request.** A reasoning item carries a signature only its own provider
  accepts, so a handoff, or a `SetConfig` between runs, to a
  configuration with another `Config.ModelName` sent the receiver items
  it refused with a 400. The loop now attributes each reasoning item a
  response adds to the `ModelName` in force, and each request, after
  the filter, leaves out the ones another model produced; the model's
  own stay, as a provider may require them back on a tool-use turn, and
  so does an item of unknown origin. The transcript and the record keep
  every item. `ReasoningModels` holds the attribution;
  `WithReasoningModels` and `ContextWithReasoningModels` give it for a
  transcript the loop has not seen. Both fronts attribute the items
  their in-process handoffs pass on, and their new `WithTransfers(route)`
  attributes a caller's input or a stored transcript by the handoffs
  it took, with `front/responses.Attribute`, and, unless `WithStart` is
  given too, starts where the last transfer left the conversation, as
  `WithStart` with `HandedTo` does. A `compact.NewLocal` fold leaves
  every reasoning item out of its summary request: a summariser cannot
  read one, and the summary model's provider refuses another model's.
  A session recorder writes the responses after such a request with no
  request hash, since the format cannot describe an omission from the
  middle of the history (agentsession#56). An empty `ModelName` names
  no model, so nothing changes for a host that sets none. (#91)
- **A resumed session knows which model produced its reasoning.**
  `session.AgentOptions` now gives `WithReasoningModels`, attributing
  each reasoning item on the path to the model the recorded settings
  named when its response was written, the request's `ModelName`, so
  after a restart a request to another model leaves the earlier model's
  reasoning out as a live agent does, and keeps its own. The new
  `session.TranscriptModels` returns the transcript and that
  attribution keyed to the same items, for a host that seeds an agent
  by hand, after `Recorder.Rebase` for one. A reasoning item no
  response produced, or one written under no recorded model, stays
  unattributed and is sent to every model. (#91)

- **A fold no longer keeps a function call output while folding its
  call when another item sits between them.** The split used to move
  back only while the first kept item was an output, so an extension
  item an adapter emits after a call, such as a text-call parser's raw
  item, let the call be folded and its output sent alone, which a
  Responses or Chat Completions server rejects. The split now moves
  back to the call of every output the kept tail holds, wherever in
  the tail it is (#201).
- **A local fold whose summary has no text twice no longer fails the
  turn.** Like a summary cut short or too large, it is reported failed,
  now with the exported `compact.ErrSummaryNoText`, the transcript is
  sent unfolded, and the transform backs off from that prefix. A model
  that answered a summary request with reasoning alone or a function
  call every time used to fail every later turn of the conversation
  before the model was called, adding a `compaction_failed` each time
  (#199).
- **`compact.WithMinFold(tokens)` leaves a prefix too small to
  summarise unfolded.** A transcript over budget because of its kept
  tail, such as a large tool output among the last `WithKeepLast`
  items, used to fold whatever prefix was left, often one short
  message: two summary calls, a `compaction_failed` when the summary
  came back no smaller, and the same again once the prefix grew. A
  fold whose input is estimated below the minimum is now skipped, and
  calls and reports nothing, as a call within the budget does.
  `NewLocal` defaults it to the larger of an eighth of the budget and
  twice the estimate of an empty summary item, about 58 tokens with the
  default estimator and summary item, computed after the other
  options; `New` defaults it to zero. Pass `WithMinFold(0)` for the old
  behaviour (#204).
- **The back-off after a failed fold survives a restart.** The memory
  of a fold that failed with an unfolded send lived only in the
  `Transform`, so a process that restarted, or resumed the session in
  another, asked again for the summary that had failed: two summary
  calls and another `compaction_failed` on every firing of a scheduled
  routine or every restart of a crash loop. `compact.Fold` now reports
  `PrefixHash` for such a fold, `compact.PrefixHash` says what it
  hashes, and `compact.WithFailedFold(split, prefixHash, tokens)` seeds
  a transform with one. The recorder writes `split` and `prefix_hash`
  on the `agentturn:compaction_failed` entry, `session.LastFailedFold`
  reads the last one on the path back, and `session.CompactOptions`
  returns the option a host resuming a session passes to
  `compact.NewLocal`, as `session.AgentOptions` is for the agent. A
  transcript that no longer begins with the prefix ignores it; so does
  the first resume after a fold applied before the failed one, whose
  context the compaction shortened (#194).

- **A held call dispatched on a branch a rebase left is ended by an
  `answer`, not a `reject`.** `session.Pending` read such a call as
  deferred and dispatched, but the recorder seeded from the same path
  did not see the dispatch, so an output the host gave it, an
  `OutcomeUnknown` included, or a `BeforeToolCall` block, was written
  behind a `reject`, which says the call never reached its tool. The
  recorder now reads a call with no dispatch on its path and one
  elsewhere in the session as one that may have run, as `Pending` does,
  and RFC 0001 asks. (#193)
- **After a rebase, `session.ReplayAnswers` answers a call that
  completed on the branch left with the output it returned there.** A
  call whose only dispatch is on that branch may have run, and was held
  to its tool's replay rule, so a tool that could not say a second run
  was safe was answered "outcome unknown" although the session held its
  output, and a keyed one ran again. It is now answered with that
  output, by policy, with the reason "ran on a branch the rebase left",
  which the recorder writes behind an `answer`. A call cut there before
  its output is held to the replay rule as before, and so is one whose
  output there an `answer` decision put, an outcome unknown a host gave,
  which is not what the call returned. (#195)
- **`session.WithOrigins` reads a fork's origin.** A fork made at a
  call holds the call in its prefix and its dispatch in the session it
  was made from, so `Pending` read the call as unknown with no key, and
  `ReplayAnswers` answered a keyed one "outcome unknown" where, after a
  rebase in one session, it runs again under its key. `Pending`,
  `AgentOptions` and `ReplayAnswers` take `...ReadOption`, and
  `WithOrigins(r agentsession.Reader)` has them read the origin's
  dispatches for such a call, up a chain of forks, as for a call
  dispatched on another branch: a keyed call runs again under its key,
  and one that completed there is answered with its output, reason "ran
  in the session this one forks". Without it, or for an origin the
  reader does not hold, the reading is as before; an error reading one
  is returned. The recorder reads the origin through its own store when
  that store is an `agentsession.Reader`, so a held call dispatched
  there is ended by an `answer`, and takes an origin it fails to read as
  one it does not hold, so `Start`, `Resume` and `Rebase` do not fail
  over it. `Recorder.ReadOptions()` returns the options that read as
  the recorder does. A call of the three functions compiles as before,
  but code that stores one as a function value of its old type does
  not. (#192)
- **A child session names the workspace it starts in.** With
  `session.WithEnv`, a child's first run start writes, when the child's
  session holds no env entry, a copy of the env in force in its
  parent's at that moment. Before, a child got an env entry only from
  `Recorder.Env` when its workspace moved, so its move was the first
  env entry of its file, which no reader takes for a substitution, and
  a job that outlived the child was compared with its parent's env as
  it is now, so after the parent moved it wrote nothing. RFC 0001 does
  not inherit an environment through `parent_session`. `Recorder.Env`
  now compares with the child's own entry. It costs one entry per child
  session. A recorder seeded from a path, by `Resume`, `Rebase` or a
  child's second run under its call, now takes the last env entry on
  the whole path, not only in the context, so after a compaction it no
  longer writes the env again at the next run start, or copies a
  child's parent's env over the node the child had moved to. (#197)
- **A model's output item the filter keeps from the model no longer
  stops the request hashes.** The recorder wrote such an item, an
  adapter's extension item kept from other adapters by `DefaultFilter`,
  as an item entry, which the context algorithm contributes, so the
  path rebuilt an input the request did not carry and every later
  response went unhashed. It is now a custom entry in the namespace of
  its type, as an app-only input is. Every such entry, an app-only
  input's included, now carries a new `session.ResponseIDMember` member
  beside the item naming the response that produced it, "" for an input
  or a response that never named itself. The new `session.Transcript`
  is the context's items with every item so marked put back where the
  loop held it; `AgentOptions` and the recorder's seeding use it, so an
  agent resumed or rebased holds them, a model's outputs as before and
  app-only inputs, which a resume used to drop, now too, so a transform
  that reads the whole transcript sees what it saw before the restart.
  `Recorder.EntryOf` and a fold's placement find such an item from the
  copy `Transcript` decodes. `Rebase` and a `Start` on a base say to
  seed with it. An app-only input written by v0.0.14 or earlier carries
  no mark and is not put back. (#202)
- **The recorder says why it left a request unhashed.** When a
  request's input is not what the recorded path rebuilds, after a
  `Transform` or a `BeforeModelCall` changed it, with a child's seed
  transcript, or with items the loop left out, its response is written
  without a hash, which read on disk like a harness that never hashed.
  Before the first such response the recorder now writes a custom entry
  in `session.UnhashedNS` (`agentturn:unhashed`) whose data, a
  `session.Unhashed`, gives the reason and the first item at which the
  two inputs part, by index, type, ID and call ID, as sent and as
  recorded. It writes another only when the cause changes, its reason
  or the recorded item where the inputs part, or after a response that
  carried a hash, so a transform that keeps a window of the transcript
  writes one; a recorder seeded by `Resume` or `Rebase` takes up the
  cause the path last named. A response whose stream never named it,
  whose items then read as its input, gets one with a reason of its
  own. No format change. (#92)

## v0.0.14 - 2026-10-01

- **`compact.WithOnFold` adds a callback rather than replacing the
  one before it.** Each is called in the order given, and the first
  error fails the fold without calling the rest. A kit that registers
  its own recorder no longer silently drops a callback the product
  passed in the same options (agentkit#38). Code that relied on a later
  `WithOnFold` replacing an earlier one now gets both called.

## v0.0.13 - 2026-10-01

- **Requires `agentsession` v0.0.18, up from v0.0.15, and `agenttool`
  v0.0.12, up from v0.0.11. The session recorder writes
  `agentsession/0.10`**, and raises a 0.9 file it appends to, after
  which every 0.9 reader (agentsession v0.0.12 to v0.0.17, and so
  agentturn v0.0.12) refuses it: upgrade every reader of a store
  before any writer runs this release. 0.10 lets an `answer` end a call
  dispatched only on another branch (see #185 below). `VerifyRecords`
  also checks a run start's `source` against its segment and refuses an
  empty `call_id`, and the recorder's sessions pass both. A `cas` store
  a session recorder writes through is migrated to v0.0.16's
  per-session log on its first writing open, after which agentsession
  v0.0.15 and earlier cannot read it; keep a copy of the store if
  rolling back may be needed.
- **The recorder names a response's items the stream left unnamed.**
  A stream that sends no `response.created` or `response.in_progress`,
  a relay passing on only the output items and the terminal event,
  delivers its items with an empty `ResponseID`, and the session
  recorder wrote them with no `response_id`: they read as inputs, and
  the response's request could not be rebuilt from the record. The
  recorder now holds such an item while the model call is in flight
  and writes it, in order, with the response's ID once the stream names
  it: on a later item event, on the response's `response_end`, a
  withheld one's included, or on the run's end for a call cut off
  after naming it. A call cut off before the stream ever named its
  response still writes its items with no `response_id`, and its
  failed response now carries no `request_hash` rather than one the
  record cannot rebuild. `Recorder.EntryOf` is false for a held item
  until it is written. The `ResponseID` docs on `ItemStart`,
  `ItemUpdate` and `ItemEnd` say when it is empty.
- A failed fold reports what its model calls did, as a successful one
  does: `compact.Fold` carries the last attempt's `Request` and
  `ResponseID` when the fold failed too, and gains `OutputTypes`, the
  item types the last call answered, and `Attempts`, the number of
  calls. `Fold.Usage` is the usage of every call summed, for a fold
  that succeeded on its second call as for one that failed, where it
  was the last call's alone. `session.FailedFold` writes them as
  `attempts`, `request_hash`, `response_id`, `model`, `usage` and
  `output_types`, all omitted when empty, naming the request by hash
  and model as a compaction entry's `fold` member does rather than
  keeping the folded prefix again. A record of a fold that failed now
  says whether the model thought and answered nothing, called a tool,
  or never answered, without a replay. The format is unchanged. (#177)
- `compact.NewLocal` no longer applies a summary that is not smaller
  than what it folds. A summary whose text is estimated at no fewer
  tokens than the items it replaces is asked once more, as a summary
  with no text is; the text is weighed without the wrapper every
  summary item carries, so a short prefix with a terse summary still
  folds. A second oversized summary is not applied: the fold is
  reported to `WithOnFold` failed with `compact.ErrSummaryTooLarge`
  (`compact: summary is larger than what it folds`), which the session
  recorder writes as `compaction_failed`, and the transcript is sent
  unfolded with no error, rather than growing the request the fold was
  meant to shrink or failing the turn. A summary response the server
  ends `incomplete` is asked once more too, where its partial text was
  applied, and a second is treated the same way: the fold is reported
  failed with `compact.ErrSummaryIncomplete` (`compact: summary
  response is incomplete`) wrapped with the server's reason, and the
  transcript is sent unfolded. A summary with no text twice still fails
  the turn. After either unfolded send the transform backs off: it
  remembers the length and hash of the prefix that failed and the
  estimate that triggered it, and while the transcript still begins
  with that prefix it does not fold again until the part to fold has
  grown by `WithKeepLast` items (at least one) or the estimate by a
  quarter of the budget, rather than spending two summary calls and
  writing another `compaction_failed` on every later turn. A transcript
  that does not begin with the failed prefix, another conversation's or
  a rewound one, folds as usual. The summary request's
  `MaxOutputTokens` defaults to half the budget, at most
  `compact.DefaultSummaryMaxOutputTokens` (8192), set before
  `WithRequest` runs so a caller can change or clear it, so a runaway
  summary is cut by the server rather than paid for. (#178)
- **An `OutputGuard` error wrapping `ErrGuard` is a guard stop.** The
  message the guard was given is not appended and has no `item_end`,
  and the run ends `ReasonStopped` with `StopGuard`, the error on
  `RunEnd.Err` and the new `RunEnd.Withheld` set, as from the other
  three guard hooks. It failed the run, so `front/responses` answered
  with `server_error` carrying the guard's text and `front/a2a` failed
  the task with it. `RunEnd.Answer` reports no answer for a withheld
  run, though a message the same response spoke before the withheld
  one ends `Items`, so no consumer takes that preamble for the answer.
  The loop reads the rest of the withheld response for its usage and
  raises a `ResponseEnd` with the new `Withheld` set and no `TurnEnd`:
  the response `incomplete` with `content_filter`, no error, the
  response ID and the usage of the whole response, and as output the
  items the transcript took from it, without the withheld message. A
  function call the response added to the transcript before the
  message, which it does once a message or a call of the response has
  opened with `output_item.added`, is never dispatched, and the loop
  answers it with an output carrying the fixed text
  `agentturn.WithheldCallOutput`, never the guard's error, after the
  `ResponseEnd` and before the run ends, so the transcript holds no
  call without an output and the next prompt goes ahead rather than
  failing with "pending tool calls must be resumed". On a stream that
  sends `output_item.done` alone, the calls before the message are
  still held when the guard rules and are dropped with it. Every front
  refuses: `front/responses` ends the response incomplete with
  `content_filter`, in a full run and in a single turn, after an
  earlier message of the same response or not, and closes the
  withheld message emptied and incomplete, since its deltas had gone
  out, so its done events and the response hold none of its text, with
  `WithToolItems` and a call before the message too; its usage counts
  the withheld response; a single turn holds the response's function
  calls until the response completes, so a refused one hands the
  caller no call to run. `front/a2a` rejects the task with
  `RefusedText`, and `tools/agent` fails the call with the guard's
  error. The session recorder writes the withheld response from the
  loop's `ResponseEnd`, `incomplete` with `content_filter`, its usage
  and no error, so the guard's text is not on it, before the outputs,
  writes a policy `reject` for each closed call, and ends the run
  `aborted`, as the format reads a run whose last response is
  incomplete; it wrote a `failed` response with `server_error` and the
  guard's text and a run end `done`, which `VerifyRecords` rejected.
  Any other `OutputGuard` error still fails the run. `StopGuard`,
  `ErrGuard`, `OutputGuard` and `ChainOutputGuard` say so (#181).
- **`front/a2a` keeps withheld text out of a task's artifacts.** Under
  a configuration with an `OutputGuard` the executor writes a message's
  artifact whole at `item_end`, from the message the guard left, rather
  than streaming its deltas. A task keeps its artifacts, so the text a
  guard replaced was returned by every `tasks/get` for as long as the
  task was stored. Without an `OutputGuard` the text streams as before
  (#179).
- **The receiver's run after a handoff names it.** Both fronts
  continue the configuration `WithHandoff` returns under
  `agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: "handoff",
  Ref: <the sender's Config.Name>})`, so the receiver's `BeforeTurn`
  context and its `run_start`, and so the record, say why it ran, as
  for a host that continues the receiver in process. Under a front it
  read like a user input (#182).
- **`WithStart` in `front/responses` and `front/a2a`** picks the
  configuration a request or a task starts under from the conversation
  so far, the new message last; false keeps the front's own. A handoff
  lasted only for the request or task that made it, and the
  conversation's next message went back to the sender, which saw a
  conversation it had handed off and handed it off again. Neither
  front keeps state between requests: the host finds the last handoff
  in the transcript, which `front/a2a`'s store holds and which
  `front/responses`' caller sends back when the adapter is built with
  `WithToolItems` (#180).
- **A call's ID is decided as it opens.** The loop gives a function
  call its ID at `output_item.added`, the model's when it names no
  other call and one of its own when it is empty or taken, so the
  call's `ItemStart`, every `ItemUpdate` and its `ItemEnd` carry one
  ID, where v0.0.12 renamed the call only when it completed and its
  `ItemStart` and `ItemUpdate` carried the model's. A call whose first
  event is its `output_item.done` is decided then. `ItemEnd.ModelCallID`
  still holds the model's ID for a call the loop renamed. `front/responses`
  no longer changes a call's `call_id` at `output_item.done`: the client
  sees one ID from `output_item.added` through the call's output, and
  a call the model gave no ID no longer opens under an ID the emitter
  minted that no output carries (#184).
- A call whose ID repeats one of a call the attempt holds is renamed.
  A stream that sends no `output_item.added` for its calls keeps them
  out of the transcript until its response arrives, and v0.0.12 checked
  a call's ID against the transcript alone, so two calls `c1` in one
  such response kept one ID and the session recorder failed the run.
  A call's ID is now taken by every call of the attempt, held or not
  (#183).
- **The recorder compares settings by value.** A config delta is
  written when the settings a run sends differ from those in force in
  their canonical form, the JCS one the request hash is taken over,
  where it compared their encoded bytes: a `cas` store, which keeps a
  body's canonical bytes, hands a tool's `parameters` back with their
  keys sorted and a `1.0` written `1`, so a recorder resumed from one
  wrote `tools_added` with every tool on its first run in each process.
  The extra members compare the same way (#176).
- **A call dispatched on another branch may have run.** After a
  `Recorder.Rebase` to an entry between a call and its dispatch, the
  call is on the new path with no dispatch, and `session.Pending` read
  it as never started: `ReplayAnswers` approved it and the loop ran it
  under a new key, so a keyed service ran the operation again.
  `Pending` now reads a call with no dispatch on the path and one
  anywhere in the session as `PendingAborted`, with the key and the
  arguments of the last such dispatch, so a keyed call runs again under
  its first key and one whose replay is unknown is answered with the
  outcome unknown; a held call with one is `Dispatched`. The recorder
  writes that outcome-unknown reply as an `answer`, which format 0.10
  lets the dispatch on the other branch stand behind, not a `reject`,
  which would say the call never reached its tool. `Pending` finds the
  dispatches with agentsession's `Session.Dispatches` (#185).
- **An approved deferred call runs the arguments it was held with.** A
  `BeforeToolCall` decision that rewrote a call's arguments and
  deferred it left `PendingCall.Args` nil, and `Approve` ran the
  model's arguments, which nobody had decided on. The pending list now
  carries the rewritten arguments on `Args` for a deferred call, as it
  does for a dispatched one, so `Approve` runs what was decided and
  `ApproveWith` still overrides; a resume that fails before its batch,
  a subscriber refusing its `run_start` say, leaves the call pending
  with them. The session recorder writes them on
  the `hold` decision and `session.Pending` gives them back after a
  restart; a decision that runs other arguments than those in force on
  the path writes its own, so the path says what ran. The recorder
  compares arguments by their canonical form, keys in any order and
  numbers however written (#186).
- **`session.Recorder.Env` records a workspace that moves inside a
  run.** The recorder asked `WithEnv` at a run's start alone, so a
  sandbox rescheduled between two calls of one run left the calls after
  the move under the env entry naming the old one, and the next run's
  start read the move one run late. `Recorder.Env(ctx)` asks `WithEnv`
  now and writes an env entry when it differs from the one in force, as
  a run's start does; a hook or a tool calls it between calls, and the
  entry lands where `Annotate`'s does: in the session of the run on the
  context, or in the child session the context names once that child's
  run has ended. A child compares it with the env in force in its own
  session, or with the one in force in its parent's when it has none,
  and so up the chain, so a grandchild under a child that moved writes
  none when it has not moved further. The entry applies to the dispatches after it: one
  written from `AfterToolCall` lands after the dispatch of the call
  the hook ran for, which stays under the earlier env (#187).

## v0.0.12 - 2026-09-29

- Requires `agenttool` v0.0.11, up from v0.0.10, and `agentsession`
  v0.0.15, up from v0.0.11. The session recorder writes
  `agentsession/0.9`, and v0.0.11 of agentsession refuses a 0.9 file.
  Under v0.0.15's reading of 0.9 a call ID names one call in the whole
  session, on any branch: `session.CallIDs`, and so `AgentOptions` and
  `Recorder.Rebase`, a rebase to `""` included, reserve every call ID
  in the session rather than those on the path, and
  `Recorder.ChildContext` reserves those of a child session reopened
  under its call. A writer seeded from a path knows every call on it,
  those with an output included, so a decision, a dispatch or a
  second output after a call's output is refused with
  `ErrCallCompleted` rather than written, failing the run, and a
  dispatch for a call the path holds no function call entry for is
  refused, so its tool does not run unrecorded. A function call the
  filter writes as a custom entry takes no decision or dispatch,
  whose `target` must name a function call. The recorder writes a run end's
  `pending` list with the earlier runs' calls the run wrote a decision
  or a dispatch for, so a resume whose BeforeToolCall defers a call
  that never started ends `input_required` with that call pending; a
  block of a call that may have run is an `answer`, where it was a
  `reject`, which the format now refuses after a `dispatch`; and a call
  a `reject` or an `answer` ended gets no further decision.
  `session.Pending` reads a call rejected before its output from
  agentsession's `CallRejected`.
- **A call ID names one call.** A function call the model gives no
  call ID, or one a call in the transcript already has, takes an ID of
  the loop's own when it completes, the model's with a random suffix:
  its `ItemEnd`, the transcript, its output, the response the turn
  runs and every later request carry it, and only its `ItemStart` and
  `ItemUpdate` carry the model's. The model's ID is kept in letters,
  digits, `_` and `-`, the alphabet Anthropic takes, with anything else
  replaced by `_`, and cut so the new ID is at most 64 characters. `ContextWithReservedCallIDs` reserves IDs for the
  runs started with a context, and `Agent.SetTranscript` keeps the IDs
  of the transcript it replaces reserved. A provider that numbered its calls per response had a later
  call's output matched to an earlier call, and agentsession v0.0.13
  refuses the repeated call, which failed the run.
- **The recorder writes the omitted list as keeps.** Under
  `session.WithInstructionsParts`, a config delta that changes
  `instructions_omitted` now writes it as `Settings.OmittedDelta`
  returns it, each run of parts unchanged in the list in force a
  `{"keep":n}`, where it wrote the list whole: under a memory at its
  budget a save or a forget moved one part and rewrote hundreds. A
  replace still carries the list whole, since a keep in a replace
  counts over nothing and `Append` refuses it, and a resumed or folded
  recorder counts from the list the context resolves. A settings
  change is written as a replace only when it is smaller with the
  list whole than a delta with what moved in it. Needs format 0.9.
  (agentsession #115)
- The session recorder writes a tool that joins the list anywhere but
  its end as a config delta rather than a full replace: `tools_added`
  names every tool from the first one out of place, which replay
  removes by name and appends, so an MCP server that lists a new tool
  mid-list costs that tool and the ones after it, not every tool and
  every instruction part. A tool moved to the end is added alone. The
  size check still writes a replace when that is smaller. (#162)
- `compact.WithRequest` edits the summary request `compact.NewLocal`
  sends, after the transform has set its model, input and store. The
  request carried nothing a caller passed but the model name, so a
  thinking model left at its server's default reasoning thought
  through the fold and now and then ended with a function call; a
  caller whose requests set `effort: none` can now say the same for
  the summary. A summary response with no text is asked once more
  before the fold fails with `compact: summary response has no text`,
  and the fold reports the call that answered. (#161)
- A record a child's background job writes after the child's run ended
  is filed in the child's session, under the job's call, rather than at
  the root with no `call_id`: `session.Recorder.Annotate` and
  `RecordFunc` reopen the child session `SessionIDFromContext` names
  when it is one of the recorder's children and no run of it is being
  written. `RunContext`'s doc no longer says the call is absent from
  it: a child run's context carries the call that started the child,
  so a job in a child names its own with `agenttool.WithCall`. (#168)
- Breaking: a guard that stops a run before the agent answers reaches
  a front's caller as a refusal rather than a failure. `front/responses`
  ends the response `incomplete` with `incomplete_details.reason`
  `content_filter`, collected and streamed, where it failed with a 500
  `server_error` a web tier retries; a single turn that
  `BeforeModelCall` refuses as a guard does the same. `front/a2a` ends
  the task `rejected` with the fixed `RefusedText`, where it failed the
  task, which an orchestrator re-plans. Neither sends the guard's error,
  whose text named the rule a caller could phrase around; the host has
  it on `RunEnd.Err` and in the record. (#164)
- `front/responses.WithHandoff` and `front/a2a.WithHandoff` take a
  handoff within the request that made it. A run that stops on
  `StopTerminate` or `StopPartialTerminate` asks the function, given
  the run's end and the `ToolEnd` events of the batch that stopped it,
  whose `Details` name the destination, for the receiver's
  configuration, and the transcript continues under it in
  the same response or task, the receiver's items relayed as the
  sender's were. `front/a2a` sets it on the task's agent and continues
  that agent, so `WithRecorderFor` records the switch and the
  receiver's run, and a `ToolRecorder` or `ToolElicitor` the new
  configuration leaves nil is kept from the agent's. Without the
  option, a terminating stop with no answer completes with the text of
  the last output of a call whose result set `Terminate`, where
  both fronts completed with no answer: an empty response, or a task
  with no message. (#163)
- Breaking: `Agent.Resume` puts an approval of a call pending as
  `PendingUndispatched` to `Config.BeforeToolCall`, since nothing has
  decided it, and a Block or a Defer applies as it would in a run: a
  deferred call ends the run with `input_required`. A call that never
  started used to run with the hook skipped, so `session.ReplayAnswers`
  followed by a resume ran, after a restart, exactly the calls the
  policy had not yet allowed. A call a record refused and stopped
  before the refusal's output is pending as the new `PendingRejected`
  rather than as never started: it takes only an output, an approval
  returns `ErrCallAnswered`, and `session.ReplayAnswers` answers it
  with the reject's reason. (#159)
- The outputs `Agent.Resume` appends for pending calls carry no
  trigger on their `item_end`, so the session recorder writes no
  `source` on them: their decision says who gave them, and a policy's
  refusal no longer reads as sent by the person who started the run.
  The run's start and the answers' notes keep the trigger. (#160)
- Breaking: `Agent.Resume` runs a keyed call that may have run again
  only under the key of the dispatch it repeats. An answer whose
  `IdempotencyKey` differs, the same arguments under another key,
  returns `ErrAmbiguousCall` unless it carries `WithRunAgain`: a key
  names one operation, and a new key runs the one that may have
  happened as a new one. New arguments still need a new key. A call
  whose dispatch carried no key, from a file written before format
  0.8, is refused under any key the answer names. v0.0.11's note that
  `Answer.IdempotencyKey` "supplies one after a restart" meant that
  key, and no other. (#165)
- An approval of a call that may have run carries the rule that let
  it run again as its reason when it gives none, the new
  `RunAgainSafeReason` or `RunAgainKeyedReason`, as
  `session.ReplayAnswers` spells them, and the session recorder writes
  a `proceed` whenever a call an earlier run dispatched goes to its
  tool again, with the approval's decider, so a person's approval
  with no reason is on the record; one that names nobody is written
  with no decider, where it was `policy`. A driver that gives no reason gets
  `run again`, written before the second dispatch. (#166)
- `session.ReplayAnswers`' doc names `session.AgentOptions` as the
  seed its answers are read against, where it said the context's
  items, under which a never-started call's approval is held to the
  replay rule and refused; the package doc resumes a session with
  both. (#167)
- **Call IDs a record holds stay taken.** The new
  `WithReservedCallIDs` and `Agent.ReserveCallIDs` name call IDs a
  call the model makes must not take although the transcript does not
  hold them; such a call is renamed as a repeat in the transcript is.
  `session.AgentOptions` reserves every call ID on the path, the new
  `session.CallIDs`, and `Recorder.Rebase` reserves them on the agent
  it is attached to. An agent seeded with a session's context after a
  fold did not see the calls the fold left out, so a provider that
  numbers its calls per response reused one, agentsession refused it,
  and the run failed.
- `ItemEnd.ModelCallID` keeps the ID the model gave a call the loop
  renamed, and the session recorder writes it beside the item in an
  `agentturn:model_call_id` member, the new
  `session.ModelCallIDMember`, as the format asks of a writer that
  replaces an ID.
- The Open Responses front relays a renamed call under the loop's ID,
  the one its output names; it carried the model's, so a caller saw a
  call and an output that did not match.

## v0.0.11 - 2026-09-29

- Requires `agenttool` v0.0.10, up from v0.0.9, and `agentsession`
  v0.0.11, up from v0.0.9. The session recorder writes
  `agentsession/0.8`: a 0.5, 0.6 or 0.7 session reads as it stands,
  and v0.0.10 of agentsession refuses a 0.8 file. Two rules read an
  earlier file differently, as agentsession's RFC states: the omitted
  instruction parts stay in force past the entry that wrote them, and
  a call held after its dispatch is held, not in flight.
- The omitted instruction parts under `session.WithInstructionsParts`
  are written only when they differ from the list in force, rather
  than on every config entry, since format 0.8 keeps the list in force
  until a config changes it. A memory with 474 omissions paid 37 KB
  for the list on every write, more than the joined string the parts
  were meant to beat; a 9 byte patch under that list now writes a
  320 byte delta. A list that empties is written as `[]`, which 0.7
  had no way to say, a replace carries the list whenever it is
  non-empty, and a recorder resumed on a path, or after a compaction,
  whose checkpoint carries it, starts from the list in force. (#147)
- An instructions delta under `session.WithInstructionsParts` writes
  each run of unchanged parts as one `keep` rather than naming every
  part by hash, so a memory write under many layers costs the part
  that moved.
- A tool served by agenttool's `mcpserver` finds an elicitor that asks
  the MCP client on its call's context; an agent run inside one puts
  its tools' questions there when `Config.ToolElicitor` is nil, and
  `Recorder.Elicitor` documents how to record them.
- The session recorder compares an env entry's workspace by the
  format's rule, member by member in canonical form, so a workspace
  whose members its host encodes with their keys in another order no
  longer writes a new env entry every run.
- The response entry of a model call that `Config.Retry` tried again
  carries `attempts`, the calls it took with the one that answered, so
  an exporter's `llm_call_count` counts the retries without knowing the
  `agentturn:model_retry` namespace; so does the failed response
  `run_end` writes for a call whose retries ran out. A call that took
  one leaves the member off. An abort during a retry's backoff counts
  the attempt that was due, since the loop reports the retry before
  the delay and the recorder cannot tell that abort from one before
  the attempt streamed. The `model_retry` custom entries stay,
  since they carry what a count cannot: each failure, its delay, its
  model and whether `Retry.Revise` changed the request. (#117)
- A guard that stops a run before the agent answers is reported as a
  refusal by every consumer in this repository again. Since v0.0.10
  made a guard at `BeforeTurn` or `BeforeModelCall` a stop rather than
  a failure, `front/responses` completed an empty response, `front/a2a`
  completed the task with no message, and `tools/agent` returned an
  error that named neither the agent nor the guard. A full run over
  `front/responses` now fails with the guard's error, as a single turn
  already did; `front/a2a` fails the task with it; and `tools/agent`
  returns `agent "<name>": <error>`, which wraps `agentturn.ErrGuard`,
  with the child's `ChildInfo`, and does not ask `WithNoAnswer`.
  `RunEnd.Answer` is the one test the three share: the run answered
  when its items end in an assistant message with text. Text before a
  call is a preamble, not an answer, so a guard that refuses a tool's
  output on the next turn fails the call rather than completing with
  "Let me check.". The rule holds for every guard stop, so a
  `ShouldStopAfterTurn` guard after a turn that only called tools is a
  refusal too, where it used to complete; a stop hook (`StopHook`) or
  the turn budget there still goes to `WithNoAnswer`. A guard that
  stops the run after an answer completes with it, or with the
  `OutputGuard` replacement when it has text; a replacement with no
  text is no answer, and the guard's error is reported. `tools/agent`
  takes its answer from `RunEnd.Answer` for every reason, so a child
  that stopped on its turn budget after a preamble reports no answer
  instead of returning the preamble. `ChildInfo` gains `Agent`, the
  child's name, and the default `WithNoAnswer` error names the agent
  as its documentation said it did. (#138)
- RFC 0001 describes a guard's refusal at `BeforeModelCall` as the
  loop does it: `model_blocked` is raised, then the run stops with cause
  `guard`, and the recorder writes an `agentturn:model_blocked` custom
  entry rather than a failed response. Turn phase 2 gives the guard case
  of `BeforeTurn`. The session writer's comment on a run with no
  response of its own says a guard stop before the first model call
  reads as aborted. (#140)
- The session recorder's run start entry carries `config_base`
  (`session.ConfigBaseMember`), the request hash of the configuration's
  base request, when the recorder knows the configuration. The first
  run of a recorder seeded from a stored path, by `session.Resume`,
  `session.Start` on a header with a `Base`, `Recorder.Rebase`,
  `session.Continue` or a child session reopened under the same call,
  compares with the base the path's last run start recorded, as a
  later run compares with the one before, and settles a change at
  `run_start`. A handoff that crosses a process then files the
  receiver's `BeforeTurn` items under the receiver's configuration, as
  #109 did within one, and a configuration that did not change writes
  nothing there, even when a hook edits the request. A path that
  recorded no base is compared by its settings at the leaf: a product
  whose `BeforeModelCall` edits the request pays a delta at `run_start`
  and the edited one at `turn_start` on its first resume, and
  instructions on the path composed of parts are not compared with a
  base the host's parts do not join, so they are not replaced by a
  string that was never sent. (#139)
- Breaking: `session.WithInstructionsParts` takes
  `func(ctx, req)` and is called for every session the recorder
  writes, a child run's included, with `ctx` naming that session for
  `session.SessionIDFromContext` whether or not the host put the
  child's ID on the run's context. A child agent with layers of its
  own records them as parts rather than the joined string; a function
  that returns no parts for a session leaves it the string, as before.
  A host moves to it by adding the parameter. A function that ignores
  the context is now asked for every child session too: a child whose
  instructions are the root's gets the root's parts and omitted list.
  (#142)
- The loop mints an idempotency key for every call it hands to a tool,
  the run's ID and the call's, and puts it on `agenttool.Call`, so a
  tool that claims `ReplayKeyed` deduplicates under the reference
  harness without a host wrapper. `ToolDispatch` and a pending call
  that may have run carry it, an approval through `Agent.Resume` runs
  the call again with it, and `Answer.IdempotencyKey` supplies one
  after a restart. The session recorder writes it on the `dispatch` as
  `idempotency_key`, which format 0.8 defines, and `session.Pending`
  reads back the key of a call's last dispatch with the arguments
  that dispatch ran with, the pair a run of it again repeats. A call a
  tool makes through `Invoke` gets a fresh key each time, derived from
  nothing, which RFC 0001 lists as open. (#145)
- The session recorder writes a second `dispatch` for a call an earlier
  run dispatched and a resume runs again, durably before the tool runs,
  carrying the key of the dispatch it repeats, so the record holds one
  per hand-off. An output the caller writes for such a call,
  `agentturn.OutcomeUnknown` for one, is preceded by an `answer`
  decision, format 0.8's verdict for a call ended without running
  again, rather than a `proceed`, since the call did not go on toward
  its tool, or a `reject`, since it may have run. The answer carries
  `Answer.By` and `Answer.Reason`, which `Agent.Resume` puts on the
  run's context for an output with `agentturn.ContextWithReasons`
  beside `ContextWithDeciders`; `OutcomeUnknown` carries
  `agentturn.OutcomeUnknownReason`, and `session.ReplayAnswers` says
  which rule declined the call: "not run again: replay unknown", "not
  run again: keyed without a key" or "not run again: no tool". A call
  on a path without dispatch records, which may have run, is answered
  the same way. A call run again gets a `proceed` carrying the
  approval's new `Answer.Reason`. (#144)
- Breaking: `Agent.Resume` applies agenttool's rule for running a call
  again to an approval of a call that may have run, pending as
  `PendingAborted` or, since the loop cannot say, as `PendingUnknown`:
  it runs the call when the tool's replay is safe, or keyed with a key
  known, and otherwise returns `ErrAmbiguousCall` and runs nothing. A
  tool without `WithReplay`, which reads as `ReplayUnknown`, can no
  longer be approved after an abort cut it mid-call, nor after a
  restart that seeds its call as unknown; answer
  it with `agentturn.OutcomeUnknown`, or approve it with
  `Answer.WithRunAgain`, the only way past the rule, whose proceed
  carries `agentturn.RunAgainReason`. A keyed call approved with other
  arguments than the dispatch it repeats ran with is refused unless the
  answer carries a key of its own. A call run again runs with the
  arguments of that dispatch, a decision's rewrite included, which
  `PendingCall.Args` carries. A call cut before it was handed to its
  tool is now pending as `PendingUndispatched`, not `PendingAborted`,
  since it did not run, a deferred call approved and cut so included,
  and one that may have run keeps its reason, key and arguments rather
  than reading `PendingUnknown`. `agentturn.WithPending` seeds an agent
  with what a record says of its pending calls, and `Agent.SetPending`
  a live one after `SetTranscript`, which now keeps what the agent knew
  of a call pending in both transcripts, so a held call stays held
  across a rebase; `session.AgentOptions`
  gives it and the context's items for a stored session in one call,
  `session.Pending` reads the calls, and `session.ReplayAnswers`
  returns the rule's answer for each call pending at the leaf that is
  not held. (#143)
- Breaking: `agentturn.Trigger` gains `Extra`, the caller's richer
  facts about a firing, such as when it was due or which attempt it
  is, which the session recorder writes as members of the trigger
  object beside kind, ref and source, where format 0.8 puts them: on
  the run start, on a queued input's `queued` entry, written again
  after a run end or a resume, and on the item that drains it, so a
  03:00 firing queued behind a busy run keeps its slot.
  `Recorder.Requeue` hands them back to the agent, as
  `json.RawMessage` values. A name the format defines there, `kind`,
  `ref` or `source`, or a value that does not encode as JSON, is
  refused with `agentturn.ErrTriggerExtra` where the trigger enters,
  whether or not a recorder is attached: the agent's `Prompt`,
  `Continue`, `Resume` and `Deliver`, and the loop's `Run` and
  `Continue`, refuse the run before it starts, and `Agent.Queue`,
  which now returns an error, and `Recorder.Queue` queue nothing,
  rather than failing the next, unrelated run. `Trigger.Validate`
  makes the same check. `Trigger` holds a map now and no longer
  compares with `==`. The items a run was prompted with carry its
  trigger on `ItemEnd.Trigger`, and the recorder writes it as their
  `source`, as it already did for a queued input. A child run of
  `tools/agent` no longer inherits the trigger of the parent's run,
  whose `Extra` its recorder would otherwise write on the child's run
  start, nor who answered the parent's pending calls and why;
  `WithRunContext` can give it a trigger of its own. (#146)
- Behaviour change: an item steered during a turn after which the run
  stops, on `MaxTurns`, `ShouldStopAfterTurn`, a terminating result or
  a call that needs input, is no longer appended to the run that
  stopped. It stays queued, and the next run takes it after its
  prompt: a `Prompt("second")` after a `MaxTurns` stop now sends
  `second` before the item steered in the last turn, where the item
  used to come first. A host that wants the item answered first calls
  `Agent.Continue`. `MaxTurns` is now checked at the end of the turn
  rather than at the top of the next. (#148)
- `Agent.Deliver` hands an input that arrives on its own time, a
  detached child's answer, to the model: it returns joined once a
  request of the run in flight has followed the drain that took it,
  and when that run will not call the model again it starts a run for
  it once the run in flight has ended. Called from inside the run, by
  its tool, hook or subscriber or a child run one of its tools made,
  it does not wait. A steer made while a run
  delivered its `run_end`, when `State().Running` still read true,
  waited for the user's next prompt. The run marks itself past its last drain as it
  decides to stop, or in the same step as the drain that finds the
  queues empty, and a `Queued` report made after it names no run. An
  agent mints a run's ID as it starts the run, so `State().RunID` and
  a `Queued` report made before `run_start` name that run rather than
  the one before. `tools/agent.WithDetach` documents delivering with
  it. (#148)
- `agentturn.RunContext` carries `Config.ToolRecorder`, so a record a
  tool's background job writes with `agenttool.WriteRecord` reaches the
  host rather than being dropped without an error. The call is not on
  it: a job carries its call with `agenttool.WithCall` for the record
  to name it. The tool elicitor stays off, with the rest of what
  belongs to the batch. (#149)
- A panic while an `Agent` starts a run, from a nil or misbehaving
  tool in the configuration, no longer leaves the agent's lock held:
  a caller that recovers it can fix the configuration and prompt
  again, where every later call on the agent used to block for good.
  `Prompt`, `Continue`, `Resume` and `Deliver` all release it.
- `front/a2a.WithRecorderFor` records the runs a served agent makes.
  The executor drives each task on an `agentturn.Agent` seeded with the
  stored conversation, rather than on `agentturn.Run`, and hands that
  agent, with the task's context ID, to the function before the run
  starts; a host opens that conversation's session there, points
  `Config.ToolRecorder` at it with `SetConfig`, attaches the recorder
  and returns a context carrying the session ID. What it subscribes
  sees every event in step with the run, so a call's dispatch is
  written before the tool runs and a tool's record lands under its
  call, and the loop goes at the pace of those writes. A subscriber
  error fails the task, or cancels it when the run was being aborted.
  A record that cannot be opened, or a nil context, fails the send:
  the caller gets the error and no task exists. `agentturn.Run` runs
  ahead of its consumer, which a recorder cannot follow. The
  transcript still comes from the `ConversationStore`, which drops the
  calls an aborted run left unanswered while the session keeps them.
  (#141)
- `front/a2a` runs one task per context ID at a time. A message on a
  context ID with a task in flight is refused at once with
  `ErrConversationBusy`, wrapped with `a2a.ErrInvalidRequest`, rather
  than running on the transcript the first task has not saved, which
  lost one of the two turns; a served agent whose tool sends to its own
  conversation gets that error instead of waiting on itself. (#141)
- Two pending states from format 0.8. A call a record holds after its
  dispatch is pending as `PendingDeferred` with the new
  `PendingCall.Dispatched` set, the key and the arguments of that
  dispatch: it waits on the caller and may have run, so
  `Agent.Resume` holds an approval of it to the replay rule as it
  does an aborted call's, which `PendingCall.MayHaveRun` reports, and
  the recorder writes the approval as a `proceed` and a second
  `dispatch`, and an output as an `answer`. A call an `answer` ended
  before a crash wrote its output is pending as the new
  `PendingAnswered`: `Agent.Resume` refuses an approval of it with
  `ErrCallAnswered`, the recorder writes its output with no decision,
  since the format allows nothing else after an answer, and
  `session.ReplayAnswers` gives `OutcomeUnknown` as that output.
  `session.Pending` read both as other states: the first as a plain
  hold approved without the rule, the second as unknown, whose
  approval the store refused. (#143)
- Breaking: `session.DispatchKey` and `session.IdempotencyKeyMember`
  are gone. agentsession reads the key into
  `DispatchEntry.IdempotencyKey`, so a dispatch no longer holds it in
  `Unknown`, and `Call.IdempotencyKey` with `Call.DispatchedArgs` read
  the pair a run again repeats.

## v0.0.10 - 2026-09-28

- Requires `agenttool` v0.0.9 and `agentsession` v0.0.9, up from
  v0.0.8. The session recorder writes `agentsession/0.6`, which adds
  optional members only; a 0.5 session reads as it stands, and v0.0.8
  of agentsession refuses a 0.6 file, as a 0.x reader refuses a later
  minor. A store now honours a header's `base` at `Create`, so a
  forked session can be written through any of them.
- `session.WithInstructionsParts(fn)` gives the recorder the parts a
  request's instructions are composed of and the parts the host left
  out, so config entries carry `instructions_parts` and
  `instructions_omitted` rather than one string. A change to one layer
  is a delta naming that part, the others by hash: a 13 byte memory
  write under two 4000 byte layers is a delta of a few hundred bytes
  where it repeated the whole prompt. `fn` is called with the request
  about to be sent, after `BeforeModelCall`, so a product whose hooks
  rewrite the instructions takes its parts from what they left; parts
  that do not join to the instructions sent are dropped and the string
  is written, as without the option, so a product's composition never
  fails the run; so are parts the format refuses, one with no ID or two
  sharing one, and an omitted part with no ID is dropped. Omitted
  parts are written on every config entry while there are any, and on
  an entry of their own when only they changed; the format cannot say
  the list emptied, so a reader keeps the last one written. A session
  recorded before the option was set has the joined string on its
  path, and its first entry under the option carries every part's
  text, once. It applies to the recorder's own session. Without the option nothing
  changes. RFC 0001 draft 0.2 resolves its open question on
  instructions as parts. (#114, #121, #129, #90)
- **Breaking, in what is recorded.** The recorder writes more of what
  the loop knows, and every addition is an entry or a member a reader
  written against 0.5 ignores; nothing already written changes its
  hash, and no `ref` changes except a guard's.
  - An allowed call whose decision gave a reason, the grant that
    allowed it, is a `proceed` decision carrying the reason. A hook
    that returns nil or no reason writes nothing, as before. (#130)
  - A guard's stop writes the run end's `ref` as the cause followed by
    the guard's error, `guard: <error>`, where it was `guard` alone and
    the error was lost. The other causes are unchanged. (#110)
  - Every failed model attempt that is tried again is a custom entry in
    `agentturn:model_retry` (`session.ModelRetryNS`): the attempt, the
    error, the delay, the failed attempt's model and whether
    `Retry.Revise` changed the request. It precedes the response of the
    attempt that answered and holds no item and no setting, so an
    exporter can count a turn's calls; agentsession's exporter reading
    it for `llm_call_count` is filed there. (#117)
  - A configuration that changed since the last run, through
    `Agent.SetConfig`, is settled at `run_start`, before any item of the
    run, so what the new configuration's `BeforeTurn` appends is filed
    under it. A configuration that did not change writes nothing there,
    even when a hook edits the request every turn, and `turn_start`
    still settles the request as sent. The first run of a resumed
    recorder has no last configuration to compare with and settles at
    `turn_start`, as before. (#109)
  - `WithEnv` compares entries with the members the library does not
    define, so a container restart named in one is written; an
    unchanged environment still writes nothing. (#128)
  - The run start carries the trigger in its parts as `trigger`, beside
    the joined `ref`, which is unchanged. `agentturn.Trigger` gains
    `Source`, the layer that took the input, which the joined string
    leaves out. (agentsession #82)
  - A custom entry a tool's record, a recordable details value or a
    nested call writes carries `call_id`: the call on the tool's
    context, or for a nested call the call whose tool made it, and
    nothing when the session does not hold the call, as for a child
    run's context, which carries its parent's call. The records of a
    parallel batch now say whose each is. (agentsession #87)
- `Recorder.Annotate` returns the ID of the entry it wrote, and
  `Recorder.EntryOf(ctx, item)` returns the entry of an item the
  recorder wrote, so a checkpoint does not depend on subscriber order.
  **Breaking**: `Annotate` returned only an error; a caller that
  ignored the ID writes `_, err :=`. (#124)
- `Config.ToolElicitor` installs an `agenttool.Elicitor` on every tool
  call's context, and `session.Recorder.Elicitor(by, fn)` wraps one so
  a question a tool asks the user mid-call, an MCP server's elicitation
  through mcpclient among them, is written as a custom entry in
  `agentturn:elicitation` under the call, with the message, the schema
  or URL, the action, the content and who answered, before the answer
  returns to the tool. A nil `fn` answers `cancel`, since nobody was
  asked. (agenttool #48)
- A call whose `tool_dispatch` a subscriber refused is pending as
  `PendingUndispatched`, since the loop knows its tool never ran, where
  it read `aborted`, "may have run". The docs of `ToolDispatch`,
  `Recorder.Attach` and RFC 0001's `tool_dispatch` row say a subscriber
  that vetoes a dispatch is registered before the recorder. A `reject`
  that withdraws a written dispatch waits on agentsession's RFC and is
  an open question. (#119)
- RFC 0001's open question on a `proceed` with no `dispatch` is
  resolved by agentsession #78: the format admits it.
- **Breaking**: an error wrapping `ErrGuard` from `BeforeTurn` or
  `BeforeModelCall` stops the run with `ReasonStopped` and `StopGuard`,
  the error on `RunEnd.Err`, as it does from `ShouldStopAfterTurn`; it
  ended the run with `ReasonError`, so a cost limit either overshot by a
  call or was filed as a failure. The turn has no `turn_start`; a stop
  from `BeforeModelCall` still raises `ModelBlocked` with the refused
  request, which the recorder writes as a custom entry in
  `agentturn:model_blocked` carrying the error and the request hash,
  since a failed response would make the record read the stop as a
  failure. Any other error is unchanged. (#116)
- **Breaking**: an item steered while the agent is idle joins the next
  run before its first model call, after the prompt, where it waited
  for the first batch and reached the model one call late. A run that
  begins with approved calls still drains after their batch, and a
  refusal on `Resume` leaves the queue for the run after it. (#123)
- `Agent.Queue(ctx, mode, items...)` is `Steer` or `FollowUp` with the
  trigger on `ctx` carried on each item's `Queued` report, which gains
  `Trigger`: an input that joins a run has a provenance of its own. (#67)
- **Breaking, in what is recorded.** The recorder writes the inbox and
  closes the runs it inherits. (#67, #120, #94, #118)
  - Every `Queued` report is a `queued` entry, with the mode and the
    trigger, before the item is appended, and the item entry that
    appends it names it in `queued_from` with the trigger as `source`.
    A run end closes the entries of the inputs it did not append, so
    the recorder writes them again after the end, since the agent
    still holds them. `Start` promises `queued` in the header by
    default. After a kill, `Session.PendingQueued` lists what was
    accepted and not appended, and `Recorder.Requeue(ctx, agent)` hands
    it back to the agent without writing it a second time; an input
    nobody takes up is closed by the next run end and not written again.
    An input accepted while the agent is idle is reported, and written,
    at the next run's start; `Recorder.Queue(ctx, agent, mode, items...)`
    writes it first and then queues it, for a host that must not lose
    one between runs.
  - `Resume` closes a run left open at the leaf, which a crash cut off,
    with reason `error` and ref `cut off: closed on resume`, before it
    returns, and queues the inputs that run owed again after the end,
    as agentsession #86 settled: the writer that continues the path
    owns the run. `Rebase` into a run closes it `interrupted` with ref
    `rewind to <entry>`, leaving what that run owed behind, and writes
    on the new branch what the agent holds, unless its entry is still
    pending there; a rebase between runs with nothing held appends
    nothing.
  - `Start` on a header with a `Base` seeds the recorder from the
    context at the base, as `Resume` does at the leaf, so an agent
    seeded with it records requests that carry hashes, and closes a run
    the base is inside, `interrupted`, with ref `fork at <entry>`, and
    the inputs the prefix owes after a run's end are the fork's to take
    up with `Requeue`. Every
    store honours a base since agentsession v0.0.9. (#118)
- The batch of calls approved through `Agent.Resume` keeps turn 0,
  which the tool events' docs now state: it runs before the run's first
  model call, and a synthetic turn would either write a failed
  response into the record or count against `MaxTurns`. (#113)
- RFC 0001 resolves its open questions on durable queues (#67) and a
  run the process died inside (#94), and says who closes an open run.
- **Fixed**: `front/responses` relays what `OutputGuard` left. In a
  full run a message the guard replaced after its deltas went out is
  carried as the replacement on its `output_text.done`,
  `content_part.done` and `output_item.done` events and in the
  response, where the relay found the replacement did not extend the
  streamed text and closed the message with the original; the deltas
  cannot be taken back, so a client renders on done. A request with
  the caller's tools, which calls the model once itself, now runs the
  guard on each assistant message as the loop does, with no run ID and
  turn 1; it ran none. A replacement of another shape than what was
  streamed, a refusal over text or two parts over one, keeps the
  stream well formed: the streamed parts are emptied at their indices
  and the replacement's other parts are written after them. A message
  the guard kept streams exactly as before. (#108)
- `agentturn.RunContext(ctx)` returns, on the context of a tool call, a
  hook, the transform or the model call, the run's context: the values of the context the run was
  started with and the run ID, cancelled by `Agent.Abort`,
  `AbortCause` or the cancellation of the prompt's context, with the
  cause, and not when the batch or the run ends by itself. Background
  work that must outlive its call derives from it, where the call's
  own context ended with the batch and nothing else was on it. The
  low-level `Run` and `Continue` cut it when the caller's context ends
  or the consumer breaks out before the run's end. (#125)
- `agentturn.Steered(ctx)` returns a channel a steer into the tool's run
  closes, during its batch or before it and not yet drained, so a tool
  that only waits returns early; the steered item joins the run after
  the batch as before, the loop does not cut the tool, and the next
  batch listens afresh. nil outside an agent's run. (#126)
- `tools/agent.WithDetach(fn)` makes a call return once the child's run
  has started, with an output saying it is working and a `ChildInfo`
  naming the run, and hands the run's end to `fn`; the child runs on
  `RunContext`, so an abort of the parent's run cuts it and the parent
  ending does not. The session recorder writes a detached child's
  session through its end, after the call's `tool_end`, and releases
  its writer then. (#127)
- `tools/agent` carries `ContextWithRetry` from a later `Prompt` of a
  spawned child to its observer, so a recorder starts that child's
  session afresh; it never saw the mark. (#122)
- `PendingCall.Tool` is the tool a pending call resolved to in the run
  that made it, nil for a call no tool has or one found in a seeded
  transcript, and `ToolEnd.Reason` is the decision's reason for a
  blocked or deferred call, so a front asking the user can show what
  it asks about and why. Neither changes the record. (#112)
- `ChainTransform(fns...)` runs transforms in order, each on a copy of
  what the one before returned, so a product's own shaping runs before
  the compact transform. A request a product transform changed has no
  hash, as with one transform. `compact.Fold.First` is the first item
  a fold kept, and `Recorder.Fold` finds its entry by that item rather
  than by the fold's index, which counts the transcript the fold was
  given. A fold whose first kept item the recorder wrote nowhere, after
  a transform that replaced items, or in two places, one item value
  appended twice, is written as a custom entry in
  `agentturn:compaction_unplaced` rather than a compaction naming the
  wrong entry, and the run goes on. (#115)
- `OutputInfo.Output` holds the items of the response that precede the
  message, and the guard's docs say that whether a message is the
  answer is unknown when it runs, since a model may speak before a
  function call; a guard that needs finality reads `TurnInfo.Final`.
  (#111)

## v0.0.9 - 2026-09-28

- Requires `agenttool` v0.0.8 and `agentsession` v0.0.8, up from
  v0.0.7. The session recorder writes `agentsession/0.5`, whose entry
  IDs are envelope hashes; sessions written under 0.4 read by
  migrating in memory, as that library says.
- **`tool_dispatch`** reports the moment a call is handed to its tool:
  after it has taken a slot in the bound and its turn in a serial
  batch or a resource chain, and before the tool runs. `tool_start`
  keeps its place, when the call is decided, in the model's order for
  the whole batch. The event is raised from the executor's `OnStart`
  on the call's own goroutine, serialised with the run's events, and a
  subscriber that fails on it stops the call before its tool runs and
  ends the run with reason `error`, as any delivery failure does; the
  call is then pending as `aborted` with no side effect behind it.
  (#93)
- **Breaking, in what is recorded.** `session` writes the `dispatch`
  entry from `tool_dispatch`, per call, rather than from `tool_start`,
  per batch. A call cut off before it reached its tool, waiting for a
  slot or its turn, now has no dispatch and reads as never started; it
  read as in flight before, so a resume after a kill treated every
  call of the batch as possibly run. A call the loop refused itself, a
  name no tool has or arguments that are not an object, is recorded
  as a `reject` decision by `policy` carrying the error the model saw,
  where it was written with a dispatch it never earned. (#93)
- `Config.ToolRecorder` is `agenttool.Executor.Recorder` for every
  batch, so a tool that writes a record while it runs with
  `agenttool.WriteRecord` reaches the host under the loop; it was a
  no-op, since the loop installed nothing. `session.Recorder.RecordFunc`
  is the value to set it to: each record lands as a custom entry in
  the record's namespace, at the leaf of the run on the context,
  durably before the tool goes on. (#97)
- **Fixed**: a hook or a subscriber that fails while a tool batch is
  in flight no longer leaves the running calls without their
  `tool_end`. The batch is settled as an abort settles it: every call
  that has not ended gets a `tool_end` carrying the failure, the
  outputs of the calls that finished with a result of their own are
  appended, and the rest are pending as `aborted`; a call whose
  after-call hook failed has no result and is cut. The failure stops
  the batch's tools through their context, with the failure as the
  cause, and the executor is drained before anything is ended, as
  under an abort, so a call that returns its own result on the way out
  is settled through the after-call hook and appended, or cut when the
  hook itself was what failed, and a tool's `tool_end` follows its
  return. An abort that a subscriber or the
  after-call hook fails inside now ends every cut call before the
  failure is reported, the remaining cut calls skipping the hook, and
  a nested call whose hook or delivery failed gets its `tool_end`
  before the error returns to the tool. A `tool_end` counts as raised
  when the loop delivers it, so a subscriber that fails on one never
  sees the call ended twice. (#101)
- **Fixed**: `ToolDecision.Terminate` on an allowed call that runs
  now ends the run with `StopTerminate`, or `StopPartialTerminate`
  when the rest of the batch did not agree, as the doc comment
  promised; it was honoured only for a call settled in preflight. An
  `AfterToolCall` override does not clear the hint. (#102)
- **Fixed**: a wire `error` event the model sends before its answer
  opens is a failed attempt like a cut stream, retried under
  `Config.Retry` with the wire error itself offered to the policy. It
  was treated as a committed attempt and never retried, so a 503
  reported that way defeated the retry and the fallback chain. An
  error event after the answer opened is still final. (#103)
- `docs/rfcs/0001-agent-loop.md` states the loop's contract as draft
  0.1, structured as agentsession's and agenttool's RFC 0001: the
  transcript, the request procedure, the phases of a turn, the batch
  and its decisions, the run end with its reasons and causes, pending
  calls and the resume, cancellation, the event catalogue with its
  order and invariants, delivery, the queues, the hooks and their
  chains, nested calls, composition, what each event gives the
  record, the Go binding as a table, and conformance. The open
  questions name the issues that track each gap. Checking the draft
  against the code found the three defects fixed above. (#81)

## v0.0.8 - 2026-09-23

- **Fixed**: a fold that pinned items, `compact.WithPin`, is written to
  the compaction entry's `pinned` member, which the context algorithm
  places after the summary as the request carries it. The recorder put
  them in the `fold` extension member instead, which `BuildContext`
  never reads, so the context rebuilt from the record was missing them
  and the recorder declined a request hash it could not stand behind.
  The calls after such a fold now keep their hashes,
  `Session.RequestContext` rebuilds the input that was sent, and the
  pinned items are in the context `Resume` and `Continue` seed from, so
  the pin predicate still has something to match after a restart. The
  v0.0.7 entry below says those calls are recorded without a hash; that
  was the behaviour until this release. (#78)

  **Breaking, in the fold member.** `session.FoldCall.Pinned` is gone:
  the pinned items are the format's now, and the member names the
  fold's own model call and nothing else. A session written by v0.0.7
  with a pinned fold still carries them under `fold.pinned`, still has
  no request hashes on the calls after the fold, and is not repaired by
  reading it with this release — nothing about that file is wrong, it
  is short the member the context algorithm reads.

- **Breaking, in what is recorded.** A run whose segment holds no
  response of its own is written as `stopped` only when it answered a
  call an earlier run's model call made and left no call on the path
  without an output, and as `aborted` otherwise. v0.0.7 wrote `stopped`
  for every responseless segment, which disagrees with
  `agentsession.ComputeReason` for a run that answered nothing or that
  answered only part of what was pending, and so failed `Run.Verify`.
  The loop cannot produce either of those shapes — `Resume` refuses a
  partial answer — so this reaches a host driving `agentturn.Run`
  itself through the public `Recorder.Handle`. (#78)

## v0.0.7 - 2026-09-23

- Requires `agentsession` v0.0.7, `agenttool` v0.0.7 and `openresponses`
  v0.0.12, up from v0.0.5, v0.0.5 and v0.0.9.
- **Breaking, in what is recorded.** `session` writes `stopped` rather
  than `aborted` for a run whose segment has no response of its own — a
  resume whose approved batch terminated, or a refusal on Resume.
  agentsession v0.0.6 took those shapes out of the cascade's `aborted`
  step, so `stopped` is now what the segment reads and what
  `Run.Verify` accepts; writing `aborted` was the accommodation the old
  cascade forced, and it now fails verification.

  **Sessions written before v0.0.7 are affected, and they are not
  corrupt.** One of them that holds a terminating resume or a refusal
  on resume carries `"reason": "aborted"` on that run entry, which was
  the right value under RFC 0001 draft 0.2. Draft 0.3 moved the answer,
  so reading the same file with `agentsession` v0.0.6 or later fails
  `Run.Verify`, `VerifyRecords` and the `agentsession verify` CLI with
  *run end disagrees with its segment: … wrote aborted, segment reads
  stopped*. Nothing else about the file changed and no item, response
  or hash is wrong; it is the reader's rule that moved under it.
  Sessions written from v0.0.7 on carry `stopped` and verify. There is
  no migration for the old ones: rewriting the run entry's reason in
  place is the only fix, and whether that is worth doing is a judgement
  about the archive, not about the file. (#78)
- The `session` tests accept `agentsession.ErrNoHash` from `Verify`,
  which agentsession v0.0.6 added for a response that recorded no
  request hash. The recorder legitimately writes none whenever a layer
  edits the request outside the transcript, which is the case several
  of those tests construct.

- `Queued` reports an item `Agent.Steer` or `Agent.FollowUp` accepted
  into a queue, with which queue it went into and the run that was in
  flight, so a host writing what it accepted can tell an item it was
  handed from one a run produced, where before the two were the same
  user message with nothing to separate them. The report is not the
  accept: the item is queued when the call returns, and the goroutine
  that owns delivery reports it at its next event, before anything that
  item produces. Steer and FollowUp keep their signatures and never
  wait on delivery, so steering from inside a subscriber is safe, and a
  host that must not lose an input writes it before it accepts it. The
  queues, `State.Steered` and `State.Queued` are unchanged. (#67)

- `compact.WithPin(fn)` keeps the items fn reports through a fold:
  whatever part of the folded prefix they were in, they follow the
  summary in the request, in their order, so a stream rule's reminder
  or a policy notice survives compaction as itself rather than as
  whatever the summary model made of it. `WithKeepLast` keeps a window
  at the end and nothing kept a member of the part that is folded.
  `Fold.Pinned` reports them and `session` names them in the
  compaction entry's `fold` member; because a compaction entry says
  only where the kept tail starts, the calls after a fold that pinned
  anything are recorded without a request hash rather than with one
  that would not verify. (#78)

- `Retry.Revise` may change the request the next attempt sends: another
  model, a lower effort. `ModelRetry` carries that request, and
  `session` settles on it, so a fallback chain lives in the loop rather
  than under it as a `Streamer` over its legs, where no event described
  the switch and the config on the path named the model that did not
  answer. The retry's settings replace the failed attempt's rather than
  adding to them, since an attempt that never answered wrote nothing.
  (#77)

- `agentturn.Invoke(ctx, name, args)` runs one of the turn's tools from
  inside another as if the model had asked for it under the call in
  flight: `BeforeToolCall` decides, `tool_start` and `tool_end` carry
  the new `Parent` naming the call that made it, `AfterToolCall`
  applies, and `session` writes a custom entry in the
  `agentturn:nested_call` namespace before and after, since a nested
  call has no function_call item for a dispatch to name. A tool that
  let its code reach the agent's other tools through an `agenttool.Set`
  of its own ran them past the policy, the events and the record
  alike. A nested call appends nothing to the transcript, and a hook
  that defers one refuses it, since there is nobody to ask while a tool
  is running. Delivery is serialised, so a subscriber is never called
  from two goroutines at once. (#76)

- **Fixed**: `Retry` committed an attempt as soon as any output item
  opened, and a reasoning model opens its reasoning item before its
  text, so a 503 between the summary and the first token was final and
  left a transcript ending in a reasoning item, which `Continue`
  refuses and a strict server rejects. An attempt commits when a
  message or a function call opens; an item completed before that is
  held, reaching subscribers as item_start and item_update so a front
  still renders thinking live, and is appended when the attempt commits
  or dropped when it ends without committing. The transcript never ends
  in a bare reasoning item. (#71)

- `Agent.AbortCause(err)` cuts a run with a reason, and the loop reads
  `context.Cause` wherever it read the bare context error, so a host
  that cancels the run's context itself with `context.WithCancelCause`
  is heard too. `RunEnd.Err` carries the cause and a recorder writes it
  as the run's end, so a harness that cuts a stream for a rule, an
  advisor, a coordinator or a user pressing Esc can count them apart
  instead of recording four "context canceled". `Abort` is
  `AbortCause(nil)` and keeps its meaning. (#70)

- `ChainBeforeModelCall`, `ChainBeforeTurn`, `ChainShouldStopAfterTurn`,
  `ChainBeforeToolCall` and `ChainOutputGuard` join several values for
  one hook into one. Every hook is a plain field, so a product that
  follows two layers' READMEs in turn keeps the second assignment and
  loses the first with no error and no sign, which is how a memory
  block silently freezes at the value it had when the process started.
  The semantics are stated: in order, the first error stops the chain,
  the first stop ends the run, BeforeTurn concatenates, BeforeToolCall
  folds deny over ask over allow with the first reason of an action
  kept, and each output guard sees what the one before it left.
  `Config`'s doc comments name the layers that contest each field. (#64)

- `tools/agent`: the child runs as an `agentturn.Agent` rather than
  inside the low-level `Run`, and `WithSpawn(fn)` hands it to the host,
  keyed by the call, before the run starts: a host can steer a running
  child, abort one without cutting its siblings or the parent, and
  prompt it again once the tool has returned, which is what a hub that
  fans work out to subagents does. Nothing an observer sees changes,
  except that every event is now a barrier, as it is for the parent, so
  a child's dispatch is durable before its tool runs. The observer
  stays subscribed after the call, so a later run the host starts is
  recorded into the same child session. (#72)
- `tools/agent`: `WithRunContext(fn)` gives the child run a context of
  the host's making, derived from the call's; `ContextWithConfig` and
  `ContextWithRetry` are exported for a host that runs a child agent
  itself and observes it with the same function. (#72, #73)
- **Fixed**: a child session was filed under no working directory, so
  every child landed in a store's `default` bucket and no listing
  scoped to a directory ever showed one, although the child ran in its
  parent's process and its parent's directory. The child header
  inherits the parent's `CWD`. (#66)
- `session`: `Recorder.ChildContext`, for `agent.WithRunContext`, puts
  the ID of the session a child run will be written to on the context
  the child is given, and `SessionIDFromContext` reads it, so a layer
  that attributes its writes to a session, a memory journal for one,
  names the child's session rather than the parent's.
  `ContextWithSessionID` is the same for a host's own runs. (#63)
- **Fixed**: a second run under one call always reset the child
  session's leaf, which a revived subagent is not: it answers from its
  own context, and the new root rebuilt one item of the seven its
  request carried, with no hash. A second run continues the session at
  its leaf; a host that means a retry from a clean start says so with
  `agent.ContextWithRetry`. (#73)

- `Answer.By`, set with `Answer.WithBy`, names who decided an answer to
  a pending call, in the session format's terms: `human` for a person
  at a prompt, `policy` for a rule that answered on its own, `agent`
  for another model. It rides on the `ToolDecision` the loop
  synthesises for an approval and, for an output the caller wrote,
  which raises no tool_start, on the run's context, where the recorder
  finds it with `agentturn.DeciderFromContext`; `Agent.Resume` attaches
  it and `ContextWithDeciders` is there for a host driving the
  low-level `Run`. There is no default: a policy engine answers through
  Resume as often as a person does, so an answer that names nobody is
  recorded as an anonymous decision rather than guessed at. (#65)
- `agentturn.Hidden(item)` marks an item as part of the model's context
  that a renderer should hide: a stream rule's interrupt report, an
  advisory, a notice a keyword added. It is a wrapper the loop strips
  as it appends, so the transcript, the request and every type switch
  see the item itself; `ItemStart.Hidden` and `ItemEnd.Hidden` carry
  the mark, and `session` writes the entry with the format's `visible`
  false. `Unhide` unwraps one. It works wherever the loop appends a
  caller's item: `Prompt`, `Steer`, `FollowUp`, the prompts of `Run`
  and what `BeforeTurn` returns. (#75)
- **Fixed**: `session` recorded a held call without the reason the hook
  gave, although the reject arm two lines away wrote one, so a session
  said three calls were held and nothing said which rule raised the
  prompt. A hold carries the decision's reason; the model still sees
  nothing for a deferred call. `ToolDecision.Reason` documents that it
  is the reason of a decision whatever the action, not only the message
  a block shows the model. (#62)

- **Fixed**: `session` wrote the reject decision that carries an output
  the caller supplied only for a call it was holding, so a call seeded
  from a branch whose dispatch and hold are on the path it left ended
  with an output and no dispatch, which `VerifyRecords` reads as a
  broken promise. The decision is written for any call the path holds
  no dispatch and no reject for, which is what a reader takes an output
  the caller wrote to mean; a held call is unchanged. (#68)
- **Fixed**: `session` wrote a stream cut after a completed item as a
  failed response with no response ID, so the context algorithm found
  no items to strip and read the items the cut call produced as its
  input, and the recorded hash mismatched. Every interrupted run of a
  model that completes an item before the cut, a reasoning model for
  one, was a `verify` failure. The failed response carries the ID of
  the response the stream named, learned from every item event it
  raised, so an interrupted turn names the response it was cut out of
  whether or not the attempt ever appended anything. (#69)
- `session`: `Recorder.Rebase` with the empty entry ID is the reset a
  product's `/clear` makes: the session's leaf is reset so the next
  append starts a new root, and the recorder forgets the settings, the
  items and the calls of the branch it left, so the new root opens with
  a full config entry and its responses carry hashes again. Before
  this, a reset leaf could not be told to the recorder at all, and the
  root it wrote rebuilt with no model and no instructions. (#74)

## v0.0.6 - 2026-09-20

- Depends on `agenttool` v0.0.5, and `session` writes a tool's side
  data: a `Result.Details` value that implements `agenttool.Recordable`
  is written on `tool_end` as a custom entry in the namespace it names,
  between the call's dispatch and its output, so a tool keeps what its
  output does not carry, the full bytes of a truncated result for one,
  without the recorder knowing its type. (#53, the library half)
- Depends on `agentsession` v0.0.5, the release that implements RFC
  0001 draft 0.2, and `session` writes the record entries the draft
  added, so a session written by this recorder is resumable from the
  file alone: which calls reached their tools, which are held on a
  decision, why each run started and how it ended. `agentsession
  verify` passes, record checks included, on every session the test
  suite writes. (#31, #34, #44, #48, #50, #38, #47, #52)
- `session`: `Start` promises `run`, `dispatch` and `decision` in the
  header's `records` unless the caller set them. Every run is
  bracketed by a `run` entry: the start carries the loop's source,
  input or resume, and the `Trigger` on the context as `ref`; the end
  carries the reason in the format's terms and the run's calls left
  without an output. Every call handed to its tool gets a `dispatch`
  on `tool_start`, durable before the tool runs under the barrier. A
  blocked call is a `reject` decision with its reason; a deferred call
  a `hold`; an approval of a held call, or a hook that rewrote the
  arguments, a `proceed` carrying the arguments the tool ran with, so
  the record says what ran while the function_call item stays as the
  model wrote it; an output the caller wrote for a held call is
  preceded by the `reject` it is. `Resume` seeds the pending calls
  from the path so their records anchor after a restart. (#31, #34,
  #44)
- `session`: a child session's ID is derived from the parent's and the
  call's as the format recommends, its header names the call in
  `spawned_by` and promises the same records, the link from the parent
  is written when the child starts, at dispatch, and a retry of the
  same call continues the child session from a new root. tools/agent
  puts the call on the observer's context for this.
- `session`: `WithEnv` takes a function the recorder calls once per
  run for the environment, written as an `env` entry when it differs
  from the last one written or found on the path by `Resume`. The
  recorder gathers nothing itself. (#52)
- `session`: a call `BeforeModelCall` refused is recorded as a failed
  response carrying the hook's error and the hash of the request that
  was built, distinct from a call that was made and failed, through
  the new `ModelBlocked` event. (#38)
- `session`: a compaction entry carries a `fold` member naming the
  fold's own model call by response ID, model and request hash, so a
  replay can recognise the fold's call; `compact.Fold` carries the
  fold's `Request` and `ResponseID`. The hash is of the fold's request,
  which no path rebuilds, and is never written as a response. (#47)
- **Breaking**: `RunEnd.Pending`, `State.Pending` and
  `agent.ChildInfo.Pending` are `[]PendingCall`, each call with why it
  has no output: `PendingDeferred`, `PendingAborted` for a call cut off
  in flight, whose tool may have run, and `PendingUnknown` for a call
  found unanswered in a seeded transcript. `PendingCalls` returns the
  calls alone. (#34)
- **Fixed**: an abort inside a tool batch discarded the outputs of the
  calls that had finished, so on resume a call that ran was
  indistinguishable from one that never did. The outputs of the calls
  that finished are appended, in the batch's order, before the run
  ends; only the calls the abort cut off are pending. (#48)
- **Fixed**: a message appended after an unanswered function call hid
  it from the pending set, so `Continue` and `Prompt` accepted a
  transcript a strict server rejects. A call with no output anywhere
  later in the transcript is pending, whatever messages intervene.
  (#50)
- `session`: `Recorder.Rebase` moves the session's leaf and reseeds the
  recorder from the context there, so a branch with a live recorder
  records the deltas and the fold alignment of the branch it continues
  rather than the one it left; it appends nothing and refuses while a
  run is active with `ErrRunActive`. (#49)
- `session`: a recorder attached to an agent takes the agent's
  configuration again at every run, so `Agent.SetConfig` reaches the
  record as a config delta and as the filter in force; `WithFilter`
  serves `Handle` without an agent and a configuration whose Filter is
  nil. (#41)
- `session`: `Continue` rolls a session over into a successor through
  `agentsession.Continue` and returns a recorder seeded from it. The
  package documents that a link is never a context edge: a subsession
  is self-contained, a change of settings within a conversation is a
  config entry, and a rollover is a successor. (#40)
- `session`: `Recorder.Annotate` appends a custom entry at the current
  leaf of the session of the run on the context, and one made from a
  subscriber during turn_start lands before that turn's config entry
  whatever the registration order: the recorder holds the settle it
  computed on turn_start until the turn's next event. (#51)
- `session`: a response carries a request hash only when the recorder
  can stand behind it, when the request's input is what the stored
  path rebuilds from the items it wrote, the fold it last recorded and
  the filter in force. A request a Transform or a BeforeModelCall
  changed in a way the record does not describe, or that carries items
  the recorder never wrote, is written without a hash, and
  `Session.Verify` reports it as unverified rather than as a mismatch.
  (#35, the recorder half)
- `RunEnd.Cause` says what stopped a run with `ReasonStopped`:
  `StopMaxTurns`, `StopHook`, `StopGuard`, `StopTerminate`,
  `StopPartialTerminate` or `StopRefused`; the recorder writes it as
  the run end's `ref`. A `ShouldStopAfterTurn` hook that returns an
  error wrapping `ErrGuard` ends the run as a policy stop, with the
  error on `RunEnd.Err`, rather than as a failure, and `TurnInfo.Final`
  says the turn called no tools. (#37)
- **Breaking**: a batch in which some results set `Terminate` and
  others do not now ends the run, with `StopPartialTerminate`, instead
  of continuing as if nothing had asked to stop; the other calls still
  run and their outputs still land. A batch whose every result
  terminates stops as before, with `StopTerminate`. (#36)
- `Config.OutputGuard` runs on each assistant message as the stream
  completes it, before it is appended, delivered as item_end or
  recorded, and may replace it with a placeholder; function calls and
  every other output item never reach it. (#37)
- `Config.BeforeTurn` returns items the loop appends to the transcript
  at the start of each turn, with their item events, so per-turn
  context is a fact about the path and a recorded session rebuilds the
  request it was part of. (#35, the loop half)
- `ToolCallInfo` carries `Batch`, every call of the turn in the model's
  order, and `Index`, so a policy that defers one call can hold the
  rest of the batch. (#42)
- `Refuse` answers a pending call and ends the run with `StopRefused`
  instead of calling the model, for a refusal that should end the turn;
  `Answer.Terminate` is behind it. The outputs are still appended. (#43)
- `Answer.Note` and `ToolDecision.Note` carry what the user or the
  policy said with the result: appended after the batch's outputs as a
  user or a developer message, so the model reads the result and the
  note together in the same turn; `Answer.WithNote` attaches one. The
  steer queue is drained after an approved batch, as after any batch.
  (#45)
- **Fixed**: a tool list from `ToolProvider` skipped the duplicate-name
  check that `Config.Tools` gets before a run. The provided list is
  validated once per turn and a bad one fails the turn naming it. (#46)
- **Fixed**: the low-level `Run` and `Continue` accepted a transcript
  with an unanswered function call, which `Agent.Prompt` refuses; they
  now fail with `ErrInputRequired` unless the prompts' leading outputs
  answer it. (#39)
- `tools/agent`: a child that ends without a final assistant message
  no longer returns an empty output. By default the parent's model sees
  an error naming the cause, or the last tool output when a terminating
  tool answered on the child's behalf; `WithNoAnswer` sets what it sees.
  `ChildInfo.Cause` carries the child's stop cause. (#30)
- `tools/agent`: the snapshot a `WithTranscript` seed receives has every
  in-flight call of the batch answered with a placeholder output, the
  child's own naming the agent, so a seed that keeps the conversation
  hands the child a valid input; the parent's snapshot is unchanged.
  `New` panics on a `Config.Name` a provider rejects as a tool name
  unless `WithToolName` gives one. (#39)
- `State.Steered` and `State.Queued` are the queued items themselves,
  copies of the steer and follow-up queues, so a host that promised a
  sender it has an item can persist it and queue it again after a
  restart. `Steer`, `FollowUp`, `Abort`, `SetConfig` and
  `SetTranscript` document that the queues live in memory and survive
  everything but the process. (#32)
- `TurnStart.Inputs` names the items appended since the previous turn's
  response, or since the run started, so a front routes a response to
  the messages it answers without counting item events between turns.
  (#33)
- `AfterToolCall` documents that an override is invisible to every
  subscriber and recorder, so a cap on tool output belongs in the tool
  or in a Transform, not there. (#53)
- `Steer` and `FollowUp` document that a subscriber steering in
  reaction to an event its own item produces feeds the run forever, and
  where to steer from instead. (#54)
- `RunStart` carries `Source`, input or resume, and the `Trigger` a
  caller attached to the context with `ContextWithTrigger`; the loop
  learns nothing from it. (#31)
- `ToolStart` carries the `ToolDecision` a hook returned for the call,
  or the caller's arguments for an approval, and `ToolDecision.By`
  names who decided, for the record. (#44)
- `ModelBlocked` is emitted when `BeforeModelCall` refuses a request,
  with the request as built and the hook's error, in place of the
  turn_start the call would have had. (#38)

## v0.0.5 - 2026-09-19

- **Fixed**: an abort delivered every event after it, the `tool_end` of
  the cut-off call included, through the cancelled context, so a
  session recorder's child session and link were lost and a subscriber
  error during the abort vanished into `ReasonAborted`. `Agent` now
  delivers every event with the cancellation lifted, as it did for
  `run_end` alone; a subscriber that fails for a reason of its own
  during an abort has its error wrapped with the context error on
  `RunEnd.Err`; a call cut off during preflight gets its `tool_end`
  like one cut off while running; the low-level `Run` no longer drops
  events at random once its context is cancelled; and `tools/agent`
  calls its observer with the cancellation lifted too. (#23)
- `tools/agent` + `session`: a child run is recorded as a full session
  written live. `agent.WithObserver(rec.Observe)` creates the child's
  session on its `run_start`, with `parent_session` naming the session
  of the run that called the tool, writes its configuration, items,
  responses and folds as they happen, and the parent's `tool_end`
  writes the link. A child of a child is linked from the child's
  session through the same observer. The loop attaches its run ID to
  the context of everything a run calls, read with
  `agentturn.RunIDFromContext`, and `agent.ConfigFromContext` gives the
  observer the child's configuration. A child whose run was not
  observed is still written from `ChildInfo.Items`, as before. (#24)
- **Breaking**: `Agent.Resume` takes `Answer` values, built with
  `Output`, `Approve` or `ApproveWith`, so an approved deferred call
  runs inside the loop: `BeforeToolCall` is skipped, the tool events
  fire with turn 0, `Sequential` and `MaxParallelTools` apply,
  `AfterToolCall` runs, and the outputs are appended before the model
  is called. `Resume(ctx, agentturn.Output(out))` is the old call. (#25)
- `Agent.Prompt` accepts a `function_call_output` for each pending call
  ahead of the message, appending them through the event stream, so a
  front whose user has moved on after an abort answers the cut-off
  calls in the same model call as the next prompt. A leading output for
  a call that is not pending is `ErrNotPending`. (#26)
- `compact.WithOnFold` reports every fold, applied or failed, with the
  index at which the transcript was split, the output, the summary
  item, the token estimate and the usage; a reporter's error fails the
  turn. `session.Recorder.Fold` is the reporter: it writes the
  compaction entry naming the entry of the first kept item, or a custom
  entry in `agentturn:compaction_failed` for a fold that failed or was
  aborted, so the record shows the attempt. `session.Resume` seeds the
  item alignment from the context at the leaf. (#27)
- `Config.ToolProvider` documents that it is read once per turn, before
  the model call, that a snapshot provider offers a change still in
  flight one turn late, and how to wait for it with a bound. (#28)
- `session`: a tool list change is recorded as `tools_added` and
  `tools_removed` rather than a full replace, unless the delta would
  not replay the request's tool order or would be larger than the
  replacement. (#29)
- Depends on `agenttool` v0.0.4 and `agentsession` v0.0.4.

## v0.0.4 - 2026-09-19

- **Fixed**: an abort or a failure during a tool batch left a
  `function_call` without an output in the transcript, so `Continue`
  refused it while `Prompt` sent it. `RunEnd.Pending` now lists every
  call of the run without an output, the deferred ones and the cut-off
  ones alike, and `Agent` treats them the same: `Prompt` and
  `Continue` return `ErrInputRequired` until `Resume` has answered
  them. `WithTranscript` derives the pending calls from the seeded
  transcript, so a session aborted mid-batch resumes through the same
  path. (#1)
- **Breaking**: the loop no longer stamps `agentturn_run_id` and
  `agentturn_turn` into request metadata. The IDs are on every event,
  and the keys made the settings differ on every turn, so a `session`
  recorder wrote a config delta before every response. A session now
  holds one config entry until the configuration actually changes.
  (#2)
- `session`: a model call that fails before any stream event, or a
  run aborted mid-stream, is recorded as a response entry with status
  `failed`, the error and the request hash, so the record shows the
  call was made. The in-flight hash is cleared on every `run_end`, so
  a recorder reused for a later run cannot attribute that run's first
  response to the failed call. (#4)
- `session.Resume` reopens a session and starts the recorder from the
  settings at its leaf, so a resumed session gets a delta or nothing
  rather than a full copy of the instructions and every tool schema.
  (#3)
- `session.Start` names child sessions after the header's harness
  unless `WithHarness` says otherwise, and `Recorder.Store` returns the
  store so a caller need not hold three values for one session. (#5)
- **Fixed**: `front/responses` single-turn mode built its request by
  hand and dropped every `Config.Request` member, so an agent with
  `include: reasoning.encrypted_content` kept its reasoning in full-run
  mode and lost it when the caller passed tools. Both modes now start
  from `Config.BaseRequest` and run `BeforeModelCall`. The new
  `Config.ResolveTools` is the provider fallback the loop uses, for
  fronts that build their own request. (#8)
- **Fixed**: `front/a2a` reported a failed event write as a cancelled
  task. The write error is now returned to the SDK, which fails the
  task, as the `AgentExecutor` contract requires. `Execute` is split
  into the relay, the persist step and the final status; the zero
  `Executor` is usable. (#9)
- **Breaking**: `front/a2a.MetaPendingCalls` carries the pending call
  IDs as a JSON array of strings (a `[]any` in process, the only form
  the SDK stores) instead of an in-process `int` count. `AgentCard`
  takes a context and a version, and advertises the tools of a
  `ToolProvider` as skills. (#10)
- **Breaking**: `Agent.Prompt`, `Continue` and `Resume` return the
  `*RunEnd` beside the error, so a caller can tell done from stopped
  from paused without a second call. The error is set only when the
  run could not start or ended with `ReasonError`; an abort comes back
  as a `RunEnd` with `ReasonAborted` and the context error on it, and
  `ErrAborted` is gone. `Resume` with nothing pending returns
  `ErrNotPending`, `Steer` and `FollowUp` take any number of items,
  and the zero `Agent` is idle for `WaitForIdle`. (#11)
- **Breaking**: `Run` and `Continue` yield `iter.Seq[Event]`. The
  `RunEnd` is the single terminal: always the last event, with the
  failure on `Err` when `Reason` is `ReasonError`. A run refused before
  it starts is one `RunEnd` with `ReasonError` and no other event. The
  loop runs ahead of the consumer by up to `EventBuffer` events.
  `CanContinue` is exported. (#12)
- **Breaking**: `ToolDecision` has an `Action` of `Allow`, `Block` or
  `Defer` instead of two booleans that could both be set. `Terminate`
  and `Args` are unchanged. (#13)
- **Breaking**: names aligned across sibling packages: `tools/agent`
  constructs with `New` like every other package; `tools/a2a.Details`
  is `TaskInfo`, the counterpart of `ChildInfo`; both packages'
  `InputRequiredError` match `agentturn.ErrInputRequired` under
  `errors.Is`; the execution modes are `ExecParallel` and
  `ExecSequential` so `Sequential` no longer collides with
  `agenttool.Sequential`; `front/a2a.Text` is unexported; `Filter`
  returns `Transcript` like `Transform`, and `doc.go` states the rule
  for `Transcript` versus `openresponses.Items`. (#14)
- **Breaking**: the loop attaches its working transcript to the context
  of every hook and tool call, and `agentturn.TranscriptFromContext`
  reads it. `tools/agent.WithTranscript` uses it, so a host no longer
  has to remember `WithParentTranscript`, which is gone with
  `ParentTranscript`. `WithArgs`, `WithStrictArgs` and `New` document
  when they panic; `WithStrictArgs` reflects the schema once; `Execute`
  states that `ChildInfo` rides on every error path. (#15)
- `Agent.SetConfig` and `Agent.SetTranscript` change a live agent
  between runs, refusing with `ErrRunning` during one. `SetTranscript`
  derives the pending calls from the new transcript, so a branch switch
  pairs with `agentsession.Session.Branch` on the store side. (#20)
- README: the first-contact example handles the `RunEnd` and
  cancellation, a print front keyed on call ID, and the
  `input_required` round trip through `Defer` and `Resume`. (#6, #19)
- `compact.NewLocal` folds the transcript through an ordinary model
  call for servers without a compaction endpoint: the older items and
  a summary prompt go to the model, the summary comes back as a user
  message in front of the kept tail, a later fold starts from the
  previous summary, and the prefix cache and `Last` work as for `New`.
  `WithSummaryPrompt` and `WithSummaryItem` adjust it. **Breaking**:
  `Transform.Last` returns an `openresponses.Item`, and `WithFilter`
  takes a `Transcript` to `Transcript` function. The transform no
  longer holds its lock across the model call, and an unhashable
  prefix is no longer remembered as matching everything. (#21)
- Loop readability: the tool batch is `preflightAll`, `execute` and
  `collect`, the stream loop body is `streamEvent`, the per-call state
  is `callState`, and every error the package produces begins with
  `agentturn:`. `Agent` delivers `run_end` with a context that is not
  cancelled, even after `Abort`, so a recorder can write on it. The
  doc no longer claims a panic in a hook produces a `RunEnd`;
  `Config.Reasoning`, `Config.Text` and `TurnInfo.Transcript` are
  documented. (#16)
- `session`: `mu` documents what it guards, the RFC 8785 canonical
  form is `canonicalJSON` and distinct from `Canonical`, the number
  formatter is tested against the RFC 8785 Appendix B values and
  fuzzed for round-tripping, member names are UTF-16 encoded once per
  object, and the dead response counter is gone. (#17)
- A2A: `%w` chains are kept through `ErrInvalidParams`, the duplicated
  part conversions say which counterpart to change with them,
  `answeredCalls` backs both `unanswered` and `stripUnanswered`, an
  artifact replace no longer aliases the SDK's parts slice, progress
  text grows chunk by chunk instead of re-joining every artifact, data
  part errors say what failed to encode, and the `tools/a2a` argument
  schema is reflected once at init. **Breaking**: `front/a2a`'s
  `NewMemoryStore` and `MemoryStore.Len` are removed; the zero
  `MemoryStore` is ready to use. (#18)
- `Config.Retry` retries a model call that failed before delivering
  anything, inside the turn: `MaxAttempts`, `Backoff` and `Retryable`,
  with defaults that retry 408, 409, 429, 5xx, truncated streams and
  transport failures, honour `Retry-After`, and double from 500ms to a
  30s cap. A `model_retry` event reports each retry; `turn_start` and
  `response_end` are delivered once per turn. An attempt that already
  delivered an item is final, and `Abort` cuts a delay short. The
  plan's non-goal on retries is amended. (#22)
- Depends on `agenttool` v0.0.3 and `agentsession` v0.0.3. A tool
  that panics now ends its call with an `agenttool.PanicError`: the
  model sees one line as the error output and `ToolEnd.Err` carries
  the stack. The A2A front builds its caller-tool stubs with
  `agenttool.NewFunc`, and the session recorder writes config extras
  through `ConfigEntry.SetExtra` and `ClearExtra`.

## v0.0.2 - 2026-09-19

- One version per repository. Every nested module's `go.mod` requires
  the released root, and `front/a2a` for `tools/a2a`, next to a
  `replace` that builds against the tree, so `go get` works for
  consumers and the checkout needs no workspace. `make release
  VERSION=` sets the requirements, dates the changelog, and tags the
  root and every nested module at one commit; the release workflow
  publishes nested tags too.

## v0.0.1 - 2026-09-19

First release. The root module is the loop, `front/responses`,
`compact` and `tools/agent`. The nested modules `front/a2a`,
`tools/a2a` and `session` are not tagged separately yet: they build
against the root through a local `replace`, so a consumer needs the
repository checked out beside their own until a later release tags
them.

- `make check` now includes `tidy-check`, which fails when `go mod tidy`
  would change any module's `go.mod` or `go.sum`; CI uses the same target.
- **Breaking**: the tool contract moved to its own module,
  `github.com/ChristopherDavenport/agenttool`, together with the MCP
  adapters: `agentturn/tool` is now `agenttool`, `front/mcp` is
  `agenttool/mcpserver` and `tools/mcp` is `agenttool/mcpclient`.
  `Config.Tools` is `[]agenttool.Tool`. The self-description helper
  `ServerFor` did not move; build the server with
  `mcpserver.NewServer(cfg.Name, version, cfg.Tools...)`. `make interop`
  moved with the adapters.

- `Config.Request` is the base of every request the loop sends, so
  `tool_choice`, `parallel_tool_calls`, `max_output_tokens`,
  `temperature`, `truncation`, `include`, `safety_identifier`,
  `prompt_cache_key` and the rest reach the model; the loop owns input,
  tools, store, stream and previous_response_id. `Config.BeforeModelCall`
  sees the built request before it is sent. `Config.BaseRequest` exposes
  the starting point, which the session recorder uses for the initial
  config entry.
- `front/a2a` builds its input-required boundary on `ToolDecision.Defer`
  and `RunEnd.Pending` instead of stub tools and a stop hook. In a
  mixed batch the agent's own tools run and only the caller's calls are
  handed back. A follow-up that does not answer exactly the pending
  calls leaves the task input-required with the calls repeated and the
  rule stated, rather than failing it.
- `front/responses` expresses a deferred run the way Open Responses can:
  the response completes with the pending function_call items last in
  its output, and the caller sends the outputs back with the
  conversation. `tools/agent` returns an `*agent.InputRequiredError`
  when the child deferred calls, with the pending calls on `ChildInfo`
  so a host can continue the child.
- `tool.New` validates arguments against the reflected schema before
  decoding: missing required properties, wrong types, values outside an
  enum, and unexpected properties under a strict schema are returned as
  a `*tool.ValidationError` the model can retry on. `tool.Reflect`
  returns the schema tree and `Schema.Validate` / `ValidateJSON` check a
  value against it; `WithoutValidation` opts out.
- Pause and resume: `ToolDecision.Defer` hands a call to the caller. The
  other calls of the batch run, no output is appended for the deferred
  one, `tool_end` reports `Deferred`, and the run ends with
  `ReasonInputRequired` and `RunEnd.Pending`. `Agent.Resume` appends the
  outputs and continues; `Prompt` and `Continue` return
  `ErrInputRequired` while calls are pending. With the low-level loop,
  append the outputs and call `Continue`.

- `tool`: the tool contract (`Tool`, `Call`, `Result`, `Sequential`,
  `Strict`), `tool.New` for typed tools with a standard-library JSON
  Schema generator and strict mode, `Func` for untyped tools, `Set`,
  and `Executor` for parallel and sequential batches with progress.
- Root package: `Run` and `Continue` over any `openresponses.Streamer`,
  the event stream (`run_start` through `run_end`), request
  construction with `store: false` and inlined history, `Filter` and
  `Transform`, and the `BeforeToolCall`, `AfterToolCall` and
  `ShouldStopAfterTurn` hooks with block, rewrite, override and
  terminate semantics.
- `Agent`: queues (`Steer`, `FollowUp`), subscribers with barrier
  delivery, `Abort`, `WaitForIdle` and `State`.
- `front/responses`: the loop as an `openresponses.Adapter`. A request
  with function tools runs one turn and hands the calls back; a request
  without runs the agent to completion. `WithToolItems` includes the
  executed calls in the output; `Compact` delegates to the model.
- `compact`: the reference `Transform`. Over a token budget it calls the
  model's `Compact`, splices the compaction in front of the recent
  tail, and caches by prefix so repeated turns cost nothing.
- `tools/agent`: an agent as a tool. A child run on a fresh or seeded
  transcript, progress through `Call.OnUpdate`, `ChildInfo` in
  `Result.Details`, abort through the context, unbounded nesting.
- `tools/mcp` and `front/mcp` (nested modules on
  `modelcontextprotocol/go-sdk` v1.8.0): remote MCP tools as `Tool`
  values with prefixing, content and error mapping, progress and
  list-changed refresh; and Go tools served over MCP with the inverse
  mapping.
- `front/a2a` and `tools/a2a` (nested modules on `a2a-go` v0.3.15): the
  A2A executor with a conversation store keyed by context ID, coalesced
  artifact chunks, caller-owned tools through input-required and a
  cancel registry; and a remote A2A agent as a `Tool`.
- `front/mcp` validates call arguments against the tool's schema before
  running it, as the reference servers do, so a missing required
  property or a wrong type is refused with `isError`. Schemas in drafts
  the validator does not support are served without validation.
- `session` (nested module on `agentsession` v0.0.1): a `Recorder`
  that subscribes an `Agent` to a store. Items are appended on
  `item_end`, the response entry with its request hash on
  `response_end`, config entries as the settings change, app-only items
  as custom entries, and a tools/agent child run as a linked subsession.
  The module carries its own request hash, tested against
  agentsession's golden vectors.
- New `response_end` event: the folded response with usage, delivered
  after its items and before any tool of the turn runs. `item_start`,
  `item_update` and `item_end` carry the response ID of a streamed item.
- `make interop` runs the MCP adapters against the upstream reference
  server and the MCP Inspector over stdio; `front/mcp/examples/stdio` is
  the server it drives.
- `Makefile` and CI mirror `openresponses`: `make check` runs gofmt,
  vet, the dependency boundary, staticcheck, govulncheck and race tests
  across every module.

