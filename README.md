# agentturn

A composable agent loop in Go over
[Open Responses](https://www.openresponses.org): one loop, one transcript
type, one tool contract, hooks and queues. Everything else is a front
that feeds prompts in and consumes events out, or a subscriber.

- The transcript is `openresponses.Items`. What a session stores, what
  the model receives and what a front renders are the same bytes. An
  item a harness adds for the model and not for the user, an interrupt
  report or an advisory, is wrapped in `agentturn.Hidden` where it is
  appended: the model still reads it, and its item events and its
  session entry say a renderer should not show it. Text the person did
  not write, an instruction file, a template or an MCP server's prompt,
  is marked with `agentturn.WithProvenance`, so the record says where
  it came from and whether it is trusted rather than reading it as the
  person's words.
- The model is any `openresponses.Streamer`: a remote server through
  `Client.AsAdapter`, a local adapter, or another agent served by
  `front/responses`.
- The tool contract is its own library,
  [agenttool](https://github.com/ChristopherDavenport/agenttool), so a
  tool is written once and runs under any loop. The root module depends
  on `openresponses`, `agenttool` and the standard library; adapters
  with heavier dependencies are nested modules.

## Install

```sh
go get github.com/ChristopherDavenport/agentturn
```

Go 1.26 or later.

## A tool, a loop, an agent

```go
type ReadFileArgs struct {
	Path     string `json:"path" desc:"Absolute path to read"`
	MaxBytes int    `json:"max_bytes,omitempty" desc:"Stop after this many bytes"`
}

var ReadFile = agenttool.New("read_file", "Read a file from disk",
	func(ctx context.Context, a ReadFileArgs) (string, error) {
		b, err := os.ReadFile(a.Path)
		return string(b), err
	})

cfg := agentturn.Config{
	Name:         "reader",
	Description:  "Answers questions about files on disk.",
	Model:        openresponses.NewClient(baseURL, openresponses.WithAPIKey(key)).AsAdapter(),
	ModelName:    "gpt-5",
	Instructions: "Be brief.",
	Tools:        []agenttool.Tool{ReadFile},
}

// Low-level: an iterator of events. The loop runs ahead of the consumer
// and the run_end is always the last event.
for ev := range agentturn.Run(ctx, nil, openresponses.Items{openresponses.UserText("What is in go.mod?")}, cfg) {
	switch e := ev.(type) {
	case *agentturn.ItemUpdate:
		if d, ok := e.Stream.(*openresponses.OutputTextDeltaEvent); ok {
			fmt.Print(d.Delta)
		}
	case *agentturn.RunEnd:
		// e.Reason is done, stopped, input_required, aborted or error;
		// a cancelled ctx ends the run with aborted and context.Canceled
		// on e.Err rather than panicking or hanging.
		if e.Err != nil {
			log.Fatal(e.Err)
		}
	}
}

// Stateful: queues, subscribers with barriers, abort, idle.
a := agentturn.New(cfg)
a.Subscribe(func(ctx context.Context, ev agentturn.Event) error {
	// every event is a barrier: the loop waits for this to return
	return nil
})
end, err := a.Prompt(ctx, openresponses.UserText("What is in go.mod?"))
```

`Prompt` returns the `RunEnd`; the error is set only when the run could
not start or ended with `error`. A print front correlates `tool_end`,
which arrives in completion order, with `tool_start` by call ID rather
than by position:

```go
started := map[string]string{}
a.Subscribe(func(_ context.Context, ev agentturn.Event) error {
	switch e := ev.(type) {
	case *agentturn.ToolStart:
		started[e.CallID] = e.Name + " " + string(e.Args)
		fmt.Println("▶", started[e.CallID])
	case *agentturn.ToolEnd:
		fmt.Printf("  [%s] %s\n", started[e.CallID], e.Result.Output.Text)
	}
	return nil
})
```

A run is one `Prompt` or `Continue` until the agent goes idle; a turn is
one model call plus the tool executions it requested. The events of a
run, in order:

| event | carries |
|---|---|
| `run_start` | run ID |
| `turn_start` | the exact `openresponses.Request` sent |
| `model_retry` | a transient model failure about to be retried under `Config.Retry`: attempt, error, delay |
| `item_start`, `item_update`, `item_end` | an item entering the transcript; `item_update` wraps the wire `StreamEvent` verbatim |
| `response_end` | the folded `Response` with usage, before any tool of the turn runs |
| `tool_start`, `tool_dispatch`, `tool_update`, `tool_end` | one tool call from preflight to result: `tool_start` when it is decided, in the model's order; `tool_dispatch` when it is handed to its tool; `tool_end` in completion order |
| `turn_end` | the folded `Response` with usage, and the tool results |
| `run_end` | the items added this run and the reason: done, stopped, input_required, aborted, error |
| `question`, `question_closed` | a question a running call asks, through `Agent.QuestionElicitor`, and its close with the answer `Agent.Reply` gave, or none when the call gave up |
| `notes_held` | the notes waiting on the pending calls' outputs, the whole set, each time it changes, emptied included |

`queued` belongs to no run. `Steer` and `FollowUp` accept an item and
return; the goroutine that owns delivery reports it at its next event,
before anything that item produces, so a host writing what it accepted
tells an item it was handed from one a run made. A run in flight
reports it at once, as does an agent that waits idle on a pending call,
so a task's result that arrives during an approval is recorded then. An
idle agent with nothing pending reports it at the start of the next run.
The report follows the accept, so a gateway that must not lose an input
writes it before it accepts it.

A question a call asks while it runs, a tool's own or a nested call its
hook deferred, is an event too once the host installs
`a.QuestionElicitor()` as `Config.ToolElicitor`: subscribers get a
`question`, any of them answers with `a.Reply(ctx, id, answer)`, naming
itself with `agentturn.ContextWithAnswerer` for the `question_closed`
to say who answered, and a
subscriber that attaches while one waits is sent it first. Those
methods, with `Prompt`, `Resume`, `Queue`, `Abort`, `State` and
`Subscribe`, are `agentturn.Control`, the contract a client drives an
agent through, which `*Agent` implements in process. `Deliver` is the
optional `agentturn.Deliverer` beside it, which front/control serves,
since a remote party cannot tell whether a run will still take a steer.

## Tools

Tools come from `agenttool`: `agenttool.New[Args, Out]` turns a typed
function into a tool, reflecting and validating the schema from the
argument struct, and `agenttool.Executor` runs a batch. The loop only
knows the `agenttool.Tool` interface; see that repository for the
contract, the schema generator and the MCP adapters.

A batch of calls runs in parallel, bounded, unless the config or a tool
asks for sequential execution. `Config.BeforeToolCall` is the policy
seam: block, rewrite arguments, terminate the run, or defer the call to
the caller. A deferred call ends the run with `input_required` and the
pending calls listed; `Agent.Resume` takes an answer per call and
continues, which is how a front asks a human before a tool runs. An
answer is an output the front produced, usually a refusal, or an
approval, which runs the call inside the loop with its tool events,
hooks and execution mode:

```go
cfg.BeforeToolCall = func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
	if info.Call.Name == "delete_file" {
		return &agentturn.ToolDecision{Action: agentturn.Defer}, nil
	}
	return nil, nil
}
end, err := a.Prompt(ctx, openresponses.UserText("Clean up the build directory."))
if err == nil && end.Reason == agentturn.ReasonInputRequired {
	// ask the human about end.Pending, then answer every call
	var answers []agentturn.Answer
	for _, call := range end.Pending {
		if approved(call) {
			answers = append(answers, agentturn.Approve(call.CallID).WithBy(agentsession.ByHuman))
		} else {
			answers = append(answers, agentturn.Output(openresponses.NewFunctionCallOutput(call.CallID, "denied by the user")).WithBy(agentsession.ByHuman))
		}
	}
	end, err = a.Resume(ctx, answers...)
}
```

`Answer.WithBy` says who decided, in the session format's terms
(`human`, `policy`, `agent`), and `WithNote` what they said; a recorder
writes both on the decision. There is no default, since a policy engine
answers through `Resume` as often as a person does, so an answer that
names nobody is recorded as an anonymous decision.

The rules may change while a call waits. `Config.BeforeRelease`, when
set, reads the answers to waiting calls before anything runs and returns
the ones to go on with, so a call that may no longer run is answered
with a refusal the model reads, approved or not. `Resume` calls it, and
so does `Ask` after an accept, which covers a front's approvals
(`front/a2a`) and a sub-agent's question. A policy engine that decides
waiting calls again, as agentpolicy's `Engine.Release` does, goes there.
Without it an approved call runs as it was decided.

The same path repairs a run that was aborted mid-batch: the cut-off
calls are on `end.Pending`, and an agent built with
`agentturn.WithTranscript` from a stored session marks them pending
again. A call that was handed to its tool may have run, and one in a
transcript the agent was seeded with may have too, so `Resume`
approves either only as agenttool's replay rule allows, with the
idempotency key and the arguments of the dispatch it repeats, and
refuses otherwise with `ErrAmbiguousCall`. `agentturn.OutcomeUnknown`
is the answer for such a call, which a recorder writes as an `answer`
decision with the answer's `By` and `Reason` before the output, and
`Answer.WithRunAgain` the only way past the rule, for a host that
accepts the risk. A tool without `WithReplay` reads as unknown, so an
approval of it after a cut is refused. After a restart,
`session.AgentOptions` seeds the agent with the context and with what
the record says of each pending call, so a call that never started is
approved without the rule and put to `BeforeToolCall`, since nothing
decided it, a call held after its dispatch is held to the rule when
approved, and a call answered or refused before the crash wrote its
output takes that output alone; `session.ReplayAnswers` applies the
rule to the calls nobody holds, and is read against an agent seeded
this way:

```go
rec, s, _ := session.Resume(ctx, store, id)
// ReadOptions reads a fork's origin and a sidecar session's blobs.
opts, _ := session.AgentOptions(s, rec.ReadOptions()...)
a := agentturn.New(cfg, opts...)
defer rec.Attach(a)()
// The tools the resume will run: cfg.ResolveTools asks a ToolProvider.
answers, _ := session.ReplayAnswers(ctx, s, cfg.ResolveTools(ctx), rec.ReadOptions()...) // plus the held calls' answers
end, err := a.Resume(ctx, answers...)
```

A task's end is recorded as the call's late output, an item entry
beside the call's interim output, and what an adapter sent in its place
as a `presentation` entry (format 0.26). The recorder writes the
presentations a response reports, and `rec.PresentRequest`, set as
`cfg.PresentRequest`, hands the ones in force back with each request, so
an item presented once is sent the same way on every later request,
after a restart too:

```go
cfg.ToolRecorder, cfg.RedeliverLate, cfg.PresentRequest = rec.RecordFunc(), rec.Redeliver, rec.PresentRequest
```

The ended record of a task whose tool resumes tasks is written once its
late output is on the record. A process that dies before that leaves the
task open, to be found again and its result delivered; one that dies
between the two leaves the output held, and `session.Resume` writes the
ended record. So the result arrives once.

A task no resume could ask after, the agent's own among them, has its
ended record first, and a process that dies in between never writes the
output. `session.Resume` tells the model of such a task once, with a late
output saying that it ended and that its result did not reach the
conversation; it starts no run.

A live agent moved to another branch of the session keeps what it
knew of a call pending in both, and learns the rest from the record:

```go
_ = rec.Rebase(s, entryID)
cx, _ := s.Context()
_ = a.SetTranscript(cx.Items)
pending, _ := session.Pending(s)
_ = a.SetPending(pending)
owed, _ := session.OwedNotes(s) // notes owed after outputs already on the branch
_ = a.SetNotes(owed)
```

A front whose user has moved on answers them on the way to the
next message instead: a `Prompt` that opens with an output for each
pending call is accepted, and the model sees the outputs and the
message in one call. `AfterToolCall` overrides results;
`ShouldStopAfterTurn` ends a run early.

A tool whose own work is to call other tools, a code-execution kernel
with a loopback bridge, uses `agentturn.Invoke` rather than holding a
tool set of its own, so the nested call goes through `BeforeToolCall`,
raises `tool_start` and `tool_end` with `Parent` naming the call that
made it, and reaches the recorder:

```go
var Eval = agenttool.New("eval", "Run code that may call the agent's tools",
	func(ctx context.Context, a EvalArgs) (string, error) {
		res, err := agentturn.Invoke(ctx, "read", json.RawMessage(`{"path":"go.mod"}`))
		...
	})
```

A nested call appends nothing to the transcript: it is the work of the
call that made it. A hook that defers one refuses it instead, since
there is nobody to ask while a tool is running.

Every other request member comes from `Config.Request`, the base the
loop builds each turn's request on: `tool_choice`, `max_output_tokens`,
`include: reasoning.encrypted_content` for reasoning models, and so on.
`BeforeModelCall` sees the finished request before it is sent.

Every hook is one field, so two layers that want the same one silently
lose an assignment to each other: a memory that re-renders its block
into the instructions and a guard that inspects the request both want
`BeforeModelCall`. The chain helpers join them in one place, with the
order where a reader can see it, since a hook that edits the request
belongs before one that inspects it:

```go
cfg.BeforeModelCall = agentturn.ChainBeforeModelCall(
	memory.BeforeModelCall(), // edits the request
	guard.BeforeModelCall(),  // inspects what will be sent
)
cfg.ShouldStopAfterTurn = agentturn.ChainShouldStopAfterTurn(
	guard.ShouldStopAfterTurn(),
	budget.ShouldStopAfterTurn(),
)
```

`ChainBeforeTurn` concatenates what each layer returns,
`ChainBeforeToolCall` folds the decisions deny over ask over allow,
`ChainOutputGuard` hands each guard's replacement to the next, and
`ChainAfterToolCall` hands each hook's override of a call's result to
the next.

`Config.Retry` retries a model call that failed before the model began
its answer: a 429 or 5xx, a dropped stream, a refused connection. The
retry happens inside the turn, honours `Retry-After`, reports itself
as a `model_retry` event, and is cut short by `Abort`. An attempt
commits when a message or a function call opens, and is never retried
after that, since the transcript may hold part of the answer. An item
the model completed before that point, a reasoning summary, streams to
subscribers but waits: it is appended when the attempt commits and
dropped when the attempt fails, so a 503 between the thinking and the
first token is retried and leaves no orphan behind.

```go
cfg.Retry = agentturn.Retry{MaxAttempts: 4}
```

`Retry.Revise` may change the request the next attempt sends, which is
how a fallback chain lives in the loop rather than under it: the
switch is on the `model_retry` event and a recorder writes it as a
config delta, so the path names the model that answered, and the
response entry says in `attempts` how many calls the turn took.

```go
cfg.Retry = agentturn.Retry{MaxAttempts: 4, Revise: func(attempt int, req *openresponses.Request, err error) *openresponses.Request {
	req.Model = fallback[min(attempt, len(fallback)-1)]
	return nil
}}
```

## Composition

The loop never learns a sub-agent concept. It knows a `Model` and a list
of `Tool`, and every composition is one of those two things. A protocol
earns a place only with a serve side and a consume side:

| protocol | serve | consume |
|---|---|---|
| Open Responses | `front/responses` | `openresponses.Client.AsAdapter` |
| MCP | `agenttool/mcpserver` | `agenttool/mcpclient` |
| A2A | `front/a2a` | `tools/a2a` |
| in-process | `Agent` | `tools/agent` |
| control | `front/control.Handler` | `front/control.Dial` |

The MCP row lives in `agenttool` because MCP is about tools, not about
the loop: `mcpserver` serves any `agenttool.Tool`, and `mcpclient`
produces them. An agent stands in four places inside another system:

- **As a model.** `front/responses` makes a loop an
  `openresponses.Adapter`; `openresponses.NewHandler` serves it; another
  loop points its `Model` at it through `Client.AsAdapter`.
- **As a tool.** `tools/agent` wraps a `Config` as a `Tool`: a child run
  on a fresh transcript, progress through `Call.OnUpdate`, the final
  text as the output and a `ChildInfo` in `Result.Details`. The child
  runs as an `Agent`, and `WithSpawn` hands it to the host before the
  run, so a hub can steer it, abort it without cutting its siblings, or
  prompt it again once the tool has returned; `WithRunContext` gives
  the child run a context of the host's making.
- **As a peer.** `front/a2a` exposes a loop to A2A callers; `tools/a2a`
  wraps a remote A2A agent as a `Tool`. A remote agent's question is that
  tool's result: the caller's next call of the same conversation is the
  reply, on the same A2A task, until the wait expires or the tool is
  closed. To start something new meanwhile, name another conversation
  (`WithConversations`); a tool without labels has one, so its caller
  replies before it asks anything else. `WithInputRequired` answers the
  question inside the call instead. A stream that drops does not end the
  task: it is read with `tasks/get` until it ends, and where the harness
  takes tasks the call hands it back. A task followed
  in the background reports the agent's further answers as `agent.artifact`
  events, whether or not the agent is a `front/a2a` one, and what a
  `front/a2a` agent's tool says with `Tell` while it works arrives at once
  as an `agent.message` event. A program
  sends files with a call's message through `ContextWithFiles`, and
  `front/a2a` reads a UTF-8 text file as text under its name, an image as
  an image, and any other file as a file.
- **As itself, under new settings.** `Agent.SetConfig` replaces the
  configuration and keeps the transcript, so the next `Continue` runs
  the same conversation under another agent's instructions, tools and
  model. A terminating tool result is the usual trigger, the loop
  stopping with `StopTerminate` or `StopPartialTerminate` and the
  destination travelling in `Result.Details`, where the model cannot
  see it; `front/responses.Handoffs` reads the transfers a transcript
  took. The `handoff` package is that switch loop: `handoff.New` adds a
  `transfer_to_<agent>` tool per handoff, `Team.Run` follows the
  transfers, applies each handoff's filter, switches and continues the
  receiver under a `handoff` trigger naming the sender, bounded by
  `MaxHandoffs`, and `Team.Route` serves the same team over either
  front's `WithTransfers`. A session recorder writes the switch as a
  config delta. A one-shot trim of what the receiver sees belongs in
  `Agent.SetTranscript` between runs, not in `Config.Transform`, which
  runs on every call, and must leave a transcript the loop can
  continue: a trim that leaves a model output last, a transfer's
  preamble once its call is gone, continues with a developer message
  naming the transfer, the sender and the receiver as the receiver's
  prompt, `responses.HandoffNote`, as `Team.Run` does, so the recorder
  writes it once. The
  recorder describes such a trim with the format's `omit`, so the
  responses after it keep their hash. The loop leaves another model's
  reasoning items out of each request on its own, so a change of model
  needs no trim.

The control row is not a composition: it is the human plane, a person
at a client or a controller that answers by rule, driving an agent from
another process. `front/control` serves any `agentturn.Control` over
HTTP, JSON requests for its methods and a server-sent event stream of
the agent's events, unnarrowed, questions included; `Dial` returns a
client that is itself a `Control`. Every request is authenticated, and
answering what a policy asked about needs a scope of its own. The
package ships no authentication: it names the scope each method needs,
the program's `Authenticator` says who a request is from, and the
client sends what the `http.Client` it is given adds. `front/a2a` is the
same: the program authenticates, and states the scheme its card
declares.

An agent with `Config.Tasks` gives its model the tools over what runs on after
a call with `tools/tasks`: `tasks.Tools(func(context.Context) []tasks.Task {
return tasks.Of(agent) })`.

`Config.Name` and `Config.Description` are the single source for how an
agent presents itself in every one of these.

## Modules

| path | module | depends on |
|---|---|---|
| `.` (`agentturn`), `front/responses`, `front/control`, `compact`, `tools/agent`, `tools/tasks` | root | `openresponses`, `agenttool` |
| `front/a2a` | nested | `github.com/a2aproject/a2a-go` |
| `tools/a2a` | nested, Go 1.26 | `github.com/a2aproject/a2a-go` |
| `session` | nested | `github.com/ChristopherDavenport/agentsession`, and `front/a2a` for `session/a2arecord` |

Every module shares the root's version and is tagged at the same
commit, the nested ones with their directory as the prefix
(`front/a2a/v0.0.2`); each is fetched with `go get` like any module.

`compact` is the reference `Transform`: when the transcript exceeds a
token budget it folds the older part and splices the result in front
of the recent tail, caching it by prefix so repeated turns cost
nothing. `New` folds through the model's `Compact` endpoint;
`NewLocal` asks an ordinary model call for a summary and splices it in
as a message, for the servers that do not implement compaction.

```go
c := compact.New(model, compact.WithBudget(60_000))
cfg.Transform = c.Transform

l := compact.NewLocal(model, compact.WithBudget(60_000), compact.WithModel("gpt-5-mini"))
cfg.Transform = l.Transform
```

`WithRequest(fn)` edits the summary request `NewLocal` sends, so it
can carry the reasoning setting the agent's own requests do, and
`WithCompactRequest(fn)` the request `New` sends;
`WithModelOfRequest()` asks the summary of the model, and under the
reasoning, of the request being folded for, so a model switched
mid-session writes the next summary (`WithModel` wins over it).
`SetBudget(n)` changes the budget while the conversation goes on,
keeping what the transform remembers of earlier folds; a budget of 0
is none, and folds only on `FoldNext`, so a host can build the
transform before it knows the model's context window. Each fold
reports the budget and the model it was made with. A summary
that comes back with no text, cut short or no smaller than what it
folds is asked once more; a second such answer leaves the transcript
unfolded for that call, and the transform does not ask about the same
prefix again until it has grown.
`WithMinFold(tokens)` leaves a prefix smaller than `tokens` unfolded,
for a transcript over budget because of its recent tail; `NewLocal`
defaults it to twice an empty summary item, since a smaller prefix is
not worth a summary call. After a restart, `session.CompactOptions(s)`
seeds a transform with the last fold the record says it backed off
from, so a new process does not ask again for a summary that failed.

`WithOnFold` reports every fold, applied or failed, with the index at
which the transcript was split, so a recorder can write it. Each
`WithOnFold` adds a callback, called in order until one errs.
`WithPin(fn)` keeps the items `fn` reports through a fold: whatever
part of the folded prefix they were in, they follow the summary in the
request, so an injected reminder stays the reminder instead of
becoming a clause of a summary. The fold summarises them too, so
nothing is lost if the pin is later dropped. The compaction entry names
what was kept in its `pinned` member, which the context algorithm
places after the summary, so the calls after such a fold keep their
request hashes and a resumed session still carries the pinned items.

`session` subscribes an `Agent` to an `agentsession` store: items on
`item_end`, the `response` entry with its request hash on
`response_end`, config entries as settings change, tool list changes
as deltas, a compaction entry for every fold the compact transform
reports, and a session of its own for every child run it observes,
linked from the parent. Because every event is a barrier, a turn's
tool preflight waits for the assistant items to be durable.

```go
rec, s, err := session.Start(ctx, store, agentsession.Header{CWD: cwd})
defer rec.Attach(agent)()
specialist := agent.New(childCfg,
	agent.WithObserver(rec.Observe),
	agent.WithRunContext(rec.ChildContext))
c := compact.NewLocal(model, compact.WithOnFold(rec.Fold))
```

For an agent served over A2A from a `front/a2a` `FileStore`,
`session/a2arecord`'s `Recover`, called before serving, has a conversation
whose turn was cut with the program go on from what its session holds.

A child session inherits its parent's working directory, so a store
that buckets by directory files it with its parent, and `ChildContext`
puts the child's session ID on the context the child run is given, so a
layer inside the child that attributes its writes to a session names
the child's rather than the parent's (`session.SessionIDFromContext`).
A second run under one call continues the child's session at its leaf;
`agent.ContextWithRetry` says the other thing.

A child the host starts itself, not through a model's call, such as a
memory pass after a turn, is recorded the same way under a `spawn_id`:
`StartChild` writes the parent's link and returns the context to prompt
the child with, observed by `rec.Observe`, so verify, export and cost
reach its work. `StartChild` returns an error, and writes nothing,
for a spawn ID the session already carries
(`agentsession.ErrSpawnIDRepeated`) or one outside the format's form.
`ContinueChild` gives the context again for a spawn the parent links,
reserving the child's call IDs, and is where a new agent continuing
the child, after a resume or for each pass, takes its context from.

```go
ctx, err := rec.StartChild(ctx, agentsession.NewSpawnID())
if err != nil {
	return err
}
child := agentturn.New(cfg)
defer child.Subscribe(func(ctx context.Context, ev agentturn.Event) error {
	rec.Observe(ctx, ev)
	return nil
})()
_, err = child.Prompt(agent.ContextWithConfig(ctx, cfg), input)
```

A child that should start from the parent's conversation is forked
rather than seeded. `ForkChild` writes the link and creates the child's
session with an entry of the parent's path as its base, the leaf when
none is named, so the child's session opens with the parent's path to
there. The agent is seeded from the child's own session, and its
requests carry hashes that verify, which a child of `StartChild` handed
the parent's items does not get. `EntryBefore` gives the base that
leaves a call out, and `ForkChildBefore` forks there given the call's
ID. `OwnPath` is what the child itself wrote and `PrefixPath` what it
inherited.

A tool whose every call should be such a fork takes `agent.WithFork`
with `Recorder.ForkCall` as its hook. The child is anchored at
`EntryBeforeResponse` of the call, the entry before the response that
made it, so it opens with what the model had seen, holds nothing of
that response, and takes its task as a first prompt; parallel calls of
one response share a base. Its session is linked by the call, and each
attempt of a call is a session of its own
(`agentsession.SubsessionAttemptID`), while a call run again under its
dispatch's key goes on in the session it was in.

```go
fork := agent.New(cfg,
	agent.WithObserver(rec.Observe),
	agent.WithRunContext(rec.ChildContext),
	agent.WithRecord(rec.ChildRecord),
	agent.WithFork(rec.ForkCall))
```

```go
ctx, err := rec.ForkChild(ctx, agentsession.NewSpawnID(), at)
if err != nil {
	return err
}
cs, err := store.Open(ctx, session.SessionIDFromContext(ctx))
if err != nil {
	return err
}
opts, err := session.AgentOptions(cs, rec.ReadOptions()...)
if err != nil {
	return err
}
child := agentturn.New(cfg, opts...)
```

## Design

The contract is `docs/rfcs/0001-agent-loop.md`, the plan behind it
`docs/plans/agent-layer.md`. Invariants the tests hold:

- The transcript after a run is a valid Open Responses input: every
  `function_call` is answered before the next user message, or the run
  ended with the unanswered calls on `RunEnd.Pending`, whether a hook
  deferred them or an abort or failure cut them off. `Agent.Resume`
  answers them; `Prompt` and `Continue` refuse until it has.
- Exactly one `run_end` per run, nothing after it.
- `item_end` for an assistant item follows `output_item.done`; partial
  items never reach subscribers as `item_end`.
- Abort cancels the model stream and running tools through the context;
  the transcript keeps only completed items. Every event the abort
  leaves behind, the `tool_end` of each cut-off call and the
  `run_end`, still reaches subscribers, with a context whose
  cancellation is lifted. `Agent.AbortCause(err)` says why, and the
  loop reads `context.Cause`, so a rule that matched, an advisor and a
  user pressing Esc are three things `RunEnd.Err` and the record tell
  apart rather than three "context canceled".
- Events for one run are delivered from one goroutine, the events a
  nested call raises from a tool's goroutine serialised with them, so a
  subscriber is never entered from two goroutines at once. Nothing
  outside a run delivers: `Steer` and `FollowUp` queue an item and
  return, and their `queued` event is reported by the run at its next
  event, so steering from inside a subscriber is safe.

## License

MIT. See `LICENSE`.
