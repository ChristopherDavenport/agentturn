// Package responses serves an agent as an Open Responses server: the
// loop as an openresponses.Adapter. Behind openresponses.NewHandler it is
// an endpoint; behind openresponses.Client.AsAdapter on the other side
// it is the Model of another loop. That is the "as a model" role of the
// composition story: an agent composes into another agent over the
// network with no second protocol.
//
// The request's input is the conversation. History is always inlined;
// previous_response_id is rejected because the loop keeps no store.
//
// Two modes, decided per request:
//
//   - The request carries function tools. The caller owns them, so the
//     adapter runs exactly one turn: the model sees the agent's tools
//     and the caller's, and any function call it makes is emitted as an
//     output item for the caller to run, once the response completes,
//     with the items that followed it behind it. Nothing is executed, not even a
//     call to one of the agent's own tools, because a single response
//     cannot interleave execution with the caller's turn. There is no
//     run: Transform, BeforeModelCall and OutputGuard run as the loop
//     runs them, the guard with no run ID and turn 1, and no other
//     hook does, ShouldStopAfterTurn among them, so a guard that needs
//     to know whether a message is final has nothing to ask here.
//   - The request carries no tools. The agent owns the run: it executes
//     its own tools through the loop until the model answers. The
//     response output carries the assistant messages and reasoning the
//     run produced, with the final message last, and usage sums every
//     turn. The function calls the agent ran and their outputs are left
//     out by default, because a caller that is itself a loop would take
//     them for calls it has to answer; [WithToolItems] includes them for
//     callers that want the whole trace or send the conversation back,
//     as [WithStart] needs.
//
// When a full run stops because BeforeToolCall deferred calls to the
// caller (agentturn.ReasonInputRequired), the response completes with
// those function_call items last in its output, which is how Open
// Responses expresses input required: the caller runs them and sends
// the outputs back with the conversation on its next request, and the
// run continues from there. Only the deferred calls appear, never the
// ones the agent executed itself, unless [WithToolItems] is on.
//
// A full run that a guard stopped (agentturn.StopGuard) with no answer
// (agentturn.RunEnd.Answer) is a refusal: the response ends incomplete
// with incomplete_details.reason content_filter, collected and
// streamed, as a single turn does when BeforeModelCall refuses it with
// an error wrapping agentturn.ErrGuard. That holds whichever hook the
// guard is on: BeforeTurn or BeforeModelCall, on the first turn or on a
// later one after text that preceded a call, ShouldStopAfterTurn after
// a turn that only called tools, and OutputGuard on the message it
// withholds, in a full run or a single turn, after an earlier message
// of the same response or not. The refused turn adds nothing to the
// output but the message OutputGuard withheld, which keeps its place
// emptied and incomplete, since its output_item.added and deltas have
// gone out: its done events and the response carry no text. What was
// streamed before the guard stopped the run stays, since a stream
// cannot take it back: a preamble the response spoke before the
// withheld message, and under [WithToolItems] a function call it made
// before it, with the output the loop closed it with,
// agentturn.WithheldCallOutput. A single turn holds its function calls
// until the response completes, so a refused one hands the caller no
// call to run. Usage counts the withheld response. The guard's error reaches
// the caller in no form, since its text may carry the rule a caller
// could phrase around; the host has it on RunEnd.Err and in the
// record. A run a guard stopped after an answer completes with that
// answer, the OutputGuard's replacement when it made one.
//
// A response the model's provider ended incomplete with content_filter
// stops a full run (agentturn.StopContentFilter), and the caller's
// response ends incomplete as the model's did, with the provider's
// incomplete_details as given, members the spec does not define, such
// as anthropic.refusal_category, included, and the refused response's
// usage. The agent runs none of that response's calls; under
// [WithToolItems] they come with the outputs the loop closed them with,
// agentturn.RefusedCallOutput. A single turn passes a response the
// model ended incomplete through the same way, its details whole.
//
// A full run whose answer the model's output limit cut short
// (agentturn.StopMaxOutputTokens) ends incomplete with reason
// max_output_tokens, holding the cut text, as the model's response did.
//
// A full run that a terminating tool result stopped
// (agentturn.StopTerminate or agentturn.StopPartialTerminate) is how a
// handoff ends the sender's part. [WithHandoff] is asked for the
// receiver's configuration, and the transcript continues under it
// within the same response: the receiver's items are relayed as the
// sender's were, usage sums both, and the receiver's answer is the
// response's. A receiver that hands off again is asked about in turn,
// with nothing counting the handoffs but the function. The receiver's
// run carries an agentturn.Trigger of kind "handoff" naming the
// sender, and its requests leave out the reasoning items the sender
// produced when the two run different models (agentturn.ReasoningModels).
// Without the
// option, or when it declines, a terminating stop with no answer
// completes with the text of the last output of a call whose result
// set Terminate as an assistant message, the answer the tools gave on
// the model's behalf; a sibling's output, or a blocked or failed
// call's, is not taken for it.
//
// The adapter keeps nothing between requests but, under
// [WithQuarantineScope], the quarantine, so the conversation's next
// request starts under the adapter's configuration again, the
// sender's, unless [WithStart] or [WithTransfers] picks another from
// the input. The input's reasoning items are the caller's, of unknown
// origin, and sent as they are unless [WithTransfers] attributes them.
//
// An item a hook or a tool quarantined (agentturn.Quarantine) in one
// request stays quarantined in the later requests of its conversation,
// as [WithQuarantineScope] keys it: a request whose input holds a copy
// of it, equal in its JSON encoding but for its id and status, as the
// caller sends the conversation back (agentturn.QuarantineSet.Bind),
// sends it as the quarantine says, a function call output with
// agentturn.QuarantinedOutput in place of its own. A request names no
// conversation, so without the option a quarantine lasts one request,
// the legs of its handoffs included (RFC 0001 The request, step 3;
// #281).
package responses

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// Adapter serves an agent configuration as an openresponses.Adapter.
type Adapter struct {
	cfg                 agentturn.Config
	requestInstructions bool
	toolItems           bool
	handoff             func(context.Context, *agentturn.RunEnd, []*agentturn.ToolEnd) (agentturn.Config, bool)
	start               func(context.Context, agentturn.Transcript) (agentturn.Config, bool)
	route               Route
	maxHandoffs         int
	trim                func(ctx context.Context, from, to agentturn.Config, t agentturn.Transcript) agentturn.Transcript
	// scope keys a request's conversation for the quarantine, and
	// quarantines holds, by that key, what its requests quarantined
	// (#281).
	scope       func(ctx context.Context, req openresponses.Request) (QuarantineScope, bool)
	quarantines scopes
}

var _ openresponses.Adapter = (*Adapter)(nil)

// Option configures an Adapter.
type Option func(*Adapter)

// WithRequestInstructions appends the request's instructions after the
// agent's own. By default the request's instructions are ignored: the
// agent is described once, by its Config.
func WithRequestInstructions() Option {
	return func(a *Adapter) { a.requestInstructions = true }
}

// WithToolItems includes the function calls the agent executed and
// their outputs in the response output of a full run, in order. A
// caller that sends the conversation back on its next request, as
// [WithStart] needs to find a handoff, keeps them: they are the
// conversation as the agent had it. A caller that runs each
// function_call in an output, as a loop does, skips the calls the
// output already answers with a function_call_output; without the
// option the output holds only the calls it is to run. A call whose
// work went on as a task has two outputs once the task ends: the
// immediate one, marked interim, and the late output the task's end
// delivers, emitted to the caller as a second function_call_output for
// the call, marked late.
func WithToolItems() Option {
	return func(a *Adapter) { a.toolItems = true }
}

// WithHandoff is asked when a full run stops on StopTerminate or
// StopPartialTerminate. A configuration it returns continues the same
// transcript within the same response, under the request's model and
// instructions as the adapter's own configuration is; false ends the
// response as it would without the option. fn is given the run's end
// and the tool_end events of the batch that stopped it, in completion
// order, calls a tool made with agentturn.Invoke left out: the
// destination is in a result's Details, which the model never sees,
// or in end.Items, the terminating call and its output. It is asked
// again each time a run it started stops the same way, so a pair of
// agents that hand back and forth runs until fn declines, the
// request's context ends or the request has followed
// [WithMaxHandoffs] of them, [DefaultMaxHandoffs] by default, after
// which the response fails with [ErrTooManyHandoffs].
//
// The receiver's run is continued under
// agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: "handoff",
// Ref: sender.Name}), the sender being the configuration whose run
// stopped, so the receiver's BeforeTurn context and its run_start say
// why it ran, as they do for a host that continues the receiver in
// process. A ToolElicitor or ToolRecorder the receiver leaves nil is
// the sender's.
//
// The handoff lasts for the response. The caller's next request is
// started by [WithStart], or under the adapter's own configuration
// without it.
func WithHandoff(fn func(ctx context.Context, end *agentturn.RunEnd, results []*agentturn.ToolEnd) (agentturn.Config, bool)) Option {
	return func(a *Adapter) { a.handoff = fn }
}

// WithStart picks the configuration a request starts under from the
// conversation, the request's input with the message that opens it
// last. A configuration it returns is used in place of the adapter's,
// in both modes and under the request's model and instructions as the
// adapter's own is, with the adapter's ToolElicitor and ToolRecorder
// where it leaves them nil; false keeps the adapter's. It is how the receiver
// of a handoff answers the conversation's later requests: the adapter
// keeps no state between requests, so the conversation says who has
// it.
//
// The handoff is found in the input only when the caller sends back
// what the response held, and the transfer call is in a response only
// under [WithToolItems]. A host whose handoff tools are named for
// their destination takes the last transfer that ran, with
// [HandedTo]: a call is a handoff only when its output is the
// transfer tool's own text, so one a guard withheld, a hook blocked or
// the tool failed on is not.
//
// The input is the caller's, and a caller can write a transfer call
// and its output as easily as send back the ones a response held. fn
// chooses only among the agents the caller may reach directly, as
// route does here, or checks the call against state the host keeps:
//
//	route := func(call *openresponses.FunctionCall) (agentturn.Config, string, bool) {
//		name := strings.TrimPrefix(call.Name, "transfer_to_")
//		cfg, ok := reachable[name] // the agents any caller may start at
//		return cfg, transferText(name), ok
//	}
//	responses.WithStart(func(_ context.Context, t agentturn.Transcript) (agentturn.Config, bool) {
//		return responses.HandedTo(t, route)
//	})
//
// [WithTransfers] starts there too, and leaves out of the receiver's
// requests the reasoning items another model produced.
func WithStart(fn func(ctx context.Context, t agentturn.Transcript) (agentturn.Config, bool)) Option {
	return func(a *Adapter) { a.start = fn }
}

// WithTransfers says the conversation's handoffs are the transfer
// calls route names, as [Handoffs] finds them. Without [WithStart] a
// request starts where the last of them left the conversation, as
// WithStart does with [HandedTo]; with it, WithStart picks the start,
// in whichever order the two are given, and the rest of this option
// applies all the same. And the reasoning items of the input are attributed, with
// [Attribute], to the agents that had the conversation when they were
// produced, those before the first transfer to the adapter's own
// configuration, so a request leaves out another model's reasoning,
// whose signature its provider refuses. Without it the input's
// reasoning items are of unknown origin and sent to whichever model
// runs; the ones produced within a request are attributed either way.
//
// The input is the caller's, and route chooses only among the agents
// the caller may reach directly, as WithStart does.
func WithTransfers(route Route) Option {
	return func(a *Adapter) {
		a.route = route
	}
}

// ErrTooManyHandoffs says a request, a task or an input was handed
// from agent to agent more times than its bound allows: the agents
// handed the conversation back and forth. The receiver of the last
// transfer has the conversation, unrun; the caller is told rather than
// answered. agentturn/handoff and front/a2a return it too.
var ErrTooManyHandoffs = errors.New("too many handoffs for one input")

// DefaultMaxHandoffs is the bound on the handoffs one input causes
// when nothing sets another: the [WithHandoff] switches one request
// follows when [WithMaxHandoffs] gives none, and the default of
// front/a2a's WithMaxHandoffs, per task, and of agentturn/handoff's
// Team.MaxHandoffs, per Run.
const DefaultMaxHandoffs = 10

// WithMaxHandoffs bounds the [WithHandoff] switches one request
// follows, as RFC 0001 requires of a host that takes handoffs: when a
// run after n of them ends on one more that WithHandoff takes, the
// response fails with a model_error of code too_many_handoffs, the
// returned error matching [ErrTooManyHandoffs], so the caller is told
// rather than answered with a transfer's text. Its next request starts
// where [WithStart] or [WithTransfers] finds the conversation, with
// the receiver of the last transfer. n of 0 or less means
// [DefaultMaxHandoffs].
func WithMaxHandoffs(n int) Option { return func(a *Adapter) { a.maxHandoffs = n } }

// MaxQuarantineScopes is how many conversations' quarantines an
// adapter keeps for one principal under [WithQuarantineScope]: past
// it, the set of that principal's key used least recently is let go,
// and that conversation's next request sends what it quarantined as
// it is, unless its guard quarantines it again. A principal's keys
// never evict another principal's, so what the adapter keeps is this
// many sets per principal the host authenticates.
const MaxQuarantineScopes = 256

// WithQuarantineScope keeps what a request quarantined
// (agentturn.Quarantine) for the later requests of its conversation:
// fn says who asks and which of their conversations the request
// belongs to, a [QuarantineScope], and the adapter keeps one
// quarantine per principal and key, which every request fn gives that
// scope builds under, an item the caller sends back matched by its
// content, equal in its JSON encoding but for its id and status
// (agentturn.QuarantineSet.Bind). A request names no conversation, and
// Open Responses carries none the adapter is given, so the host says
// which requests share one. The principal is the one the host
// authenticated, never a name the caller chooses, since a scope two
// callers share leaks to each whether the other quarantined some text
// and drops it from the other's requests, and the bound is per
// principal: a caller that rotates its keys, its prompt_cache_key
// say, lets go of its own oldest sets, never another caller's. The key
// may be the caller's own, the request's prompt_cache_key or a
// metadata member. Callers the host does not tell apart share the
// empty principal and its bound. A request fn gives no scope for, and
// every request without the option, builds under a quarantine of its
// own, which the legs of its handoffs share and nothing after it does.
// Each principal keeps at most [MaxQuarantineScopes] keys, the least
// recently used let go first (RFC 0001 The request, step 3; #281).
func WithQuarantineScope(fn func(ctx context.Context, req openresponses.Request) (QuarantineScope, bool)) Option {
	return func(a *Adapter) { a.scope = fn }
}

// QuarantineScope is what [WithQuarantineScope]'s function keys a
// request's conversation with: the principal asking, as the host
// authenticated it, and the conversation's key among that principal's.
type QuarantineScope struct {
	Principal string
	Key       string
}

// scopes holds the quarantine of each scope [WithQuarantineScope]
// gave, at most [MaxQuarantineScopes] keys per principal, the least
// recently used of a principal's let go first. The zero value is ready
// to use.
type scopes struct {
	mu         sync.Mutex
	principals map[string]*keys
}

// keys is one principal's sets, by key, in the order they were used.
type keys struct {
	sets map[string]*list.Element
	lru  list.List
}

type scoped struct {
	key string
	set *agentturn.QuarantineSet
}

// get returns the scope's set, made when it has none, and marks it
// used.
func (s *scopes) get(scope QuarantineScope) *agentturn.QuarantineSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.principals == nil {
		s.principals = map[string]*keys{}
	}
	p := s.principals[scope.Principal]
	if p == nil {
		p = &keys{sets: map[string]*list.Element{}}
		s.principals[scope.Principal] = p
	}
	if e, ok := p.sets[scope.Key]; ok {
		p.lru.MoveToFront(e)
		return e.Value.(*scoped).set
	}
	set, _ := agentturn.NewQuarantineSet()
	p.sets[scope.Key] = p.lru.PushFront(&scoped{key: scope.Key, set: set})
	for p.lru.Len() > MaxQuarantineScopes {
		last := p.lru.Back()
		p.lru.Remove(last)
		delete(p.sets, last.Value.(*scoped).key)
	}
	return set
}

// WithHandoffTrim trims what the receiver of a [WithHandoff] switch
// sees, once, between the sender's run and the receiver's: fn is given
// the sender's configuration, the receiver's and the conversation as
// it stands, and returns the conversation the receiver continues. One
// the loop cannot continue, a transfer's preamble left last, is
// continued with [HandoffNote] as the receiver's input, which the
// response relays, so the caller's history holds it once. With [WithTransfers] the trim holds for the
// conversation's later requests too: each starts from its input
// trimmed at every handoff the route finds in it ([TrimHandedOff]),
// while the caller keeps, and sends back, the history whole, which is
// how the route finds the handoffs. agentturn/handoff's Team.Trim is
// one.
func WithHandoffTrim(fn func(ctx context.Context, from, to agentturn.Config, t agentturn.Transcript) agentturn.Transcript) Option {
	return func(a *Adapter) { a.trim = fn }
}

// New builds an adapter over cfg.
func New(cfg agentturn.Config, opts ...Option) *Adapter {
	a := &Adapter{cfg: cfg}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Config returns the agent configuration.
func (a *Adapter) Config() agentturn.Config { return a.cfg }

// Create runs the request and returns the folded response.
func (a *Adapter) Create(ctx context.Context, req openresponses.Request) (*openresponses.Response, error) {
	return openresponses.CollectStream(ctx, a, req)
}

// Compact delegates to the model when it can compact, and reports
// compaction_not_supported otherwise.
func (a *Adapter) Compact(ctx context.Context, req openresponses.CompactRequest) (*openresponses.CompactResponse, error) {
	c, ok := a.cfg.Model.(interface {
		Compact(context.Context, openresponses.CompactRequest) (*openresponses.CompactResponse, error)
	})
	if !ok {
		return nil, openresponses.InvalidRequest(openresponses.CodeCompactionNotSupported, "the model behind this agent does not compact", "")
	}
	req.Model = a.model(req.Model)
	return c.Compact(ctx, req)
}

// CreateStream streams the response for req into sink.
func (a *Adapter) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	if req.PreviousResponseID != "" {
		return openresponses.PreviousResponseNotFound(req.PreviousResponseID)
	}
	transcript := agentturn.Transcript(append(openresponses.Items(nil), req.Input...))
	if !agentturn.CanContinue(transcript) {
		return openresponses.InvalidRequest(openresponses.CodeInvalidValue, "input must end with a user message or a function_call_output", "input")
	}
	base := a.cfg
	switch {
	case a.start != nil:
		if cfg, ok := a.start(ctx, append(agentturn.Transcript(nil), transcript...)); ok {
			base = cfg
		}
	case a.route != nil:
		if cfg, ok := HandedTo(transcript, a.route); ok {
			base = cfg
		}
	}
	models := agentturn.ReasoningModels{}
	if a.route != nil {
		models = a.attribute(transcript, req)
		if a.trim != nil {
			// The receiver sees the conversation trimmed as it was when
			// the handoff was taken, on every later request (#276).
			transcript = TrimHandedOff(ctx, transcript, a.cfg, a.route, a.trim)
		}
	}
	// A request started under another configuration, the receiver the
	// conversation was handed to, asks and records where the adapter's
	// own does (#234).
	base = inherit(base, a.cfg)
	if base.Model == nil {
		return openresponses.ServerError("no_model", "agent has no model")
	}
	callerTools := functionTools(req.Tools)
	resp := openresponses.NewResponse(req)
	resp.Model = modelName(base, req.Model)
	if base.Instructions != "" {
		instructions := a.instructionsFor(base, req.Instructions)
		resp.Instructions = &instructions
	}
	rl := newRelay(sink, resp)
	// Every leg of a handoff continues one conversation, so what a
	// leg's guard quarantined the next leg's requests leave out too.
	// Under WithQuarantineScope what an earlier request of the
	// conversation quarantined stays out of this one's, an item the
	// caller sends back being a copy of the one quarantined, and what
	// this request quarantines is kept for the next (#281).
	quarantined, _ := agentturn.NewQuarantineSet()
	if a.scope != nil {
		if scope, ok := a.scope(ctx, req); ok {
			held := a.quarantines.get(scope)
			quarantined = held.Bind(transcript)
			defer held.Merge(quarantined)
		}
	}
	ctx = agentturn.ContextWithQuarantineSet(ctx, quarantined)
	if len(callerTools) > 0 {
		return a.oneTurn(ctx, base, req, transcript, models, callerTools, rl)
	}
	return a.fullRun(ctx, base, req, transcript, models, rl)
}

// attribute says which model produced each reasoning item of the
// input, by the handoffs route finds in it, each configuration under
// the request's model as it runs.
func (a *Adapter) attribute(transcript agentturn.Transcript, req openresponses.Request) agentturn.ReasoningModels {
	handoffs := Handoffs(transcript, a.route)
	for i := range handoffs {
		handoffs[i].To.ModelName = modelName(handoffs[i].To, req.Model)
	}
	return Attribute(transcript, a.perRequest(a.cfg, req), handoffs)
}

// fullRun lets the agent execute its own tools until it answers,
// starting under base, with models saying which model produced the
// input's reasoning.
func (a *Adapter) fullRun(ctx context.Context, base agentturn.Config, req openresponses.Request, transcript agentturn.Transcript, models agentturn.ReasoningModels, rl *relay) error {
	cfg := a.perRequest(base, req)
	runCtx := ctx
	var usage openresponses.Usage
	var end *agentturn.RunEnd
	var results []*agentturn.ToolEnd
	var prompts openresponses.Items
	limit := a.maxHandoffs
	if limit <= 0 {
		limit = DefaultMaxHandoffs
	}
	for handoffs := 0; ; handoffs++ {
		var err error
		if end, results, err = a.relayRun(agentturn.ContextWithReasoningModels(runCtx, models), transcript, prompts, cfg, rl, &usage); err != nil {
			return err
		}
		next, ok := a.handsOff(ctx, end, results)
		if !ok {
			break
		}
		if handoffs == limit {
			// The caller is told, not answered with the transfer's
			// text: the agents handed the request back and forth.
			msg := fmt.Sprintf("the agents handed the request on %d times and %s would hand it to %s again; stopped", limit, cfg.Name, next.Name)
			return fmt.Errorf("%w: %w", ErrTooManyHandoffs, openresponses.ModelError("too_many_handoffs", msg))
		}
		// The receiver's requests leave the sender's reasoning out when
		// it runs another model.
		models.Attribute(cfg.ModelName, end.Items)
		transcript = append(transcript, end.Items...)
		prompts = nil
		if a.trim != nil {
			transcript = a.trim(ctx, cfg, next, append(agentturn.Transcript(nil), transcript...))
			if !agentturn.CanContinue(transcript) {
				// The note is the receiver's input, so it is relayed and
				// the caller's history holds it from here (#276).
				prompts = openresponses.Items{HandoffNote(TransferName(results), cfg, next)}
			}
		}
		runCtx = agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: "handoff", Ref: cfg.Name})
		cfg = a.perRequest(inherit(next, cfg), req)
	}
	switch end.Reason {
	case agentturn.ReasonError:
		return end.Err
	case agentturn.ReasonAborted:
		if end.Err != nil {
			return end.Err
		}
		return context.Canceled
	case agentturn.ReasonStopped:
		if end.Cause == agentturn.StopContentFilter || end.Cause == agentturn.StopMaxOutputTokens {
			// The provider's content filter ended the model's response,
			// or its output limit cut the answer short: the caller's
			// response ends as the model's did, with what was relayed,
			// the cut text included, and its details as given, a
			// category among them (#314).
			rl.em.Response().Usage = &usage
			return rl.incomplete(end.Incomplete)
		}
		// A guard that stopped the run before the model answered
		// refused the request, at whichever hook it stopped it: before
		// the first call, on a tool's output before the next, or after
		// a turn that only called tools. A completed response holding
		// no answer, or only a preamble, would read as a success, and a
		// failure as a server error a caller retries. One that stopped
		// it after an answer, which OutputGuard may have replaced,
		// completes with what the caller is to see.
		if _, ok := end.Answer(); end.Cause == agentturn.StopGuard && (!ok || rl.withheld) {
			rl.em.Response().Usage = &usage
			return rl.refuse()
		}
		// A terminating result nobody handed off from answered on the
		// model's behalf. Its text is the answer, as tools/agent has
		// it; without it the response would complete empty.
		if _, ok := end.Answer(); terminated(end) && !ok {
			if text, ok := terminatingText(end.Items, results); ok {
				if err := rl.end(openresponses.AssistantText(text)); err != nil {
					return err
				}
			}
		}
		if end.Incomplete != nil {
			// Another stop after an answer the output limit cut, the
			// stop hook's or the turn limit's: the response ends as the
			// model's did (#314).
			rl.em.Response().Usage = &usage
			return rl.incomplete(end.Incomplete)
		}
	case agentturn.ReasonInputRequired:
		// Open Responses has no interrupted state: a response whose
		// output ends with function_call items is the caller's cue to
		// run them and send the outputs back. The deferred calls are
		// emitted here unless the trace already carried them.
		if !a.toolItems {
			for _, call := range end.Pending {
				if err := rl.end(call.Call); err != nil {
					return err
				}
			}
		}
	}
	rl.em.Response().Usage = &usage
	return rl.em.Complete()
}

// relayRun runs cfg over transcript, relaying its items and adding its
// usage, and returns its end and the tool_end events of its last batch.
func (a *Adapter) relayRun(ctx context.Context, transcript agentturn.Transcript, prompts openresponses.Items, cfg agentturn.Config, rl *relay, usage *openresponses.Usage) (*agentturn.RunEnd, []*agentturn.ToolEnd, error) {
	var end *agentturn.RunEnd
	var results []*agentturn.ToolEnd
	events := agentturn.Continue(ctx, transcript, cfg)
	if len(prompts) > 0 {
		events = agentturn.Run(ctx, transcript, prompts, cfg)
	}
	for ev := range events {
		switch e := ev.(type) {
		case *agentturn.TurnStart:
			results = nil
		case *agentturn.ToolEnd:
			if e.Parent == "" {
				results = append(results, e)
			}
		case *agentturn.ItemStart:
			// A message still open is one OutputGuard withheld: the
			// loop ends every message it keeps before the next item.
			if err := rl.withhold(); err != nil {
				return nil, nil, err
			}
			if _, ok := e.Item.(*openresponses.FunctionCallOutput); ok || !a.emits(e.Item) {
				continue
			}
			if err := rl.start(e.Item); err != nil {
				return nil, nil, err
			}
		case *agentturn.ItemUpdate:
			if !a.emits(e.Item) {
				continue
			}
			if err := rl.update(e.Stream); err != nil {
				return nil, nil, err
			}
		case *agentturn.ItemEnd:
			if _, ok := e.Item.(*openresponses.Message); !ok {
				// Only the open message itself ends while it is open.
				if err := rl.withhold(); err != nil {
					return nil, nil, err
				}
			}
			if !a.emits(e.Item) {
				continue
			}
			if err := rl.end(e.Item); err != nil {
				return nil, nil, err
			}
		case *agentturn.ResponseEnd:
			// Counted here rather than on turn_end, which a withheld
			// response and one the provider's content filter ended do
			// not have: their tokens were spent all the same.
			if e.Response != nil && e.Response.Usage != nil {
				addUsage(usage, *e.Response.Usage)
			}
		case *agentturn.RunEnd:
			if err := rl.withhold(); err != nil {
				return nil, nil, err
			}
			end = e
		}
	}
	if end == nil {
		return nil, nil, errors.New("responses: run produced no run_end")
	}
	return end, results, nil
}

// handsOff asks WithHandoff for the next configuration when end is a
// terminating stop.
func (a *Adapter) handsOff(ctx context.Context, end *agentturn.RunEnd, results []*agentturn.ToolEnd) (agentturn.Config, bool) {
	if a.handoff == nil || !terminated(end) {
		return agentturn.Config{}, false
	}
	return a.handoff(ctx, end, results)
}

// inherit returns next with from's ToolElicitor and ToolRecorder
// wherever next has none of its own, so a receiver of a handoff, within
// a request or at the start of a later one, puts its tools' questions
// to the same people and records their writes in the same place.
func inherit(next, from agentturn.Config) agentturn.Config {
	if next.ToolRecorder == nil {
		next.ToolRecorder = from.ToolRecorder
	}
	if next.ToolElicitor == nil {
		next.ToolElicitor = from.ToolElicitor
	}
	return next
}

// perRequest returns cfg under the request's model and instructions.
func (a *Adapter) perRequest(cfg agentturn.Config, req openresponses.Request) agentturn.Config {
	cfg.ModelName = modelName(cfg, req.Model)
	cfg.Instructions = a.instructionsFor(cfg, req.Instructions)
	return cfg
}

// terminated reports whether a terminating tool result stopped the run.
func terminated(end *agentturn.RunEnd) bool {
	return end.Reason == agentturn.ReasonStopped && (end.Cause == agentturn.StopTerminate || end.Cause == agentturn.StopPartialTerminate)
}

// terminatingText returns the text of the last output in items of a
// call whose result set Terminate. A sibling that did not, and a call
// blocked or failed, whose output is the reason or the error, is not
// the tools' answer.
func terminatingText(items agentturn.Transcript, results []*agentturn.ToolEnd) (string, bool) {
	answered := map[string]bool{}
	for _, res := range results {
		if res.Result.Terminate && !res.Blocked && res.Err == nil {
			answered[res.CallID] = true
		}
	}
	for i := len(items) - 1; i >= 0; i-- {
		if out, ok := items[i].(*openresponses.FunctionCallOutput); ok && answered[out.CallID] && out.Output.Text != "" {
			return out.Output.Text, true
		}
	}
	return "", false
}

// foldedAway reports whether an item of transcript the quarantine holds
// is not among what the transform returned, sent: the transform folded
// it, or left it out, so what it returned may still carry its content.
func foldedAway(q agentturn.QuarantineView, transcript, sent agentturn.Transcript) bool {
	kept := make(map[openresponses.Item]bool, len(sent))
	for _, item := range sent {
		if item != nil && reflect.TypeOf(item).Comparable() {
			kept[item] = true
		}
	}
	for _, item := range transcript {
		if item != nil && reflect.TypeOf(item).Comparable() && !kept[item] && q.Has(item) {
			return true
		}
	}
	return false
}

// oneTurn calls the model of cfg once with the agent's and the
// caller's tools and re-emits the response; calls are the caller's to
// run. The request is the same one the loop would send,
// Config.BaseRequest over the per-request model and instructions, so
// every Config.Request member reaches the model in both modes.
func (a *Adapter) oneTurn(ctx context.Context, cfg agentturn.Config, req openresponses.Request, transcript agentturn.Transcript, models agentturn.ReasoningModels, callerTools []*openresponses.FunctionTool, rl *relay) error {
	cfg = a.perRequest(cfg, req)
	if cfg.Reasoning.IsZero() {
		cfg.Reasoning = req.Reasoning
	}
	if cfg.Text.IsZero() {
		cfg.Text = req.Text
	}
	// Resolve the tools once: the collision check and the request see
	// the same list.
	cfg.Tools = cfg.ResolveTools(ctx)
	cfg.ToolProvider = nil
	tools := agenttool.Set(cfg.Tools)
	for _, ct := range callerTools {
		if _, ok := tools.Lookup(ct.Name); ok {
			return openresponses.InvalidRequest(openresponses.CodeInvalidValue, fmt.Sprintf("tool %q is owned by the agent", ct.Name), "tools")
		}
	}
	filter := cfg.Filter
	if filter == nil {
		filter = agentturn.DefaultFilter
	}
	// The turn is built as the loop builds one, under the request's
	// quarantine on ctx, so what the transform or a guard quarantines
	// leaves the request (#281).
	view := agentturn.QuarantineFromContext(ctx)
	var upstream openresponses.Request
	for again := true; ; again = false {
		// The settings come first, the caller's tools among them, so
		// the transform weighs what the request will carry beside the
		// input, as the loop's does (#279).
		upstream = cfg.BaseRequest(ctx)
		for _, ct := range callerTools {
			upstream.Tools = append(upstream.Tools, ct)
		}
		if req.ToolChoice != (openresponses.ToolChoice{}) {
			upstream.ToolChoice = req.ToolChoice
		}
		input := transcript
		if cfg.Transform != nil {
			var err error
			input, err = cfg.Transform(agentturn.ContextWithRequest(ctx, upstream), append(agentturn.Transcript(nil), transcript...))
			if err != nil {
				return fmt.Errorf("transform: %w", err)
			}
		}
		upstream.Input = view.Apply(models.For(cfg.ModelName, filter(input)))
		if cfg.BeforeModelCall == nil {
			break
		}
		gen := view.Generation()
		if err := cfg.BeforeModelCall(ctx, &upstream); err != nil {
			if errors.Is(err, agentturn.ErrGuard) {
				return rl.refuse()
			}
			return fmt.Errorf("before-model-call hook: %w", err)
		}
		if again && cfg.Transform != nil && view.Generation() != gen && foldedAway(view, transcript, input) {
			// The hook quarantined an item the transform had folded
			// into this request, a summary of it say: the request is
			// built once more, so the fold is made without it, as the
			// loop builds its own (#281).
			continue
		}
		upstream.Input = view.Apply(upstream.Input)
		break
	}
	var acc openresponses.Accumulator
	var final *openresponses.Response
	// A function call is the caller's to run, so it reaches the caller
	// only once the response completes: one a guard refuses hands the
	// caller nothing to run. From the first call on, every item waits,
	// in order, behind it.
	var held []func() error
	relay := func(op func() error) error {
		if held != nil {
			held = append(held, op)
			return nil
		}
		return op()
	}
	refused := false
	for ev, err := range openresponses.Events(ctx, cfg.Model, upstream) {
		if refused {
			// The rest of the response is read for its usage alone.
			if err != nil {
				break
			}
			acc.Add(ev)
			if r, ok := openresponses.TerminalResponse(ev); ok {
				final = r
			}
			continue
		}
		if err != nil {
			return err
		}
		acc.Add(ev)
		switch e := ev.(type) {
		case *openresponses.OutputItemAddedEvent:
			item, _ := acc.ItemAt(e.OutputIndex)
			if _, ok := item.(*openresponses.FunctionCall); ok && held == nil {
				held = []func() error{}
			}
			if err := relay(func() error { return rl.start(item) }); err != nil {
				return err
			}
		case *openresponses.OutputItemDoneEvent:
			item := e.Item
			if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleAssistant && cfg.OutputGuard != nil {
				// The guard sees the message before the caller does, as
				// the loop's own turns have it.
				out := acc.Response()
				// The items before the message, where the accumulator
				// holds it: its output index, unless a stream reused
				// an index before it.
				at, _ := acc.Position(e.OutputIndex)
				replacement, err := cfg.OutputGuard(ctx, agentturn.OutputInfo{Turn: 1, ResponseID: out.ID, Message: m, Output: append(openresponses.Items(nil), out.Output[:at]...)})
				if err != nil {
					if errors.Is(err, agentturn.ErrGuard) {
						// Withheld and refused, as a full run's guard
						// stop is, with the calls held dropped.
						refused = true
						continue
					}
					return fmt.Errorf("output guard: %w", err)
				}
				if replacement != nil {
					item = replacement
				}
			}
			if _, ok := item.(*openresponses.FunctionCall); ok && held == nil {
				held = []func() error{}
			}
			if err := relay(func() error { return rl.end(item) }); err != nil {
				return err
			}
		case *openresponses.ErrorEvent:
			return e.Err()
		default:
			if err := relay(func() error { return rl.update(ev) }); err != nil {
				return err
			}
		}
		if r, ok := openresponses.TerminalResponse(ev); ok {
			final = r
		}
	}
	if refused {
		if final != nil {
			rl.em.Response().Usage = final.Usage
		}
		return rl.refuse()
	}
	if final == nil {
		return errors.New("responses: model stream ended without a terminal event")
	}
	if final.Status != openresponses.ResponseStatusFailed {
		for _, op := range held {
			if err := op(); err != nil {
				return err
			}
		}
	}
	switch final.Status {
	case openresponses.ResponseStatusFailed:
		if final.Error != nil {
			return final.Error.Err(0)
		}
		return errors.New("responses: model response failed")
	case openresponses.ResponseStatusIncomplete:
		rl.em.Response().Usage = final.Usage
		return rl.incomplete(final.IncompleteDetails)
	}
	rl.em.Response().Usage = final.Usage
	return rl.em.Complete()
}

// emits reports whether an item of a full run is re-emitted to the
// caller.
func (a *Adapter) emits(item openresponses.Item) bool {
	switch item.(type) {
	case *openresponses.FunctionCall, *openresponses.FunctionCallOutput:
		return a.toolItems
	}
	return true
}

func (a *Adapter) model(requested string) string { return modelName(a.cfg, requested) }

func modelName(cfg agentturn.Config, requested string) string {
	if cfg.ModelName != "" {
		return cfg.ModelName
	}
	return requested
}

func (a *Adapter) instructions(requested string) string {
	return a.instructionsFor(a.cfg, requested)
}

func (a *Adapter) instructionsFor(cfg agentturn.Config, requested string) string {
	switch {
	case !a.requestInstructions || requested == "":
		return cfg.Instructions
	case cfg.Instructions == "":
		return requested
	default:
		return cfg.Instructions + "\n\n" + requested
	}
}

func functionTools(tools openresponses.Tools) []*openresponses.FunctionTool {
	var out []*openresponses.FunctionTool
	for _, t := range tools {
		if ft, ok := t.(*openresponses.FunctionTool); ok {
			out = append(out, ft)
		}
	}
	return out
}

func addUsage(sum *openresponses.Usage, u openresponses.Usage) {
	sum.InputTokens += u.InputTokens
	sum.OutputTokens += u.OutputTokens
	sum.TotalTokens += u.TotalTokens
	sum.InputTokensDetails.CachedTokens += u.InputTokensDetails.CachedTokens
	sum.OutputTokensDetails.ReasoningTokens += u.OutputTokensDetails.ReasoningTokens
}
