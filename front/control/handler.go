package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
)

// byHuman is the session format's name for a person who decided.
const byHuman = agenttool.ByHuman

// Protocol names the wire this package speaks, as GET / reports it.
const Protocol = "agentturn-control/1"

// Scope is what a principal may do through a Handler.
type Scope string

const (
	// ScopeRead follows the agent: Subscribe and State.
	ScopeRead Scope = "read"
	// ScopeControl drives it: Prompt, Queue, Deliver, Accept, Abort and
	// DropQueued.
	ScopeControl Scope = "control"
	// ScopeAnswer answers it: Resume and Reply, which let a call run
	// that the policy asked a person about. No other scope implies it.
	ScopeAnswer Scope = "answer"
	// ScopeCommand runs the product's commands ([WithCommands]).
	ScopeCommand Scope = "command"
)

// Principal is who a request is from, as an [Authenticator] resolved
// it, and what they may do.
type Principal struct {
	// Name says who, for the record: a run a principal starts or
	// answers, and an input it queues or delivers, carries it as the
	// Ref of an agentturn.Trigger of kind "control", or of the trigger
	// it claims when the host lets it ([WithTriggerClaims]) and the
	// claim names no ref of its own.
	Name   string
	Scopes []Scope
}

// Has reports whether p holds s.
func (p Principal) Has(s Scope) bool { return slices.Contains(p.Scopes, s) }

// AllScopes is every scope, for a principal that may do anything.
var AllScopes = []Scope{ScopeRead, ScopeControl, ScopeAnswer, ScopeCommand}

// Authenticator resolves the principal a request is from. An error
// refuses the request as unauthenticated; its text is not sent.
//
// The package ships none: it says which scope each method needs and
// refuses a principal without it, and the program decides who a request
// is from, by whatever credentials it issues, and passes that decision
// to [WithAuthenticator]. An authenticator that finds no credentials it
// accepts returns [ErrUnauthenticated], or any error.
type Authenticator func(r *http.Request) (Principal, error)

// ErrUnauthenticated is a request no authenticator accepted, and
// ErrForbidden one from a principal without the scope its method
// needs. A [Client] call refused for either matches it with errors.Is.
var (
	ErrUnauthenticated = errors.New("control: unauthenticated")
	ErrForbidden       = errors.New("control: the principal lacks the scope this needs")
)

type principalKey struct{}

// PrincipalFrom returns the principal a Handler put on the context of
// the call it makes, so a [agentturn.Control] that wraps an agent can
// say who prompted or answered.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// Command is a product's control the loop does not have, served by
// name under [ScopeCommand]: switching the model, adding a server. It
// stays out of agentturn.Control, whose methods are the loop's own.
type Command struct {
	// Description says what it does, for a client listing the
	// commands.
	Description string
	// Schema is the JSON Schema of its arguments; nil takes any.
	Schema json.RawMessage
	// Run does it, with the arguments as the client sent them.
	Run func(ctx context.Context, args json.RawMessage) (json.RawMessage, error)
}

// ErrUnknownCommand is a command no [WithCommands] names.
var ErrUnknownCommand = errors.New("control: no such command")

// ErrNoDelivery is the answer to a delivery when the Control the
// handler serves is no agentturn.Deliverer, and to an accept when it is
// no agentturn.Accepter or the handler predates POST /accept.
var ErrNoDelivery = errors.New("control: the agent offers no delivery")

// ErrNoDrop is agentturn.ErrNoDrop, the answer to a drop when the
// Control the handler serves is no agentturn.Dropper, so errors.Is
// matches either.
//
// Deprecated: use agentturn.ErrNoDrop, which needs no import of this
// package.
var ErrNoDrop = agentturn.ErrNoDrop

// Option configures a Handler.
type Option func(*handler)

// WithAuthenticator sets how requests are authenticated. Without it,
// and without [WithInsecureNoAuth], the handler refuses every request.
func WithAuthenticator(a Authenticator) Option {
	return func(h *handler) { h.auth = a }
}

// WithChallenge sets the WWW-Authenticate challenge sent on every 401
// the handler writes, whether its authenticator refused the request or
// no authenticator is configured. RFC 9110 §15.5.2 requires a 401 to
// carry one; the package ships no authentication, so the scheme is the
// program's to name, for example WithChallenge(`Bearer realm="dax"`).
// Without it no challenge is sent.
func WithChallenge(value string) Option {
	return func(h *handler) { h.challenge = value }
}

// WithInsecureNoAuth serves every request as a principal with every
// scope, for tests and for a socket only the host's user can reach.
// Answering a call a policy asked about is then open to anyone who can
// connect.
func WithInsecureNoAuth() Option {
	return func(h *handler) { h.insecure = true }
}

// WithCommands serves the product's commands by name.
func WithCommands(cmds map[string]Command) Option {
	return func(h *handler) {
		if h.commands == nil {
			h.commands = map[string]Command{}
		}
		for name, c := range cmds {
			h.commands[name] = c
		}
	}
}

// WithChosenBy lets a principal that holds scope say who decided its
// answers, to Resume with agentturn.Answer.By and to Reply with
// agenttool.Answer.By: a policy engine or another agent that answers
// over the wire, whose host names a scope for it. Without it, or for a
// principal without scope, every answer is recorded as decided by
// "human", whatever By the client sent: a person at a client is who
// answers through one, and a client holding only [ScopeAnswer] cannot
// make a person's decision read as a rule's. Who it was is the run's
// trigger, or the question's answerer, which names the principal. A
// principal that may choose and names a decider the session format
// does not know ("human", "policy", "agent") is refused, rather than
// recorded under a name nobody reads.
func WithChosenBy(scope Scope) Option {
	return func(h *handler) { h.chosenBy = scope }
}

// WithTriggerClaims lets a principal that holds scope claim the trigger
// its input runs under: the trigger a [Client]'s caller put on the
// context of Prompt, Queue, Deliver, Accept or Resume
// (agentturn.ContextWithTrigger), which the client sends, and the
// answerer it put on the context of Reply
// (agentturn.ContextWithAnswerer), which names who answered a question. A person at a
// terminal claims kind agentturn.TriggerHuman for what they typed, so a
// recorder writes it as their words. The claim's members stand; a kind
// or a ref it leaves out are "control" and the principal's name, as
// without a claim. A claim whose Extra the format cannot write is
// refused with agentturn.ErrTriggerExtra, before the agent sees the
// input. Without the option, or for a principal without scope, the
// claim is not recorded: the input runs under kind "control" naming the
// principal, since the package cannot check who is at a client and
// whom to trust is the host's to decide, through the scopes its
// [Authenticator] grants (RFC 0001, The record, #303).
func WithTriggerClaims(scope Scope) Option {
	return func(h *handler) { h.claims = scope }
}

// WithMaxRequestBytes bounds a request body; a larger one is refused.
// The default is 16 MiB, room for a prompt with images.
func WithMaxRequestBytes(n int64) Option {
	return func(h *handler) { h.maxBody = n }
}

// WithEventBuffer bounds how many events a subscriber's stream may
// fall behind the agent. A subscriber is called on the agent's
// delivery path, so a stream that cannot keep up is not waited for:
// once it is this far behind its stream ends with an "overflow" frame,
// and the client catches up from the record. The default is 4096.
func WithEventBuffer(n int) Option {
	return func(h *handler) { h.buffer = n }
}

type handler struct {
	c         agentturn.Control
	auth      Authenticator
	challenge string
	insecure  bool
	chosenBy  Scope
	claims    Scope
	commands  map[string]Command
	maxBody   int64
	buffer    int
	ping      time.Duration
	mux       *http.ServeMux
}

// Handler serves c over HTTP: JSON requests for its methods and a
// server-sent event stream for Subscribe. A host that records the agent
// serves agentturn/session's Recorder.Control(agent), so a queued or
// delivered input is written before the agent takes it. Mount it under a path with
// http.StripPrefix. The routes, relative to that path:
//
//	GET  /                 the protocol, for Dial            any scope
//	GET  /state            State                             read
//	GET  /events           Subscribe, as server-sent events  read
//	POST /prompt           Prompt; returns the run's end     control
//	POST /queue            Queue: steer or follow_up         control
//	POST /deliver          Deliver, when c offers it         control
//	POST /accept           Accept, when c offers it; the     control
//	                       accept, then the outcome
//	POST /abort            Abort                             control
//	POST /drop             DropQueued, when c offers it;     control
//	                       returns the items dropped
//	POST /resume           Resume; returns the run's end     answer
//	POST /reply            Reply                             answer
//	GET  /commands         the commands, described           command
//	POST /commands/{name}  run one                           command
//
// Every request is authenticated ([WithAuthenticator]); the principal
// rides on the call's context ([PrincipalFrom]), and a run it starts or
// answers carries an agentturn.Trigger of kind "control" naming it, or
// the trigger its client claims when [WithTriggerClaims] lets it. So
// does an answer to a question, always of kind "control": Reply gets the request's context, so
// agentturn.QuestionClosed.By and a recorder name who answered. An
// answer to Resume or Reply is recorded as decided by "human" unless
// the principal holds the scope [WithChosenBy] names.
// Prompt and Resume run on the request's context with its
// cancellation lifted (context.WithoutCancel, the principal and the
// trigger kept), so a run goes on when its client goes away: over a
// wire a dropped connection is not the person's intent. Only POST
// /abort aborts a run; a [Client] whose caller cancels sends it. The
// run's end still reaches the event stream and the record when the
// response that would have carried it cannot be written.
//
// The stream carries the agent's events in [MarshalEvent]'s form, one
// per "data:" frame, in the order the agent delivers them, after a
// "ready" frame that says the subscription is in place. Nothing past
// is replayed but a question still waiting, which the agent sends a
// new subscriber; what is committed, a client reads from the record.
func Handler(c agentturn.Control, opts ...Option) http.Handler {
	h := &handler{c: c, maxBody: 16 << 20, buffer: 4096, ping: 15 * time.Second}
	for _, o := range opts {
		o(h)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", h.guard("", h.info))
	mux.HandleFunc("GET /state", h.guard(ScopeRead, h.state))
	mux.HandleFunc("GET /events", h.guard(ScopeRead, h.events))
	mux.HandleFunc("POST /prompt", h.guard(ScopeControl, h.prompt))
	mux.HandleFunc("POST /queue", h.guard(ScopeControl, h.queue))
	mux.HandleFunc("POST /deliver", h.guard(ScopeControl, h.deliver))
	mux.HandleFunc("POST /accept", h.guard(ScopeControl, h.accept))
	mux.HandleFunc("POST /abort", h.guard(ScopeControl, h.abort))
	mux.HandleFunc("POST /drop", h.guard(ScopeControl, h.drop))
	mux.HandleFunc("POST /resume", h.guard(ScopeAnswer, h.resume))
	mux.HandleFunc("POST /reply", h.guard(ScopeAnswer, h.reply))
	mux.HandleFunc("GET /commands", h.guard(ScopeCommand, h.listCommands))
	mux.HandleFunc("POST /commands/{name}", h.guard(ScopeCommand, h.runCommand))
	h.mux = mux
	return h
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

// guard authenticates r, checks the principal holds scope (none for
// ""), and puts the principal on the context.
func (h *handler) guard(scope Scope, next func(http.ResponseWriter, *http.Request, Principal)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var p Principal
		switch {
		case h.auth != nil:
			var err error
			if p, err = h.auth(r); err != nil {
				h.writeFailure(w, http.StatusUnauthorized, ErrUnauthenticated)
				return
			}
		case h.insecure:
			p = Principal{Scopes: AllScopes}
		default:
			h.writeFailure(w, http.StatusUnauthorized, fmt.Errorf("%w: the handler has no authenticator", ErrUnauthenticated))
			return
		}
		if scope != "" && !p.Has(scope) {
			h.writeFailure(w, http.StatusForbidden, fmt.Errorf("%w: %s", ErrForbidden, scope))
			return
		}
		ctx := context.WithValue(r.Context(), principalKey{}, p)
		if p.Name != "" {
			ctx = agentturn.ContextWithTrigger(ctx, agentturn.Trigger{Kind: "control", Ref: p.Name})
		}
		next(w, r.WithContext(ctx), p)
	}
}

func (h *handler) info(w http.ResponseWriter, _ *http.Request, _ Principal) {
	writeJSON(w, http.StatusOK, struct {
		Protocol string `json:"protocol"`
	}{Protocol})
}

func (h *handler) state(w http.ResponseWriter, _ *http.Request, _ Principal) {
	s, err := stateOut(h.c.State())
	if err != nil {
		h.writeFailure(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, s)
}

// runReply is Prompt's and Resume's answer: how the run ended and the
// error it returned, either or both.
type runReply struct {
	End *wireRunEnd `json:"end,omitempty"`
	Err *wireError  `json:"error,omitempty"`
}

func (h *handler) prompt(w http.ResponseWriter, r *http.Request, p Principal) {
	var req struct {
		Items   json.RawMessage `json:"items"`
		Trigger *wireTrigger    `json:"trigger"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	r, ok := h.claim(w, r, p, req.Trigger)
	if !ok {
		return
	}
	items, err := itemsIn(req.Items)
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, err)
		return
	}
	h.writeRun(w, func() (*agentturn.RunEnd, error) { return h.c.Prompt(context.WithoutCancel(r.Context()), items...) })
}

func (h *handler) resume(w http.ResponseWriter, r *http.Request, p Principal) {
	var req struct {
		Answers []wireAnswer `json:"answers"`
		Trigger *wireTrigger `json:"trigger"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	r, ok := h.claim(w, r, p, req.Trigger)
	if !ok {
		return
	}
	answers, err := answersIn(req.Answers)
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, err)
		return
	}
	if !h.mayChoose(p) {
		for i := range answers {
			answers[i].By = byHuman
		}
	}
	for _, a := range answers {
		if err := knownDecider(a.By); err != nil {
			h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: resume: %w", err))
			return
		}
	}
	h.writeRun(w, func() (*agentturn.RunEnd, error) { return h.c.Resume(context.WithoutCancel(r.Context()), answers...) })
}

// claim puts on r's context the trigger the client claims, when the
// host lets p claim one ([WithTriggerClaims]): its members stand over
// the ones guard put there, which fill the kind and the ref it leaves
// out. Anyone else's claim is not recorded. A claim the format cannot
// write is refused, and claim has answered and returns false.
func (h *handler) claim(w http.ResponseWriter, r *http.Request, p Principal, claimed *wireTrigger) (*http.Request, bool) {
	t, ok, err := h.claimed(p, claimed, agentturn.TriggerFromContext(r.Context()))
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: trigger: %w", err))
		return nil, false
	}
	if !ok {
		return r, true
	}
	return r.WithContext(agentturn.ContextWithTrigger(r.Context(), t)), true
}

// claimed is the trigger a client claims, filled from base where it
// leaves the kind or the ref out, and true when the host lets p claim
// one ([WithTriggerClaims]); false for no claim or one not recorded.
// A claim the format cannot write is an error.
func (h *handler) claimed(p Principal, claimed *wireTrigger, base agentturn.Trigger) (agentturn.Trigger, bool, error) {
	t := triggerIn(claimed)
	if t.IsZero() || h.claims == "" || !p.Has(h.claims) {
		return agentturn.Trigger{}, false, nil
	}
	if t.Kind == "" {
		t.Kind = base.Kind
	}
	if t.Ref == "" {
		t.Ref = base.Ref
	}
	if err := t.Validate(); err != nil {
		return agentturn.Trigger{}, false, err
	}
	return t, true, nil
}

// mayChoose reports whether p may say who decided its answers
// ([WithChosenBy]).
func (h *handler) mayChoose(p Principal) bool {
	return h.chosenBy != "" && p.Has(h.chosenBy)
}

// knownDecider refuses a decider the session format does not know; an
// empty one names nobody.
func knownDecider(by string) error {
	switch by {
	case "", agenttool.ByHuman, agenttool.ByPolicy, agenttool.ByAgent:
		return nil
	}
	return fmt.Errorf("unknown decider %q: an answer is by human, policy or agent, or names nobody", by)
}

func (h *handler) writeRun(w http.ResponseWriter, run func() (*agentturn.RunEnd, error)) {
	end, err := run()
	out := runReply{Err: errorOut(err)}
	if end != nil {
		we, merr := runEndOut(end)
		if merr != nil {
			h.writeFailure(w, http.StatusInternalServerError, merr)
			return
		}
		out.End = &we
	}
	writeJSON(w, http.StatusOK, out)
}

// errReply is the answer of a method that returns only an error.
type errReply struct {
	Err *wireError `json:"error,omitempty"`
}

func (h *handler) queue(w http.ResponseWriter, r *http.Request, p Principal) {
	var req struct {
		Mode    string          `json:"mode"`
		Items   json.RawMessage `json:"items"`
		Trigger *wireTrigger    `json:"trigger"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	switch agentturn.QueueMode(req.Mode) {
	case agentturn.QueueSteer, agentturn.QueueFollowUp:
	default:
		// The agent takes any other mode as a follow-up; a client's
		// typo is refused here rather than quietly becoming one.
		h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: queue: unknown mode %q", req.Mode))
		return
	}
	items, err := itemsIn(req.Items)
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, err)
		return
	}
	r, ok := h.claim(w, r, p, req.Trigger)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, errReply{errorOut(h.c.Queue(r.Context(), agentturn.QueueMode(req.Mode), items...))})
}

// deliverReply is Deliver's answer: whether the items joined the run
// in flight, the end of a run the delivery started or of the run that
// took them and ended before a model call saw them, and the error.
type deliverReply struct {
	Joined bool        `json:"joined"`
	End    *wireRunEnd `json:"end,omitempty"`
	Err    *wireError  `json:"error,omitempty"`
}

// deliver serves agentturn.Deliverer, which c offers or not: a remote
// party cannot tell from /queue and /state whether a run will still
// take a steer, and a delivery says. It runs on the request's context
// with its cancellation lifted, as a prompt does, since a run it
// starts goes on when the client goes away.
func (h *handler) deliver(w http.ResponseWriter, r *http.Request, p Principal) {
	d, ok := h.c.(agentturn.Deliverer)
	if !ok {
		h.writeFailure(w, http.StatusNotImplemented, ErrNoDelivery)
		return
	}
	var req struct {
		Items   json.RawMessage `json:"items"`
		Trigger *wireTrigger    `json:"trigger"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	items, err := itemsIn(req.Items)
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, err)
		return
	}
	r, ok = h.claim(w, r, p, req.Trigger)
	if !ok {
		return
	}
	joined, end, err := d.Deliver(context.WithoutCancel(r.Context()), items...)
	out := deliverReply{Joined: joined, Err: errorOut(err)}
	if end != nil {
		we, merr := runEndOut(end)
		if merr != nil {
			h.writeFailure(w, http.StatusInternalServerError, merr)
			return
		}
		out.End = &we
	}
	writeJSON(w, http.StatusOK, out)
}

// acceptReply is the first value POST /accept answers with: the items
// are queued, or the error that says why none was. The outcome follows
// as a [deliverReply] once the agent has settled the delivery.
type acceptReply struct {
	Accepted bool       `json:"accepted"`
	Err      *wireError `json:"error,omitempty"`
}

// accept serves agentturn.Accepter, which c offers or not: the two
// steps of a delivery in one response, two JSON values. The first says
// the items are queued, or why not, and is written as soon as the agent
// has them; the second is the delivery's outcome, once it is settled.
// The agent settles it whether or not the response is still read: it
// runs on the request's context with its cancellation lifted, and a
// client that goes away stops only the wait.
func (h *handler) accept(w http.ResponseWriter, r *http.Request, p Principal) {
	acc, ok := h.c.(agentturn.Accepter)
	if !ok {
		h.writeFailure(w, http.StatusNotImplemented, ErrNoDelivery)
		return
	}
	flush := flusherOf(w)
	if flush == nil {
		h.writeFailure(w, http.StatusInternalServerError, errors.New("control: the response cannot stream"))
		return
	}
	var req struct {
		Items   json.RawMessage `json:"items"`
		Trigger *wireTrigger    `json:"trigger"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	items, err := itemsIn(req.Items)
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, err)
		return
	}
	r, ok = h.claim(w, r, p, req.Trigger)
	if !ok {
		return
	}
	d, err := acc.Accept(context.WithoutCancel(r.Context()), items...)
	if err != nil {
		writeJSON(w, http.StatusOK, acceptReply{Err: errorOut(err)})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	if enc.Encode(acceptReply{Accepted: true}) != nil {
		return
	}
	flush()
	joined, end, err := d.Wait(r.Context())
	if r.Context().Err() != nil {
		// The client went away; the agent settles the delivery anyway.
		return
	}
	out := deliverReply{Joined: joined, Err: errorOut(err)}
	if end != nil {
		we, merr := runEndOut(end)
		if merr != nil {
			out.Err = errorOut(merr)
		} else {
			out.End = &we
		}
	}
	_ = enc.Encode(out)
}

func (h *handler) abort(w http.ResponseWriter, _ *http.Request, _ Principal) {
	h.c.Abort()
	writeJSON(w, http.StatusOK, errReply{})
}

// dropReply is DropQueued's answer: the items the queues held, and the
// error.
type dropReply struct {
	Items json.RawMessage `json:"items,omitempty"`
	Err   *wireError      `json:"error,omitempty"`
}

// drop serves agentturn.Dropper, which c offers or not, under the scope
// that queues: whoever may queue input may withdraw it, so a remote
// front's cancel can clear the input queued behind the run it aborts,
// which /abort leaves for the next run. A host that records serves
// agentturn/session's RecordedControl, which records the drop before
// it answers, so a resumed session does not hand the input back.
func (h *handler) drop(w http.ResponseWriter, r *http.Request, _ Principal) {
	d, ok := h.c.(agentturn.Dropper)
	if !ok {
		h.writeFailure(w, http.StatusNotImplemented, agentturn.ErrNoDrop)
		return
	}
	items, err := d.DropQueued(r.Context())
	out := dropReply{Err: errorOut(err)}
	if len(items) > 0 {
		raw, merr := itemsOut(items)
		if merr != nil {
			h.writeFailure(w, http.StatusInternalServerError, merr)
			return
		}
		out.Items = raw
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handler) reply(w http.ResponseWriter, r *http.Request, p Principal) {
	var req struct {
		ID       string           `json:"id"`
		Answer   wireElicitAnswer `json:"answer"`
		Answerer *wireTrigger     `json:"answerer"`
	}
	if !h.decode(w, r, &req) {
		return
	}
	a := elicitAnswerIn(&req.Answer)
	switch a.Action {
	case agenttool.ActionAccept, agenttool.ActionDecline, agenttool.ActionCancel:
	default:
		h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: reply: unknown action %q", a.Action))
		return
	}
	// Who decided is a person's unless the host lets this principal
	// say, as for Resume.
	if !h.mayChoose(p) {
		a.By = byHuman
	}
	if err := knownDecider(a.By); err != nil {
		h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: reply: %w", err))
		return
	}
	// The principal is who answered, as a run it starts names it, or
	// who it claims answered when the host lets it claim
	// ([WithTriggerClaims]): a person at a terminal claims human.
	ctx := r.Context()
	var by agentturn.Trigger
	if p.Name != "" {
		by = agentturn.Trigger{Kind: "control", Ref: p.Name}
	}
	claim, ok, err := h.claimed(p, req.Answerer, by)
	if err != nil {
		h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: reply: answerer: %w", err))
		return
	}
	if ok {
		by = claim
	}
	if !by.IsZero() {
		ctx = agentturn.ContextWithAnswerer(ctx, by)
	}
	writeJSON(w, http.StatusOK, errReply{errorOut(h.c.Reply(ctx, req.ID, *a))})
}

type commandInfo struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Schema      json.RawMessage `json:"schema,omitempty"`
}

func (h *handler) listCommands(w http.ResponseWriter, _ *http.Request, _ Principal) {
	out := make([]commandInfo, 0, len(h.commands))
	for name, c := range h.commands {
		out = append(out, commandInfo{Name: name, Description: c.Description, Schema: c.Schema})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	writeJSON(w, http.StatusOK, out)
}

type commandReply struct {
	Result json.RawMessage `json:"result,omitempty"`
	Err    *wireError      `json:"error,omitempty"`
}

func (h *handler) runCommand(w http.ResponseWriter, r *http.Request, _ Principal) {
	name := r.PathValue("name")
	c, ok := h.commands[name]
	if !ok || c.Run == nil {
		h.writeFailure(w, http.StatusNotFound, fmt.Errorf("%w: %q", ErrUnknownCommand, name))
		return
	}
	var args json.RawMessage
	if !h.decode(w, r, &args) {
		return
	}
	res, err := c.Run(r.Context(), args)
	if err == nil && len(res) > 0 && !json.Valid(res) {
		err = fmt.Errorf("control: command %q returned a result that is not JSON", name)
	}
	if err != nil {
		res = nil
	}
	writeJSON(w, http.StatusOK, commandReply{Result: res, Err: errorOut(err)})
}

// decode reads r's body as JSON into v, bounded; on failure it has
// answered and returns false. An empty body leaves v as it is.
func (h *handler) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.maxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			h.writeFailure(w, http.StatusRequestEntityTooLarge, fmt.Errorf("control: request body over %d bytes", h.maxBody))
			return false
		}
		h.writeFailure(w, http.StatusBadRequest, err)
		return false
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return true
	}
	if err := json.Unmarshal(body, v); err != nil {
		h.writeFailure(w, http.StatusBadRequest, fmt.Errorf("control: request body: %w", err))
		return false
	}
	return true
}

// flusherOf returns what flushes w, found as http.ResponseController
// finds it: w itself, or what a middleware's writer unwraps to, since
// a logging or metrics wrapper rarely implements Flush. nil when
// nothing along the chain can.
func flusherOf(w http.ResponseWriter) func() {
	for {
		switch f := w.(type) {
		case interface{ FlushError() error }:
			return func() { _ = f.FlushError() }
		case http.Flusher:
			return f.Flush
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return nil
		}
		w = u.Unwrap()
	}
}

// events serves Subscribe as a server-sent event stream.
func (h *handler) events(w http.ResponseWriter, r *http.Request, _ Principal) {
	flush := flusherOf(w)
	if flush == nil {
		h.writeFailure(w, http.StatusInternalServerError, errors.New("control: the response cannot stream"))
		return
	}
	frames := make(chan []byte, h.buffer)
	behind := make(chan struct{})
	var once sync.Once
	// The subscriber runs on the agent's delivery path: it writes the
	// event out (a copy, so a live item it holds can change after) and
	// returns, and a stream too far behind is cut rather than waited on.
	unsubscribe := h.c.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		data, err := MarshalEvent(ev)
		if err != nil {
			data, _ = json.Marshal(struct {
				Type      string     `json:"type"`
				EventType string     `json:"event_type"`
				Err       *wireError `json:"error"`
			}{"codec_error", ev.EventType(), errorOut(err)})
		}
		select {
		case frames <- data:
		default:
			once.Do(func() { close(behind) })
		}
		return nil
	})
	defer unsubscribe()

	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if writeFrame(w, "ready", []byte("{}")) != nil {
		return
	}
	flush()

	// drain writes what else is queued, without waiting for more.
	drain := func() bool {
		for {
			select {
			case data := <-frames:
				if writeFrame(w, "", data) != nil {
					return false
				}
			default:
				return true
			}
		}
	}
	ping := time.NewTicker(h.ping)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-behind:
			// Send what was queued before the cut, then say so.
			if !drain() {
				return
			}
			_ = writeFrame(w, "overflow", []byte(`{"message":"the stream fell too far behind the agent; catch up from the record and subscribe again"}`))
			flush()
			return
		case data := <-frames:
			if writeFrame(w, "", data) != nil || !drain() {
				return
			}
			flush()
		case <-ping.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flush()
		}
	}
}

// writeFrame writes one server-sent event: data is one line of JSON.
func writeFrame(w io.Writer, event string, data []byte) error {
	var b strings.Builder
	if event != "" {
		b.WriteString("event: ")
		b.WriteString(event)
		b.WriteByte('\n')
	}
	b.WriteString("data: ")
	b.Write(data)
	b.WriteString("\n\n")
	_, err := io.WriteString(w, b.String())
	return err
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		status = http.StatusInternalServerError
		data, _ = json.Marshal(errReply{errorOut(err)})
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// writeFailure answers err with status, with the challenge on a 401.
func (h *handler) writeFailure(w http.ResponseWriter, status int, err error) {
	if status == http.StatusUnauthorized && h.challenge != "" {
		w.Header().Set("WWW-Authenticate", h.challenge)
	}
	writeJSON(w, status, errReply{errorOut(err)})
}
