package a2amcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpserver"
	"github.com/ChristopherDavenport/agentturn"
	a2atool "github.com/ChristopherDavenport/agentturn/tools/a2a"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// answerSchema is the form a question is asked with: one free-text field.
const answerSchema = `{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}`

// Tool is the A2A agent behind client as a tool whose questions are asked
// of whoever called it: a task that enters input-required is put to the
// elicitor on the call's context ([agenttool.ElicitorFrom]), as a form
// with one free-text field, and an accepted answer is sent to the agent
// as one text part. With no elicitor, or when the caller declines or
// cancels, the call ends input-required as it would without a hook
// ([agentturn.ErrInputRequired]). opts come after the hook, so a caller's
// [a2atool.WithInputRequired] replaces it.
//
// The result is the tools/a2a tool itself, so a harness that calls it in
// process gets what tools/a2a gives it: its own task handle, whose ID is
// the A2A task's, and, for a question asked after the call handed the task
// back, a task that ends input-required. Only [NewServer] wraps the tool,
// to serve a held task as an MCP task, and the questions of a handed task
// go through that task.
func Tool(client *a2aclient.Client, card *a2a.AgentCard, opts ...a2atool.Option) agenttool.Tool {
	all := append([]a2atool.Option{a2atool.WithInputRequiredAfterHandOff(), a2atool.WithInputRequired(elicit)}, opts...)
	return a2atool.New(client, card, all...)
}

// served is a tool as one server serves it. Nothing here changes the
// tool: a value given to two servers is two served values, each with its
// own event type.
//
// Known limits:
//   - A Streamable HTTP session that is never closed keeps its
//     conversation scope and the goroutine that waits for its end.
//   - A client that reconnects gets a new session and so a new scope: it
//     no longer receives the reports of a task it started before; the task
//     itself stays readable by its id.
//   - A conversation label is not reset when the agent has dropped its
//     context.
//   - An agent's own cancel of its task ends as an error result, not as a
//     cancelled task, and the artifacts of that task are not carried.
//
// The A2A task a call hands back is handed on as the tool's own, for
// mcpserver to adopt under a fresh id; [asking] adds the questions.
type served struct {
	agenttool.Tool
	events    *mcpserver.EventType
	askWithin time.Duration
	scopes    *scopes
}

// scopesHook, set by a test, is given each server's scopes.
var scopesHook func(*scopes)

// scopes gives each session of one server a conversation scope of its
// own: 128 random bits, made when the server first sees the session and
// dropped when the session ends, so nothing a later session could meet
// outlives the session it was made for. The session's own id or pointer is
// never the scope: the pointer is unique only while the session lives
// (mcpserver/mcp.go:320-325).
type scopes struct {
	mu    sync.Mutex
	byses map[*sdk.ServerSession]string
	tools []agenttool.Tool
}

func (r *scopes) of(s *sdk.ServerSession) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id, ok := r.byses[s]; ok {
		return id
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("a2amcp: no randomness: " + err.Error())
	}
	id := hex.EncodeToString(b[:])
	if r.byses == nil {
		r.byses = map[*sdk.ServerSession]string{}
	}
	r.byses[s] = id
	// Wait returns once the connection is closed, by either side
	// (go-sdk mcp/server.go ServerSession.Wait).
	go func() {
		_ = s.Wait()
		r.mu.Lock()
		delete(r.byses, s)
		r.mu.Unlock()
		for _, tl := range r.tools {
			a2atool.ForgetConversationScope(tl, id)
		}
	}()
	return id
}

// count is how many sessions hold a scope; for a test.
func (r *scopes) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.byses)
}

// Sequential keeps the tool's own answer.
func (s *served) Sequential() bool { return agenttool.IsSequential(s.Tool) }

// reports is the sink a served tool's further answers go to: the server's
// event type.
type reports struct {
	t      *mcpserver.EventType
	scopes *scopes
}

// scopeMeta is the _meta key of a report under which it carries the scope
// of the session whose call it belongs to; Match reads it and Transform
// removes it, so a client never sees it.
const scopeMeta = "io.github.christopherdavenport.agentturn/a2amcp-scope"

func (r reports) Emit(ctx context.Context, ev agenttool.EventOccurrence) error {
	if ev.Name != a2atool.ReportEvent {
		return nil
	}
	session, ok := mcpserver.SessionFrom(ctx)
	if !ok {
		return nil // a report no session's call made has no reader
	}
	return r.t.Emit(mcpserver.Event{ID: ev.ID, Time: ev.Time, Data: ev.Data, Meta: map[string]any{scopeMeta: r.scopes.of(session)}})
}

func (reports) Gap(context.Context, string) error { return nil }

func (s *served) Execute(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
	late := &lateAsker{within: s.askWithin}
	ctx = context.WithValue(ctx, lateKey{}, late)
	// The conversations a caller names are that caller's: the MCP session.
	if session, ok := mcpserver.SessionFrom(ctx); ok {
		ctx = a2atool.ContextWithConversationScope(ctx, s.scopes.of(session))
	}
	if _, ok := agenttool.EventsFrom(ctx); !ok && s.events != nil {
		// mcpserver puts no sink on a call's context, so the tool's
		// reports have nowhere to go until this one.
		ctx = agenttool.ContextWithEvents(ctx, reports{s.events, s.scopes})
	}
	res, err := s.Tool.Execute(ctx, call)
	remote := res.Task
	if err != nil || remote == nil {
		late.set(nil)
		return res, err
	}
	if _, ok := agenttool.TasksFrom(ctx); !ok {
		late.set(nil)
		return res, nil
	}
	at := &asking{Task: remote, name: s.Name(), waiting: map[string]chan agenttool.Answer{}, questions: map[string]agenttool.Elicitation{}}
	late.set(at.ask)
	res.Task = at
	return res, nil
}

// asking is the A2A task handed back as the tool's own task, for mcpserver
// to adopt under a fresh id. It adds to the remote task what a task of
// ours must carry that the A2A one does not: the questions the agent asks
// after the hand-off, in State, answered through Answer (tasks/update),
// and an agent's own cancel of its task read as what it is.
type asking struct {
	agenttool.Task
	name string

	mu        sync.Mutex
	n         int
	waiting   map[string]chan agenttool.Answer
	questions map[string]agenttool.Elicitation
}

// ask is the elicitor a question after hand-off goes to: it shows in State
// as a question and returns when Answer gives it an answer.
func (a *asking) ask(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
	ch := make(chan agenttool.Answer, 1)
	a.mu.Lock()
	a.n++
	key := "q" + strconv.Itoa(a.n)
	a.waiting[key], a.questions[key] = ch, q
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.waiting, key)
		delete(a.questions, key)
		a.mu.Unlock()
	}()
	select {
	case ans := <-ch:
		return ans, nil
	case <-ctx.Done():
		return agenttool.Answer{Action: agenttool.ActionCancel}, ctx.Err()
	}
}

// Answer implements [agenttool.TaskAnswerer]; an answer to a key not
// outstanding is ignored.
func (a *asking) Answer(_ context.Context, key string, ans agenttool.Answer) error {
	a.mu.Lock()
	ch, ok := a.waiting[key]
	delete(a.waiting, key)
	a.mu.Unlock()
	if ok {
		ch <- ans
	}
	return nil
}

// State is the remote task's, with the questions outstanding while it
// works, and an agent's own cancel as an error result that names the
// agent: agenttool has a cancelled task only for a cancel from here, and
// tools/a2a reports the agent's as failed with [a2atool.ErrAgentCanceled].
func (a *asking) State(ctx context.Context) (agenttool.TaskState, error) {
	st, err := a.Task.State(ctx)
	if err != nil {
		return st, fmt.Errorf("a2amcp: the agent's task state could not be read: %w", err)
	}
	if errors.Is(st.Err, a2atool.ErrAgentCanceled) {
		// Completed with an error result, where the raw remote task is Failed, on purpose: only mcpserver reads this State.
		prefix := strings.TrimSuffix(st.Err.Error(), a2atool.ErrAgentCanceled.Error())
		e := fmt.Errorf("%sagent %q cancelled its own task; this was not a cancel from here", prefix, a.name)
		r := agenttool.ErrorResult(e)
		st.Status, st.Result, st.Err, st.Message = agenttool.TaskCompleted, &r, e, ""
		return st, nil
	}
	if st.Status == agenttool.TaskWorking {
		a.mu.Lock()
		if len(a.questions) > 0 {
			st.Questions = maps.Clone(a.questions)
			st.Status = agenttool.TaskInputRequired
		}
		a.mu.Unlock()
	}
	return st, nil
}

// lateAsker holds the elicitor of the MCP task a call became, for the
// questions the agent asks after the call returned: the call's own
// elicitor has gone with the call, and the task's carries the question
// through tasks/get and tasks/update. A question that the hook is told is
// the handed call's ([a2atool.TaskInfo.Handed]) waits for ready and is
// never put to the call's elicitor.
type lateAsker struct {
	// within is how long a question waits for the client's answer.
	within time.Duration
	mu     sync.Mutex
	ask    agenttool.Elicitor
	once   sync.Once
	init   sync.Once
	ready  chan struct{}
}

type lateKey struct{}

func (l *lateAsker) chanReady() chan struct{} {
	l.init.Do(func() { l.ready = make(chan struct{}) })
	return l.ready
}

// set gives the task's elicitor, nil for none, and releases the questions
// waiting for it. Only the first call counts.
func (l *lateAsker) set(ask agenttool.Elicitor) {
	l.once.Do(func() {
		l.mu.Lock()
		l.ask = ask
		l.mu.Unlock()
		close(l.chanReady())
	})
}

// wait returns the task's elicitor once the task has one (nil for none).
func (l *lateAsker) wait(ctx context.Context) (agenttool.Elicitor, error) {
	select {
	case <-l.chanReady():
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ask, nil
}

// elicit puts the agent's question to the task's elicitor once the call
// has become a task, and before to the call's.
func elicit(ctx context.Context, info a2atool.TaskInfo, question *a2a.Message) ([]a2a.Part, error) {
	var ask agenttool.Elicitor
	if info.Handed {
		// A task handed back to a harness that is not a server of ours
		// has nobody to ask: the call's elicitor went with the call.
		l, ok := ctx.Value(lateKey{}).(*lateAsker)
		if !ok {
			return nil, agentturn.ErrInputRequired
		}
		var err error
		if ask, err = l.wait(ctx); err != nil {
			return nil, err
		}
	} else {
		ask, _ = agenttool.ElicitorFrom(ctx)
	}
	if ask == nil {
		return nil, agentturn.ErrInputRequired
	}
	var texts []string
	if question != nil {
		for _, p := range question.Parts {
			if t, ok := p.(a2a.TextPart); ok {
				texts = append(texts, t.Text)
			}
		}
	}
	if info.Handed {
		if l, ok := ctx.Value(lateKey{}).(*lateAsker); ok && l.within > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, l.within)
			defer cancel()
		}
	}
	ans, err := ask(ctx, agenttool.Elicitation{Message: strings.Join(texts, "\n"), Schema: json.RawMessage(answerSchema)})
	if err != nil {
		if info.Handed && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			// Nobody answered in time: the task ends saying what it
			// waits on.
			return nil, agentturn.ErrInputRequired
		}
		return nil, err
	}
	if ans.Action != agenttool.ActionAccept {
		return nil, agentturn.ErrInputRequired
	}
	var v struct {
		Answer string `json:"answer"`
	}
	if err := json.Unmarshal(ans.Content, &v); err != nil {
		return nil, err
	}
	return []a2a.Part{a2a.TextPart{Text: v.Answer}}, nil
}

// reportSchema is the payload of a report ([a2atool.ReportEvent]); the
// members after the three required are the report's optional ones.
const reportSchema = `{"type":"object","properties":{` +
	`"agent":{"type":"string"},"task":{"type":"string"},"text":{"type":"string"},` +
	`"text_cut":{"type":"object"},"context_id":{"type":"string"},"state":{"type":"string"},` +
	`"message_id":{"type":"string"},"artifacts":{"type":"array","items":{"type":"object"}}},` +
	`"required":["agent","task","text"],"additionalProperties":true}`

// Options are what NewServer takes of the server.
type Options struct {
	// TaskTTL is how long an ended task is kept; zero is the mcpserver
	// default.
	TaskTTL time.Duration
	// PollInterval is the interval the server asks clients to poll a
	// task at; zero is the mcpserver default.
	PollInterval time.Duration
	// Instructions is the server's guidance for whoever uses it.
	Instructions string
	// AskWithin is how long a question the agent asks after its task was
	// handed back waits for the client's answer through the task; after
	// it the question is given up and the task ends saying what it waits
	// on. Zero is [DefaultAskWithin].
	AskWithin time.Duration
	// Reports serves the further answers of a held task as events. An
	// agent whose task is held open for background work may answer again
	// before the task ends; with Reports on, each such answer is emitted
	// as an [a2atool.ReportEvent] on an emit-only, pollable event type, so
	// a client reads it at once. Off (the default) no event type is served
	// and the answers are in the task's final result alone: with reports
	// off a held agent's further answers are all in the final result; with
	// them on the final result holds only the text since the last report.
	//
	// A client polls only the reports of calls its own session made.
	Reports bool
}

// DefaultAskWithin is [Options.AskWithin] when it is zero.
const DefaultAskWithin = 30 * time.Minute

// NewServer serves each tool over MCP. Tasks are always on: a call whose
// tool hands back a task is answered with an MCP task, and a question the
// tool asks reaches the client as an elicitation. Reports are served only
// with [Options.Reports]: then the server also serves one emit-only,
// pollable event type, [a2atool.ReportEvent], on which each tool emits the
// further answers of a held task. Without it no events are served.
func NewServer(name, version string, o Options, tools ...agenttool.Tool) (*sdk.Server, error) {
	mo := mcpserver.Options{Instructions: o.Instructions}
	s, err := mo.NewServer(name, version)
	if err != nil {
		return nil, err
	}
	if _, err := mcpserver.AddTasks(s, mcpserver.TasksOptions{TTL: o.TaskTTL, PollInterval: o.PollInterval}); err != nil {
		return nil, err
	}
	sc := &scopes{tools: tools}
	if scopesHook != nil {
		scopesHook(sc)
	}
	var typ *mcpserver.EventType
	if o.Reports {
		ev, err := mcpserver.AddEvents(s, mcpserver.EventsOptions{
			// A client polls only the reports of calls its own session
			// made: its principal is the session's scope.
			PrincipalOf: func(_ context.Context, _ *sdk.RequestExtra, session *sdk.ServerSession) string {
				if session == nil {
					return ""
				}
				return sc.of(session)
			},
		})
		if err != nil {
			return nil, err
		}
		typ, err = ev.Register(mcpserver.EventDef{
			Name:          a2atool.ReportEvent,
			Description:   "A held A2A task's further answer, while it still waits on background work of its agent.",
			EmitOnly:      true,
			Delivery:      []string{mcpserver.DeliveryPoll},
			PayloadSchema: json.RawMessage(reportSchema),
			Match: func(c mcpserver.EventContext, ev mcpserver.Event, _ json.RawMessage) bool {
				scope, _ := ev.Meta[scopeMeta].(string)
				return c.Principal != "" && scope == c.Principal
			},
			Transform: func(_ mcpserver.EventContext, ev mcpserver.Event, _ json.RawMessage) (mcpserver.Event, error) {
				meta := maps.Clone(ev.Meta)
				delete(meta, scopeMeta)
				if len(meta) == 0 {
					meta = nil
				}
				ev.Meta = meta
				return ev, nil
			},
		})
		if err != nil {
			return nil, err
		}
	}
	askWithin := o.AskWithin
	if askWithin <= 0 {
		askWithin = DefaultAskWithin
	}
	wrapped := make([]agenttool.Tool, len(tools))
	for i, tl := range tools {
		wrapped[i] = &served{Tool: tl, events: typ, askWithin: askWithin, scopes: sc}
	}
	if err := mo.AddTools(s, wrapped...); err != nil {
		return nil, err
	}
	return s, nil
}
