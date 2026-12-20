package a2amcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpserver"
	"github.com/ChristopherDavenport/agentturn"
	a2atool "github.com/ChristopherDavenport/agentturn/tools/a2a"
	"github.com/ChristopherDavenport/openresponses"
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
//   - Reports, when on, are visible to every client of the server.
//   - A Streamable HTTP session that is never closed keeps its
//     conversation scope and the goroutine that waits for its end.
//   - A conversation label is not reset when the agent has dropped its
//     context.
//   - An agent's own cancel of its task ends as an error result, not as a
//     cancelled task, and the artifacts of that task are not carried.
//   - The local-task wrapping goes when mcpserver serves a tool's own task.
//
// The local-task wrapping goes when mcpserver adopts a tool's own task:
// it answers tasks/get and tasks/cancel only for tasks it started itself,
// through the [agenttool.Tasks] on the call's context (its LocalTasks),
// and the A2A tool's own handle, the remote task, is unknown to it
// (mcpserver tasks.go lookup). So the bridge starts a task there that
// follows the remote one and cancels it when it is cancelled.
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
type reports struct{ t *mcpserver.EventType }

func (r reports) Emit(_ context.Context, ev agenttool.EventOccurrence) error {
	if ev.Name != a2atool.ReportEvent {
		return nil
	}
	return r.t.Emit(mcpserver.Event{ID: ev.ID, Time: ev.Time, Data: ev.Data})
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
		ctx = agenttool.ContextWithEvents(ctx, reports{s.events})
	}
	res, err := s.Tool.Execute(ctx, call)
	remote := res.Task
	if err != nil || remote == nil {
		late.set(nil)
		return res, err
	}
	tasks, ok := agenttool.TasksFrom(ctx)
	if !ok {
		late.set(nil)
		return res, nil
	}
	local, err := tasks.Start(ctx, func(ctx context.Context) (agenttool.Result, error) {
		// A question the agent asks from here on is the task's to ask.
		ask, _ := agenttool.ElicitorFrom(ctx)
		late.set(ask)
		return follow(ctx, s.Name(), remote)
	})
	if err != nil {
		late.set(nil)
		_ = remote.Cancel(context.WithoutCancel(ctx))
		out := res.Output.Text
		if out != "" {
			out += "\n\n"
		}
		out += "[the agent's task could not be kept as a task here and was cancelled: " + err.Error() + "]"
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: out}, IsError: true}, nil
	}
	res.Task = local
	return res, nil
}

// follow is the work of the local task: it ends as the remote task ends.
// agenttool maps a task function's return to a status by the function's
// context alone (agenttool/task.go:482-484): a cancelled context is
// cancelled, a returned error is a completed task whose result is an
// error result (:485-493), a panic is failed (:480-481). So the local
// task is cancelled when it is cancelled, and a remote that ended
// cancelled on its own, which tools/a2a reports as failed (tasks.go:76-78)
// with its error saying so, ends as an error result and not as failed.
func follow(ctx context.Context, name string, remote agenttool.Task) (agenttool.Result, error) {
	select {
	case <-remote.Done():
	case <-ctx.Done():
		_ = remote.Cancel(context.WithoutCancel(ctx))
		select {
		case <-remote.Done():
		case <-time.After(10 * time.Second):
		}
		return agenttool.Result{}, ctx.Err()
	}
	st, err := remote.State(ctx)
	if err != nil {
		return agenttool.Result{}, fmt.Errorf("a2amcp: the agent's task ended and its state could not be read: %w", err)
	}
	switch {
	case errors.Is(st.Err, a2atool.ErrAgentCanceled):
		// Said so a model can tell it from a cancel of its own.
		prefix := strings.TrimSuffix(st.Err.Error(), a2atool.ErrAgentCanceled.Error())
		return agenttool.Result{}, fmt.Errorf("%sagent %q cancelled its own task; this was not a cancel from here", prefix, name)
	case st.Result != nil:
		return *st.Result, st.Err
	case st.Err != nil:
		return agenttool.Result{}, st.Err
	}
	return agenttool.Result{}, fmt.Errorf("a2amcp: the agent's task ended %s", st.Status)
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
	// The limit, in plain words: every client of this server can poll every
	// agent's reports, whoever made the call, because mcpserver cannot yet
	// tell a poll's session. Turn it on only for a server with one caller,
	// such as stdio or in memory, until events can be scoped to a session.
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
	var typ *mcpserver.EventType
	if o.Reports {
		ev, err := mcpserver.AddEvents(s, mcpserver.EventsOptions{})
		if err != nil {
			return nil, err
		}
		typ, err = ev.Register(mcpserver.EventDef{
			Name:          a2atool.ReportEvent,
			Description:   "A held A2A task's further answer, while it still waits on background work of its agent.",
			EmitOnly:      true,
			Delivery:      []string{mcpserver.DeliveryPoll},
			PayloadSchema: json.RawMessage(reportSchema),
		})
		if err != nil {
			return nil, err
		}
	}
	askWithin := o.AskWithin
	if askWithin <= 0 {
		askWithin = DefaultAskWithin
	}
	sc := &scopes{tools: tools}
	if scopesHook != nil {
		scopesHook(sc)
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
