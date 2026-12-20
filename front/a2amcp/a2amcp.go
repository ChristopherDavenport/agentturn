package a2amcp

import (
	"context"
	"encoding/json"
	"fmt"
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
func Tool(client *a2aclient.Client, card *a2a.AgentCard, opts ...a2atool.Option) agenttool.Tool {
	all := append([]a2atool.Option{a2atool.WithInputRequired(elicit)}, opts...)
	all = append([]a2atool.Option{a2atool.WithInputRequiredAfterHandOff()}, all...)
	return &adopting{Tool: a2atool.New(client, card, all...)}
}

// adopting hands a held A2A task back as a task of the server's own.
// mcpserver answers tasks/get and tasks/cancel only for tasks it started
// itself, through the [agenttool.Tasks] on the call's context (its
// LocalTasks); the A2A tool's own handle, which is the remote task, is
// unknown to it (mcpserver tasks.go lookup), so the bridge starts a task
// there that follows the remote one and cancels it when it is cancelled.
type adopting struct {
	agenttool.Tool

	mu     sync.Mutex
	events *mcpserver.EventType
}

// setEvents gives the tool the event type its reports are emitted to,
// once a server serves it.
func (a *adopting) setEvents(t *mcpserver.EventType) {
	a.mu.Lock()
	a.events = t
	a.mu.Unlock()
}

// reports is the sink a served tool's further answers go to: the server's
// event type, whose events one server's clients all poll.
type reports struct{ t *mcpserver.EventType }

func (r reports) Emit(_ context.Context, ev agenttool.EventOccurrence) error {
	if ev.Name != a2atool.ReportEvent {
		return nil
	}
	return r.t.Emit(mcpserver.Event{ID: ev.ID, Time: ev.Time, Data: ev.Data})
}

func (reports) Gap(context.Context, string) error { return nil }

func (a *adopting) Execute(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
	late := &lateAsker{}
	ctx = context.WithValue(ctx, lateKey{}, late)
	a.mu.Lock()
	events := a.events
	a.mu.Unlock()
	if events != nil {
		// mcpserver puts no sink on a call's context, so a served tool's
		// reports have nowhere to go until this one; a tool used without
		// NewServer is left as it was.
		ctx = agenttool.ContextWithEvents(ctx, reports{events})
	}
	res, err := a.Tool.Execute(ctx, call)
	remote := res.Task
	if err != nil || remote == nil {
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
			return agenttool.Result{}, err
		}
		switch {
		case st.Result != nil:
			return *st.Result, st.Err
		case st.Err != nil:
			return agenttool.Result{}, st.Err
		case st.Status == agenttool.TaskCancelled:
			return agenttool.Result{}, context.Canceled
		}
		return agenttool.Result{}, fmt.Errorf("a2amcp: the agent's task ended %s", st.Status)
	})
	if err != nil {
		late.set(nil)
		_ = remote.Cancel(ctx)
		return agenttool.Result{}, err
	}
	res.Task = local
	return res, nil
}

// lateAsker holds the elicitor of the MCP task a call became, for the
// questions the agent asks after the call returned: the call's own
// elicitor has gone with the call, and the task's carries the question
// through tasks/get and tasks/update. A question that the hook is told is
// the handed call's ([a2atool.TaskInfo.Handed]) waits for ready and is
// never put to the call's elicitor.
type lateAsker struct {
	mu    sync.Mutex
	ask   agenttool.Elicitor
	once  sync.Once
	init  sync.Once
	ready chan struct{}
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
		if l, ok := ctx.Value(lateKey{}).(*lateAsker); ok {
			var err error
			if ask, err = l.wait(ctx); err != nil {
				return nil, err
			}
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
	ans, err := ask(ctx, agenttool.Elicitation{Message: strings.Join(texts, "\n"), Schema: json.RawMessage(answerSchema)})
	if err != nil {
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
}

// NewServer serves each tool over MCP with tasks on: a call whose tool
// hands back a task is answered with an MCP task, and a question the
// tool asks reaches the client as an elicitation. It serves events too,
// one emit-only, pollable type named [a2atool.ReportEvent], on which each
// [Tool] it serves emits the further answers of a held task (see its
// documentation for the data). The events of one server are one stream:
// every client of the server can poll every agent's reports, so serve one
// server per caller.
func NewServer(name, version string, o Options, tools ...agenttool.Tool) (*sdk.Server, error) {
	s, err := mcpserver.Options{Instructions: o.Instructions}.NewServer(name, version, tools...)
	if err != nil {
		return nil, err
	}
	if _, err := mcpserver.AddTasks(s, mcpserver.TasksOptions{TTL: o.TaskTTL, PollInterval: o.PollInterval}); err != nil {
		return nil, err
	}
	ev, err := mcpserver.AddEvents(s, mcpserver.EventsOptions{})
	if err != nil {
		return nil, err
	}
	typ, err := ev.Register(mcpserver.EventDef{
		Name:          a2atool.ReportEvent,
		Description:   "A held A2A task's further answer, while it still waits on background work of its agent.",
		EmitOnly:      true,
		Delivery:      []string{mcpserver.DeliveryPoll},
		PayloadSchema: json.RawMessage(reportSchema),
	})
	if err != nil {
		return nil, err
	}
	for _, tl := range tools {
		if a, ok := tl.(*adopting); ok {
			a.setEvents(typ)
		}
	}
	return s, nil
}
