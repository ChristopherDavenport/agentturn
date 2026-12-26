package a2amcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agenttool/mcpserver"
	a2atool "github.com/ChristopherDavenport/agentturn/tools/a2a"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Tool is the A2A agent behind client as a tool: tools/a2a's, whose
// question is its result (a task that ends its turn input-required ends the
// call, or its task, with it, and the caller's next call of the
// conversation replies on the same A2A task), with
// [a2atool.WithTaskPermissions]. A task that waits on calls its agent
// escalated to its caller fails input-required, unless opts add
// [a2atool.WithAskCaller]: the client is then asked, in the call by
// elicitation and after it as the MCP task's question.
//
// The result is the tools/a2a tool itself, so a harness that calls it in
// process gets what tools/a2a gives it, its Close, which cancels what waits
// for a reply, included.
func Tool(client *a2aclient.Client, card *a2a.AgentCard, opts ...a2atool.Option) agenttool.Tool {
	all := append([]a2atool.Option{a2atool.WithTaskPermissions()}, opts...)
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
// mcpserver to adopt under a fresh id; [handed] reads an agent's own cancel.
type served struct {
	agenttool.Tool
	events map[string]*mcpserver.EventType
	scopes *scopes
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

// reports is the sink a served tool's further answers and messages go to:
// the server's event types, by name.
type reports struct {
	types  map[string]*mcpserver.EventType
	scopes *scopes
}

// scopeMeta is the _meta key of a report under which it carries the scope
// of the session whose call it belongs to; Match reads it and Transform
// removes it, so a client never sees it.
const scopeMeta = "io.github.christopherdavenport.agentturn/a2amcp-scope"

func (r reports) Emit(ctx context.Context, ev agenttool.EventOccurrence) error {
	t := r.types[ev.Name]
	if t == nil {
		return nil
	}
	session, ok := mcpserver.SessionFrom(ctx)
	if !ok {
		return nil // a report no session's call made has no reader
	}
	return t.Emit(mcpserver.Event{ID: ev.ID, Time: ev.Time, Data: ev.Data, Meta: map[string]any{scopeMeta: r.scopes.of(session)}})
}

func (reports) Gap(context.Context, string) error { return nil }

func (s *served) Execute(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
	// The conversations a caller names, and the tasks that wait for its
	// reply, are that caller's: the MCP session.
	if session, ok := mcpserver.SessionFrom(ctx); ok {
		ctx = a2atool.ContextWithConversationScope(ctx, s.scopes.of(session))
	}
	if _, ok := agenttool.EventsFrom(ctx); !ok && s.events != nil {
		// mcpserver puts no sink on a call's context, so the tool's
		// reports have nowhere to go until this one.
		ctx = agenttool.ContextWithEvents(ctx, reports{s.events, s.scopes})
	}
	res, err := s.Tool.Execute(ctx, call)
	if err == nil && res.Task != nil {
		if _, ok := agenttool.TasksFrom(ctx); ok {
			res.Task = &handed{Task: res.Task, name: s.Name()}
		}
	}
	return res, err
}

// handed is the A2A task handed back as the tool's own task, for mcpserver
// to adopt under a fresh id: an agent's own cancel of its task is read as
// what it is, and an answer goes to the task that asks.
type handed struct {
	agenttool.Task
	name string
}

// Answer implements [agenttool.TaskAnswerer] with the task's own, for a
// tool whose task carries questions ([a2atool.WithTaskPermissions]).
func (h *handed) Answer(ctx context.Context, key string, ans agenttool.Answer) error {
	if a, ok := h.Task.(agenttool.TaskAnswerer); ok {
		return a.Answer(ctx, key, ans)
	}
	return nil
}

// State is the remote task's, with an agent's own cancel as an error result
// that names the agent: agenttool has a cancelled task only for a cancel
// from here, and tools/a2a reports the agent's as failed with
// [a2atool.ErrAgentCanceled].
func (h *handed) State(ctx context.Context) (agenttool.TaskState, error) {
	st, err := h.Task.State(ctx)
	if err != nil {
		return st, fmt.Errorf("a2amcp: the agent's task state could not be read: %w", err)
	}
	if errors.Is(st.Err, a2atool.ErrAgentCanceled) {
		// Completed with an error result, where the raw remote task is Failed, on purpose: only mcpserver reads this State.
		prefix := strings.TrimSuffix(st.Err.Error(), a2atool.ErrAgentCanceled.Error())
		e := fmt.Errorf("%sagent %q cancelled its own task; this was not a cancel from here", prefix, h.name)
		r := agenttool.ErrorResult(e)
		st.Status, st.Result, st.Err, st.Message = agenttool.TaskCompleted, &r, e, ""
	}
	return st, nil
}

// reportSchema is the payload of a report ([a2atool.ArtifactEvent]) and of
// a message ([a2atool.MessageEvent]), which has no "artifacts"; the members
// after the three required are the optional ones.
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
	// Reports serves the further answers of a held task, and what an agent
	// says to its caller while it works, as events. An agent whose task is
	// held open for background work may answer again before the task ends;
	// with Reports on, each such answer is emitted as an
	// [a2atool.ArtifactEvent], and each message as an
	// [a2atool.MessageEvent], on emit-only, pollable event types, so a
	// client reads it at once. Off (the default) no event type is served
	// and no message is delivered: the answers are in the call's or the
	// task's final result alone. With reports on the final result holds only
	// the answers since the last report.
	//
	// A client polls only the events of calls its own session made.
	Reports bool
}

// NewServer serves each tool over MCP. Tasks are always on: a call whose
// tool hands back a task is answered with an MCP task, and a question a
// tool asks its elicitor during a call reaches the client as an
// elicitation. A session that ends has the tasks waiting for its reply
// cancelled. Events are served only
// with [Options.Reports]: then the server also serves two emit-only,
// pollable event types, [a2atool.ArtifactEvent], on which each tool emits
// the further answers of a held task, and [a2atool.MessageEvent], on which
// it emits what its agent says to the caller. Without it none are served.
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
	var types map[string]*mcpserver.EventType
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
		types = map[string]*mcpserver.EventType{}
		for _, e := range [][2]string{
			{a2atool.ArtifactEvent, "A held A2A task's further answer, while it still waits on background work of its agent."},
			{a2atool.MessageEvent, "What a task's A2A agent says to its caller while it goes on working."},
		} {
			types[e[0]], err = ev.Register(mcpserver.EventDef{
				Name:          e[0],
				Description:   e[1],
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
	}
	wrapped := make([]agenttool.Tool, len(tools))
	for i, tl := range tools {
		wrapped[i] = &served{Tool: tl, events: types, scopes: sc}
	}
	if err := mo.AddTools(s, wrapped...); err != nil {
		return nil, err
	}
	return s, nil
}
