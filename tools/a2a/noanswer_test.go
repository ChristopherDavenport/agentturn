package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/a2a"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/ChristopherDavenport/openresponses"
)

// callsOnly is a model that calls the tool work in every response, with
// text first when say is set, so its run ends only at its turn limit.
type callsOnly struct{ say string }

func (m callsOnly) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if m.say != "" {
		msg, err := em.Message(openresponses.PhaseCommentary)
		if err != nil {
			return err
		}
		if err := msg.Text(m.say); err != nil {
			return err
		}
		if err := msg.Close(); err != nil {
			return err
		}
	}
	c, err := em.FunctionCall("", "work")
	if err != nil {
		return err
	}
	if err := c.Arguments(`{}`); err != nil {
		return err
	}
	if err := c.Close(); err != nil {
		return err
	}
	return em.Complete()
}

// TestARemoteRunOutOfTurnsWithNoAnswerFailsTheCall pins NoAnswerError:
// a remote agent whose run stops at its turn limit fails the call,
// naming the agent by its card and the cause, in the words tools/agent
// has for a local child, followed by what the agent had got to: its
// last text, or that it wrote none, and the calls it made after it. A
// preamble the agent wrote before a call is partial work, not an
// answer. Streaming and blocking read the same.
func TestARemoteRunOutOfTurnsWithNoAnswerFailsTheCall(t *testing.T) {
	work := agenttool.NewFunc("work", "works", json.RawMessage(`{"type":"object"}`),
		func(context.Context, agenttool.Call) (agenttool.Result, error) { return agenttool.Text("worked"), nil })
	const first = `agent "Worker" stopped (max_turns) without a final answer`
	for _, tc := range []struct {
		name, say string
		partial   []string
	}{
		{name: "no text", partial: []string{"It wrote no text.", "work("}},
		{name: "with text", say: "so far: half", partial: []string{"so far: half", "work("}},
	} {
		for _, mode := range []string{"streaming", "blocking"} {
			t.Run(tc.name+" "+mode, func(t *testing.T) {
				cfg := agentturn.Config{Name: "Worker", Model: callsOnly{say: tc.say}, ModelName: "remote", Tools: []agenttool.Tool{work}, MaxTurns: 1}
				client, card := serve(t, fronta2a.New(cfg), fronta2a.AgentCard(context.Background(), cfg, "", ""))
				// The tool's own name is not the agent's.
				opts := []Option{WithName("helper")}
				if mode == "blocking" {
					opts = append(opts, WithBlocking())
				}
				_, err := New(client, card, opts...).Execute(context.Background(), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"go"}`)})
				var nae *NoAnswerError
				if !errors.As(err, &nae) || nae.Agent != "Worker" || nae.Cause != string(agentturn.StopMaxTurns) {
					t.Fatalf("err = %v, want a NoAnswerError of Worker (max_turns)", err)
				}
				if !strings.HasPrefix(err.Error(), first+"\n\n") {
					t.Errorf("err = %q, want it to start %q and a blank line", err, first)
				}
				for _, want := range tc.partial {
					if !strings.Contains(nae.Partial, want) || !strings.Contains(err.Error(), want) {
						t.Errorf("partial %q, err %q: want both to hold %q", nae.Partial, err, want)
					}
				}
			})
		}
	}
}

// TestAnOlderServersStopReadsAsBefore pins compatibility: a server that
// reports only the stop's cause (no "partial") fails the call only when
// the task holds neither text nor files, with the first line alone, and
// its text is otherwise the answer, as before.
func TestAnOlderServersStopReadsAsBefore(t *testing.T) {
	stopped := func(meta map[string]any) *a2a.Message {
		m := a2a.NewMessage(a2a.MessageRoleAgent)
		m.Metadata = map[string]any{fronta2a.MetaStopped: meta}
		return m
	}
	text := []*a2a.Artifact{{Parts: a2a.ContentParts{a2a.TextPart{Text: "so far: half"}}}}
	for _, tc := range []struct {
		name      string
		meta      map[string]any
		artifacts []*a2a.Artifact
		wantErr   string
		wantText  string
	}{
		{name: "older, no text", meta: map[string]any{"cause": "max_turns"}, wantErr: "agent stopped (max_turns) without a final answer"},
		{name: "older, text", meta: map[string]any{"cause": "max_turns"}, artifacts: text, wantText: "so far: half"},
		{name: "newer, text", meta: map[string]any{"cause": "max_turns", "partial": "Its partial work"}, artifacts: text, wantErr: "agent stopped (max_turns) without a final answer\n\nIts partial work"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := &outcome{taskID: "t1", state: a2a.TaskStateCompleted, status: stopped(tc.meta), artifacts: tc.artifacts}
			res, err := o.result()
			if tc.wantErr != "" {
				var nae *NoAnswerError
				if !errors.As(err, &nae) {
					t.Fatalf("err = %v, want a NoAnswerError", err)
				}
				// No agent is set on the bare outcome; the caller names it.
				if got := strings.Replace(err.Error(), "the agent", "agent", 1); got != tc.wantErr {
					t.Errorf("err = %q, want %q", got, tc.wantErr)
				}
				return
			}
			if err != nil || res.Output.Text != tc.wantText {
				t.Errorf("output %q, err %v, want %q as the answer", res.Output.Text, err, tc.wantText)
			}
		})
	}
}
