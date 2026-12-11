package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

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
// a remote agent whose run stops at its turn limit with no text fails
// the call, naming the agent by its card and the cause, in the words
// tools/agent has for a local child; one that had written text returns
// it as its answer. Streaming and blocking read the same.
func TestARemoteRunOutOfTurnsWithNoAnswerFailsTheCall(t *testing.T) {
	work := agenttool.NewFunc("work", "works", json.RawMessage(`{"type":"object"}`),
		func(context.Context, agenttool.Call) (agenttool.Result, error) { return agenttool.Text("worked"), nil })
	for _, tc := range []struct {
		name, say, want, output string
	}{
		{name: "no text", want: `agent "Worker" stopped (max_turns) without a final answer`},
		{name: "with text", say: "so far: half", output: "so far: half"},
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
				res, err := New(client, card, opts...).Execute(context.Background(), agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"go"}`)})
				if tc.want != "" {
					var nae *NoAnswerError
					if !errors.As(err, &nae) || err.Error() != tc.want || nae.Agent != "Worker" || nae.Cause != string(agentturn.StopMaxTurns) {
						t.Errorf("err = %v, want %q", err, tc.want)
					}
					return
				}
				if err != nil || res.Output.Text != tc.output {
					t.Errorf("output %q, err %v, want the text so far as the answer", res.Output.Text, err)
				}
			})
		}
	}
}
