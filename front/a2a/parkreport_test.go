package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
)

// gateModel calls gate.
type gateModel struct{}

func (gateModel) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if err := em.Start(); err != nil {
		return err
	}
	if err := em.Item(&openresponses.FunctionCall{ID: "fc", CallID: "c", Name: "gate", Arguments: "{}", Status: openresponses.StatusCompleted}); err != nil {
		return err
	}
	return em.Complete()
}

// A queued report that failed while a call waits is returned by
// WaitForTasks, and is no work in motion: an agent with only the steers
// its task owes queued is at rest.
func TestAFailedReportIsNotWorkInMotion(t *testing.T) {
	ctx := context.Background()
	gate := agenttool.NewFunc("gate", "", json.RawMessage(`{"type":"object"}`), func(context.Context, agenttool.Call) (agenttool.Result, error) {
		return agenttool.Text("through"), nil
	})
	agent := agentturn.New(agentturn.Config{ModelName: "m", Model: gateModel{}, Tools: []agenttool.Tool{gate},
		BeforeToolCall: func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			return &agentturn.ToolDecision{Action: agentturn.Defer}, nil
		}})
	boom := errors.New("boom")
	defer agent.Subscribe(func(_ context.Context, ev agentturn.Event) error {
		if _, ok := ev.(*agentturn.Queued); ok {
			return boom
		}
		return nil
	})()
	if _, err := agent.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	agent.Steer(openresponses.UserText("steered"))
	if err := agent.WaitForTasks(ctx); !errors.Is(err, boom) {
		t.Fatalf("WaitForTasks = %v, want the report's error", err)
	}
	e := &Executor{owed: map[string]owedSteers{"conversation": {steers: make([]steer, 1)}}}
	if e.inMotion(ctx, agent, "conversation") {
		t.Error("inMotion = true for an agent at rest")
	}
}
