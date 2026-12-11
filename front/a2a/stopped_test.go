package a2a

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// neverAnswers calls the tool work in every response, after the text
// say when it has one, so its run ends only at its turn limit.
type neverAnswers struct{ say string }

func (m neverAnswers) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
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

// TestAStoppedRunSaysSoOnItsCompletedStatus pins MetaStopped: a run
// that stopped at its turn limit completes its task, and the status
// message carries the cause and what the agent had got to, its partial
// work, whether it wrote text or not, so a caller can tell an agent
// that gave no answer from an empty answer and from a preamble. A run
// that ended done carries none.
func TestAStoppedRunSaysSoOnItsCompletedStatus(t *testing.T) {
	work := agenttool.NewFunc("work", "works", json.RawMessage(`{"type":"object"}`),
		func(context.Context, agenttool.Call) (agenttool.Result, error) { return agenttool.Text("worked"), nil })
	const frame = "Its partial work when it stopped, which is not a final answer:\n"
	for _, tc := range []struct {
		name string
		say  string
		done bool
		text string
		want any
	}{
		{name: "at its turn limit with no text", want: map[string]any{
			"cause":   string(agentturn.StopMaxTurns),
			"partial": frame + "It wrote no text.\nThe tool calls it made before it stopped:\n- work({})",
		}},
		{name: "at its turn limit with text", say: "so far: half", text: "so far: half", want: map[string]any{
			"cause":   string(agentturn.StopMaxTurns),
			"partial": frame + "The last text it wrote:\nso far: half\nThe tool calls it made after that text:\n- work({})",
		}},
		{name: "done", done: true, text: "done"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentturn.Config{Model: neverAnswers{say: tc.say}, Tools: []agenttool.Tool{work}, MaxTurns: 1}
			if tc.done {
				cfg.Model, cfg.MaxTurns = callsThenDone{"work"}, 0
			}
			task := sendTask(t, a2asrv.NewHandler(New(cfg)), userMessage("go"))
			if task.Status.State != a2a.TaskStateCompleted || taskText(task) != tc.text {
				t.Fatalf("task = %s %q, want completed %q", task.Status.State, taskText(task), tc.text)
			}
			var got any
			if m := task.Status.Message; m != nil {
				got = m.Metadata[MetaStopped]
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("status %s = %#v, want %#v", MetaStopped, got, tc.want)
			}
		})
	}
}
