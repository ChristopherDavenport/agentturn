package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

func TestPartialWork(t *testing.T) {
	call := func(name, args string) openresponses.Item {
		return &openresponses.FunctionCall{CallID: "c_" + name, Name: name, Arguments: args}
	}
	long := strings.Repeat("x", PartialTextBytes) + "the end"
	// é is two bytes: a cut that would split one starts after it.
	wide := "é" + strings.Repeat("é", PartialTextBytes/2)
	calls := func(n int) agentturn.Transcript {
		items := agentturn.Transcript{openresponses.AssistantText("Looking.")}
		for i := range n {
			items = append(items, call(string(rune('a'+i)), `{}`))
		}
		return items
	}
	const frame = "Its partial work when it stopped, which is not a final answer:\n"
	tests := []struct {
		name  string
		items agentturn.Transcript
		want  string
	}{
		{name: "nothing", want: frame + "It wrote no text."},
		{
			name:  "a prompt only",
			items: agentturn.Transcript{openresponses.UserText("find it")},
			want:  frame + "It wrote no text.",
		},
		{
			name:  "text and no calls after it",
			items: agentturn.Transcript{call("grep", `{"p":"x"}`), openresponses.AssistantText("Found two places.")},
			want:  frame + "The last text it wrote:\nFound two places.",
		},
		{
			name: "text then calls",
			items: agentturn.Transcript{
				openresponses.UserText("find it"),
				openresponses.AssistantText("First try."),
				call("ls", `{}`),
				openresponses.AssistantText("Now the config."),
				call("read", `{"path":"a.go"}`),
				openresponses.NewFunctionCallOutput("c_read", "package a"),
				call("grep", `{"pattern":"Config"}`),
			},
			want: frame + "The last text it wrote:\nNow the config.\n" +
				"The tool calls it made after that text:\n" +
				`- read({"path":"a.go"})` + "\n" +
				`- grep({"pattern":"Config"})`,
		},
		{
			name:  "no text, calls",
			items: agentturn.Transcript{openresponses.UserText("go"), call("ls", `{}`)},
			want:  frame + "It wrote no text.\nThe tool calls it made before it stopped:\n- ls({})",
		},
		{
			name:  "an empty message is passed over",
			items: agentturn.Transcript{openresponses.AssistantText("Earlier."), call("ls", `{}`), openresponses.AssistantText("")},
			want:  frame + "The last text it wrote:\nEarlier.\nThe tool calls it made after that text:\n- ls({})",
		},
		{
			name:  "a hidden item is read",
			items: agentturn.Transcript{agentturn.Hidden(openresponses.AssistantText("Quietly."))},
			want:  frame + "The last text it wrote:\nQuietly.",
		},
		{
			name:  "long text keeps its end",
			items: agentturn.Transcript{openresponses.AssistantText(long)},
			want: frame + "The last text it wrote (its last 4096 of 4103 bytes; the start is cut):\n" +
				long[len(long)-PartialTextBytes:],
		},
		{
			name:  "a cut does not split a rune",
			items: agentturn.Transcript{openresponses.AssistantText(wide)},
			want: frame + "The last text it wrote (its last 4096 of 4098 bytes; the start is cut):\n" +
				strings.Repeat("é", PartialTextBytes/2),
		},
		{
			name:  "the last calls of many",
			items: calls(7),
			want: frame + "The last text it wrote:\nLooking.\nThe tool calls it made after that text (the last 5 of 7):\n" +
				"- c({})\n- d({})\n- e({})\n- f({})\n- g({})",
		},
		{
			name:  "long arguments keep their start",
			items: agentturn.Transcript{call("write", `{"text":"`+strings.Repeat("y", 300)+`"}`)},
			want: frame + "It wrote no text.\nThe tool calls it made before it stopped:\n" +
				`- write({"text":"` + strings.Repeat("y", PartialArgsBytes-9) + `) (arguments cut at 200 of 311 bytes)`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := PartialWork(tt.items); got != tt.want {
				t.Errorf("PartialWork =\n%s\nwant\n%s", got, tt.want)
			}
		})
	}
}

// A child that stops without an answer tells its parent what it had
// got to after the line saying it did not answer, and the call's
// prompts, the parent's conversation among them, are not its work.
func TestChildWithoutAnAnswerSaysWhatItHadGotTo(t *testing.T) {
	looping := agenttool.New("lookup", "", func(context.Context, struct {
		Text string `json:"text"`
	}) (string, error) {
		return "found", nil
	})
	type args struct {
		Input string `json:"input"`
	}
	copying := WithCallConfig(func(_ context.Context, a args, parent agentturn.Transcript, cfg agentturn.Config) (agentturn.Config, openresponses.Items, error) {
		items := append(openresponses.Items(nil), parent...)
		return cfg, append(items, openresponses.UserText(a.Input)), nil
	})
	parent := agentturn.Transcript{openresponses.UserText("delegate"), openresponses.AssistantText("The parent's own words.")}
	tests := []struct {
		name  string
		model agentturn.Model
		opts  []Option
		want  string
	}{
		{
			name:  "no text",
			model: &echo.Adapter{},
			want: `agent "explore" stopped (max_turns) without a final answer` + "\n\n" +
				"Its partial work when it stopped, which is not a final answer:\n" +
				"It wrote no text.\nThe tool calls it made before it stopped:\n" +
				`- lookup({"text":"x"})`,
		},
		{
			name:  "a preamble",
			model: preamble{},
			want: `agent "explore" stopped (max_turns) without a final answer` + "\n\n" +
				"Its partial work when it stopped, which is not a final answer:\n" +
				"The last text it wrote:\nLet me check.\n" +
				"The tool calls it made after that text:\n- lookup({})",
		},
		{
			name:  "the parent's conversation in the prompts",
			model: &echo.Adapter{},
			opts:  []Option{copying},
			want: `agent "explore" stopped (max_turns) without a final answer` + "\n\n" +
				"Its partial work when it stopped, which is not a final answer:\n" +
				"It wrote no text.\nThe tool calls it made before it stopped:\n" +
				`- lookup({"text":"x"})`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			child := New(agentturn.Config{Name: "explore", Model: tt.model, Tools: []agenttool.Tool{looping}, MaxTurns: 1}, tt.opts...)
			ctx := agentturn.ContextWithTranscript(context.Background(), parent)
			res, err := child.Execute(ctx, agenttool.Call{ID: "c1", Args: json.RawMessage(`{"input":"x"}`)})
			if err == nil || err.Error() != tt.want {
				t.Errorf("err =\n%v\nwant\n%s", err, tt.want)
			}
			if info, ok := res.Details.(ChildInfo); !ok || info.Cause != agentturn.StopMaxTurns {
				t.Errorf("details = %+v", res.Details)
			}
		})
	}
}
