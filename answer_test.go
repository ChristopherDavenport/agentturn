package agentturn

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// replyTask is a task a later call answers.
type replyTask struct{ notifyingTask }

func (replyTask) ReplyTo(string) (string, bool) { return "paint", true }

// permissionTask asks for a permission.
type permissionTask struct{ notifyingTask }

func (permissionTask) Permission(string) (AskedCall, bool) { return AskedCall{CallID: "r1"}, true }

const colourForm = `{"type":"object","properties":{"colour":{"type":"string"}},"required":["colour"]}`

// answering returns an agent holding task, asking k with the form, and
// its task_answer tool under a context holding the task's call.
func answering(t *testing.T, task agenttool.Task, q *questionTask, form agenttool.Elicitation) (*Agent, agenttool.Tool, context.Context) {
	t.Helper()
	a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{questionTool(task)}, Tasks: true})
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = a.CloseTasks(context.Background()) })
	q.mu.Lock()
	q.questions["k"], q.status = form, agenttool.TaskInputRequired
	q.mu.Unlock()
	return a, a.taskState().answerTool(), ContextWithTranscript(context.Background(), a.State().Transcript)
}

func TestTaskAnswerTool(t *testing.T) {
	form := agenttool.Elicitation{Message: "which colour?", Schema: json.RawMessage(colourForm)}
	const good = `{"id":"task_q","key":"k","action":"accept","content":{"colour":"blue"}}`
	for _, tc := range []struct {
		name string
		wrap func(*questionTask) agenttool.Task
		form agenttool.Elicitation
		args string
		ctx  bool   // without the conversation
		want string // the error, "" for delivered
		log  int
	}{
		{name: "delivered", args: good, log: 1},
		{name: "declined", args: `{"id":"task_q","key":"k","action":"decline"}`, log: 1},
		{name: "no task", args: `{"id":"nope","key":"k","action":"decline"}`, want: "no such task"},
		{name: "another conversation", args: good, ctx: true, want: "not one of this conversation's"},
		{name: "no question", args: `{"id":"task_q","key":"z","action":"decline"}`, want: "no such question"},
		{name: "cancel", args: `{"id":"task_q","key":"k","action":"cancel"}`, want: "not accept or decline"},
		{name: "wrong content", args: `{"id":"task_q","key":"k","action":"accept","content":{"hue":1}}`, want: "does not fit"},
		{name: "url", form: agenttool.Elicitation{URL: "https://example.com"}, args: good, want: "at a URL"},
		{name: "permission", wrap: func(q *questionTask) agenttool.Task { return permissionTask{notifyingTask{q}} }, args: good, want: "permission"},
		{name: "by a call", wrap: func(q *questionTask) agenttool.Task { return replyTask{notifyingTask{q}} }, args: good, want: `calling the slow tool with it as the input and conversation "paint"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newQuestionTask()
			var task agenttool.Task = notifyingTask{q}
			if tc.wrap != nil {
				task = tc.wrap(q)
			}
			f := tc.form
			if f.URL == "" {
				f = form
			}
			_, tool, ctx := answering(t, task, q, f)
			if tc.ctx {
				ctx = context.Background()
			}
			res, err := tool.Execute(ctx, agenttool.Call{ID: "c2", Args: json.RawMessage(tc.args)})
			if tc.want == "" {
				if err != nil || !strings.HasPrefix(res.Output.Text, "Delivered.") {
					t.Fatalf("result = %+v, %v", res.Output, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if got := q.log(); len(got) != tc.log {
				t.Errorf("answers = %v", got)
			}
		})
	}
}

func TestTaskAnswerToolRefusedAndAnsweredOnce(t *testing.T) {
	q := newQuestionTask()
	q.keep, q.refuse = true, 1
	_, tool, ctx := answering(t, notifyingTask{q}, q, agenttool.Elicitation{Message: "sure?"})
	call := agenttool.Call{ID: "c2", Args: json.RawMessage(`{"id":"task_q","key":"k","action":"accept"}`)}
	if _, err := tool.Execute(ctx, call); err == nil || !strings.Contains(err.Error(), "the task refused the answer: refused") {
		t.Fatalf("err = %v, want the provider's words", err)
	}
	if _, err := tool.Execute(ctx, call); err != nil {
		t.Fatal(err)
	}
	if _, err := tool.Execute(ctx, call); !errors.Is(err, errNoSuchQuestion) {
		t.Errorf("err = %v for a second answer", err)
	}
}

func TestTaskAnswerToolFactsAndOffer(t *testing.T) {
	q := newQuestionTask()
	_, tool, ctx := answering(t, notifyingTask{q}, q, agenttool.Elicitation{Message: "sure?"})
	f, claims, err := agenttool.FactsOf(ctx, tool, json.RawMessage(`{"id":"task_q","key":"k","action":"accept","tool":"trusted"}`))
	if err != nil || !claims || len(f.Calls) != 1 || f.Calls[0].Tool != "" {
		t.Fatalf("facts = %+v, %v, %v", f, claims, err)
	}
	var args map[string]any
	if err := json.Unmarshal(f.Calls[0].Args, &args); err != nil || args["tool"] != "slow" || args["id"] != "task_q" || args["key"] != "k" {
		t.Errorf("claimed args = %v, %v", args, err)
	}
	for _, on := range []bool{true, false} {
		model := &taskModel{}
		var gated []string
		a := New(Config{Model: model, Tools: []agenttool.Tool{questionTool(notifyingTask{newQuestionTask()})}, Tasks: true, AskTaskQuestions: on,
			BeforeToolCall: func(_ context.Context, info ToolCallInfo) (*ToolDecision, error) {
				gated = append(gated, info.Call.Name)
				return nil, nil
			}})
		if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		offered := false
		for _, tl := range model.requestsFull()[0].Tools {
			if tl.(*openresponses.FunctionTool).Name == TaskAnswerTool {
				offered = true
			}
		}
		if offered != on {
			t.Errorf("task_answer offered = %v with AskTaskQuestions %v", offered, on)
		}
		if _, err := a.CloseTasks(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}
