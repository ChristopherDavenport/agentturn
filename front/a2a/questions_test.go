package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2asrv"
)

var announcedTask = regexp.MustCompile(`call task_answer with id "([^"]+)", key "([^"]+)"`)

// painter calls "paint" for the user's message, answers the task's
// question with a colour of that message's, and relays the result.
type painter struct{}

func (painter) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	say := func(text string) error {
		w, err := em.Message(openresponses.PhaseFinalAnswer)
		if err != nil {
			return err
		}
		if err := w.Text(text); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	call := func(name, args string) error {
		w, err := em.FunctionCall("", name)
		if err != nil {
			return err
		}
		if err := w.Arguments(args); err != nil {
			return err
		}
		if err := w.Close(); err != nil {
			return err
		}
		return em.Complete()
	}
	who := ""
	for _, item := range req.Input {
		if m, ok := item.(*openresponses.Message); ok && strings.HasPrefix(m.Text(), "paint ") {
			who = strings.TrimPrefix(m.Text(), "paint ")
		}
	}
	switch it := req.Input[len(req.Input)-1].(type) {
	case *openresponses.Message:
		if m := announcedTask.FindStringSubmatch(it.Text()); m != nil {
			return call("task_answer", fmt.Sprintf(`{"id":%q,"key":%q,"action":"accept","content":{"colour":"%s-blue"}}`, m[1], m[2], who))
		}
		return call("paint", `{}`)
	case *openresponses.FunctionCallOutput:
		if _, late := openresponses.ItemLate(it); late {
			return say("late: " + it.Output.Text)
		}
		return say("ok")
	}
	return say("?")
}

// TestATaskQuestionIsToldToItsOwnConversation: two conversations of one
// served agent each hold a task that asks, and each model is told of its
// own and answers it.
func TestATaskQuestionIsToldToItsOwnConversation(t *testing.T) {
	owner := &agenttool.LocalTasks{AskThroughTask: true}
	var both sync.WaitGroup
	both.Add(2)
	paint := agenttool.NewFunc("paint", "paints", nil, func(_ context.Context, _ agenttool.Call) (agenttool.Result, error) {
		task, err := owner.Start(context.Background(), func(ctx context.Context) (agenttool.Result, error) {
			// Both ask while the other's conversation is under way.
			both.Done()
			both.Wait()
			elicit, _ := agenttool.ElicitorFrom(ctx)
			a, err := elicit(ctx, agenttool.Elicitation{Message: "which colour?", Schema: json.RawMessage(`{"type":"object","properties":{"colour":{"type":"string"}},"required":["colour"]}`)})
			if err != nil {
				return agenttool.Result{}, err
			}
			return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: string(a.Content)}}, nil
		})
		if err != nil {
			return agenttool.Result{}, err
		}
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}, Task: task}, nil
	})
	store := &MemoryStore{}
	exec := New(agentturn.Config{Model: painter{}, Tools: []agenttool.Tool{paint}, Tasks: true, AskTaskQuestions: true}, WithConversationStore(store))
	h := a2asrv.NewHandler(exec)
	var wg sync.WaitGroup
	for _, who := range []string{"xavier", "yolanda"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task := sendTask(t, h, userMessage("paint "+who))
			tr, _ := store.Load(context.Background(), task.ContextID)
			var all strings.Builder
			for _, item := range tr {
				b, _ := json.Marshal(item)
				all.Write(b)
			}
			got := all.String()
			other := map[string]string{"xavier": "yolanda", "yolanda": "xavier"}[who]
			if strings.Count(got, "is waiting on a question") != 1 || !strings.Contains(got, who+"-blue") || strings.Contains(got, other) {
				t.Errorf("%s's conversation = %s", who, got)
			}
		}()
	}
	wg.Wait()
}
