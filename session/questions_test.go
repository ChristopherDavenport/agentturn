package session

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// TestATaskQuestionAskedAfterTheCallIsFiledUnderIt: the question a held
// task asks once its call returned (agentturn's Config.AskTaskQuestions)
// is recorded as one asked mid-call, the ask and the answer under the
// call.
func TestATaskQuestionAskedAfterTheCallIsFiledUnderIt(t *testing.T) {
	ctx := context.Background()
	rec, s, err := Start(ctx, agentsession.NewMemoryStore(), agentsession.Header{CWD: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	returned := make(chan struct{})
	answered := make(chan agenttool.Answer, 1)
	owner := &agenttool.LocalTasks{AskThroughTask: true}
	calls := 0
	ask := agenttool.NewFunc("ask", "asks later", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		// The run the late result starts may call again: once is enough.
		if calls++; calls > 1 {
			return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "no more"}}, nil
		}
		// A task of another owner, a server's, which asks through itself.
		tk, err := owner.Start(context.Background(), func(ctx context.Context) (agenttool.Result, error) {
			<-returned
			elicit, _ := agenttool.ElicitorFrom(ctx)
			a, err := elicit(ctx, agenttool.Elicitation{Message: "which colour?"})
			if err != nil {
				return agenttool.Result{}, err
			}
			answered <- a
			return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "done"}}, nil
		})
		if err != nil {
			return agenttool.Result{}, err
		}
		t.Cleanup(func() { _ = tk.Cancel(context.Background()) })
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "started"}, Task: tk}, nil
	})
	var callID string
	a := agentturn.New(agentturn.Config{
		Model: &echo.Adapter{}, Tools: []agenttool.Tool{ask}, Tasks: true, AskTaskQuestions: true,
		TaskQuestionForHost: func(context.Context, agentturn.TaskQuestion, agenttool.Elicitation) bool { return true },
		ToolElicitor: rec.Elicitor("human", func(ctx context.Context, _ agenttool.Elicitation) (agenttool.Answer, error) {
			q, _ := agentturn.TaskQuestionFrom(ctx)
			callID = q.CallID
			return agenttool.Answer{Action: agenttool.ActionDecline, Note: "not today"}, nil
		}),
	})
	defer rec.Attach(a)()
	if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	close(returned)
	select {
	case got := <-answered:
		if got.Action != agenttool.ActionDecline {
			t.Errorf("the task was answered %+v", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the task was not answered")
	}
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := a.WaitForTasks(wait); err != nil {
		t.Fatal(err)
	}
	// The note said with the answer is held under the call and follows
	// the late result.
	held, noted := false, false
	for _, e := range s.Path(s.Leaf()) {
		if c, ok := e.(*agentsession.CustomEntry); ok && c.NS == HeldNotesNS && c.CallID == callID {
			held = true
		}
	}
	for _, item := range a.State().Transcript {
		if m, ok := item.(*openresponses.Message); ok && m.Text() == "not today" {
			noted = true
		}
	}
	if !held || !noted {
		t.Errorf("note held under the call %v, appended %v", held, noted)
	}
	if _, err := a.CloseTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var phases []string
	for _, e := range s.Path(s.Leaf()) {
		c, ok := e.(*agentsession.CustomEntry)
		if !ok || c.NS != ElicitationNS {
			continue
		}
		var q Elicitation
		if err := json.Unmarshal(c.Data, &q); err != nil {
			t.Fatal(err)
		}
		if c.CallID == "" || c.CallID != callID {
			t.Errorf("%s filed under %q, want the call %q", q.Phase, c.CallID, callID)
		}
		phases = append(phases, string(q.Phase))
	}
	if len(phases) != 2 {
		t.Errorf("elicitation entries = %v, want the ask and the answer", phases)
	}
	verifyAll(t, s)
}
