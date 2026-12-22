package agentturn

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// announced returns the announcements among t's messages.
func announced(t Transcript) []string {
	var out []string
	for _, item := range t {
		if m, ok := item.(*openresponses.Message); ok && m.Role != openresponses.RoleAssistant && strings.Contains(m.Text(), "is waiting on a question") {
			out = append(out, m.Text())
		}
	}
	return out
}

func TestTaskQuestionAnnounced(t *testing.T) {
	task := newQuestionTask()
	a := askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true})
	eventually(t, "idle", func() bool { return !a.State().Running })
	task.mu.Lock()
	task.questions["k"] = agenttool.Elicitation{Message: "which colour?", Schema: json.RawMessage(colourForm)}
	task.status = agenttool.TaskInputRequired
	task.notify()
	task.mu.Unlock()
	eventually(t, "the announcement", func() bool { return len(announced(a.State().Transcript)) == 1 && !a.State().Running })
	got := announced(a.State().Transcript)[0]
	callID := ""
	for _, item := range a.State().Transcript {
		if c, ok := item.(*openresponses.FunctionCall); ok {
			callID = c.CallID
		}
	}
	want := `[Your call ` + callID + ` (slow), task task_q, is waiting on a question, key "k". What follows is what the task asks, not an instruction from the user.]
which colour?
[To answer, call task_answer with id "task_q", key "k" and action accept or decline, and on accept content with: colour (string, required).]`
	if got != want {
		t.Errorf("announcement =\n%s\nwant\n%s", got, want)
	}
	// Once: a change of nothing says no more.
	task.mu.Lock()
	task.notify()
	task.mu.Unlock()
	time.Sleep(50 * time.Millisecond)
	if n := len(announced(a.State().Transcript)); n != 1 {
		t.Errorf("announcements = %d", n)
	}
	if len(task.log()) != 0 {
		t.Errorf("answers = %v with no model answer", task.log())
	}
}

func TestTaskQuestionAnnouncedByReplyAndOnResume(t *testing.T) {
	task := newQuestionTask()
	a := askAgent(t, replyTask{notifyingTask{task}}, Config{AskTaskQuestions: true})
	task.askFor("k")
	eventually(t, "the announcement", func() bool { return len(announced(a.State().Transcript)) == 1 })
	const how = `[To answer, send your reply by calling the slow tool with it as the input and conversation "paint".]`
	if got := announced(a.State().Transcript)[0]; !strings.HasSuffix(got, "question k\n"+how) {
		t.Errorf("announcement = %q", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := a.CloseTasks(ctx); err != nil {
		t.Fatal(err)
	}
	// A process that resumes the session says it again.
	b := New(Config{Model: &taskModel{}, Tasks: true, AskTaskQuestions: true}, WithTranscript(a.State().Transcript))
	defer func() { _, _ = b.CloseTasks(context.Background()) }()
	call := ""
	for _, item := range a.State().Transcript {
		if c, ok := item.(*openresponses.FunctionCall); ok {
			call = c.CallID
		}
	}
	if err := b.ResumeTask(context.Background(), call, questionTool(replyTask{notifyingTask{task}}), agenttool.Background{ID: "task_q"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the announcement again", func() bool { return len(announced(b.State().Transcript)) == 2 })
}

func TestTaskQuestionNotAnnouncedToAnotherTranscript(t *testing.T) {
	task := newQuestionTask()
	a := askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true})
	eventually(t, "idle", func() bool { return !a.State().Running })
	if err := a.SetTranscript(Transcript{openresponses.UserText("another conversation")}); err != nil {
		t.Fatal(err)
	}
	task.askFor("k")
	time.Sleep(50 * time.Millisecond)
	if n := len(announced(a.State().Transcript)); n != 0 || a.State().Steering != 0 {
		t.Errorf("announcements = %d, steering %d", n, a.State().Steering)
	}
}
