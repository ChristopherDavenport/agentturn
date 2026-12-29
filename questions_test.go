package agentturn

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// questionTask is a task another owner runs that asks. It has no
// Changed: notifyingTask adds it.
type questionTask struct {
	mu        sync.Mutex
	status    agenttool.TaskStatus
	questions map[string]agenttool.Elicitation
	answers   []string
	refuse    int // Answer calls to fail
	keep      bool
	done      chan struct{}
	changed   chan struct{}
}

func newQuestionTask() *questionTask {
	return &questionTask{status: agenttool.TaskWorking, questions: map[string]agenttool.Elicitation{}, done: make(chan struct{}), changed: make(chan struct{})}
}

func (t *questionTask) notify() {
	close(t.changed)
	t.changed = make(chan struct{})
}

func (t *questionTask) askFor(keys ...string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, k := range keys {
		t.questions[k] = agenttool.Elicitation{Message: "question " + k}
	}
	t.status = agenttool.TaskInputRequired
	t.notify()
}

func (t *questionTask) finish() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.status.Terminal() {
		return
	}
	t.status, t.questions = agenttool.TaskCompleted, nil
	t.notify()
	close(t.done)
}

func (t *questionTask) log() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.answers)
}

func (t *questionTask) ID() string            { return "task_q" }
func (t *questionTask) Done() <-chan struct{} { return t.done }

func (t *questionTask) State(context.Context) (agenttool.TaskState, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := agenttool.TaskState{ID: t.ID(), Status: t.status, Questions: map[string]agenttool.Elicitation{}}
	for k, q := range t.questions {
		st.Questions[k] = q
	}
	return st, nil
}

func (t *questionTask) Cancel(context.Context) error {
	t.finish()
	return nil
}

func (t *questionTask) Answer(_ context.Context, key string, a agenttool.Answer) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.answers = append(t.answers, key+":"+string(a.Action))
	if t.refuse > 0 {
		t.refuse--
		return errors.New("refused")
	}
	if !t.keep {
		delete(t.questions, key)
	}
	t.notify()
	return nil
}

// drop withdraws a question, the task working on.
func (t *questionTask) drop(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.questions, key)
	if len(t.questions) == 0 {
		t.status = agenttool.TaskWorking
	}
	t.notify()
}

type notifyingTask struct{ *questionTask }

func (t notifyingTask) Changed() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.changed
}

func questionTool(task agenttool.Task) agenttool.Tool {
	return agenttool.NewFunc("slow", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		r := taskText("started")
		r.Task = task
		return r, nil
	}, agenttool.WithTaskResumer(func(context.Context, agenttool.Background) (agenttool.Task, error) {
		return task, nil
	}))
}

// put is one question an elicitor was put.
type put struct {
	ctx  context.Context
	q    agenttool.Elicitation
	call string
	info TaskQuestion
}

type reply struct {
	ans agenttool.Answer
	err error
}

// scripted is an elicitor that reports each question and waits to be told
// the reply.
type scripted struct {
	asked   chan put
	replies chan reply
}

func newScripted() *scripted {
	return &scripted{asked: make(chan put, 16), replies: make(chan reply, 16)}
}

func (s *scripted) elicit(ctx context.Context, q agenttool.Elicitation) (agenttool.Answer, error) {
	p := put{ctx: ctx, q: q}
	if c, ok := agenttool.CallFrom(ctx); ok {
		p.call = c.ID
	}
	p.info, _ = TaskQuestionFrom(ctx)
	s.asked <- p
	select {
	case r := <-s.replies:
		return r.ans, r.err
	case <-ctx.Done():
		return agenttool.Answer{}, ctx.Err()
	}
}

func (s *scripted) next(t *testing.T) put {
	t.Helper()
	select {
	case p := <-s.asked:
		return p
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was asked")
		return put{}
	}
}

func (s *scripted) none(t *testing.T) {
	t.Helper()
	select {
	case p := <-s.asked:
		t.Fatalf("asked %q, want no question", p.q.Message)
	case <-time.After(50 * time.Millisecond):
	}
}

func (s *scripted) say(action agenttool.Action) {
	s.replies <- reply{ans: agenttool.Answer{Action: action}}
}

// askAgent prompts an agent whose one call hands task back, and closes it
// after the test, checking that no goroutine is left.
func askAgent(t *testing.T, task agenttool.Task, cfg Config) *Agent {
	t.Helper()
	base := runtime.NumGoroutine()
	cfg.Model, cfg.Tasks = &taskModel{}, true
	cfg.Tools = []agenttool.Tool{questionTool(task)}
	a := New(cfg)
	ts := a.taskState()
	ts.retryFirst, ts.retryMost = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := a.CloseTasks(ctx); err != nil {
			t.Errorf("close: %v", err)
		}
		eventually(t, "the agent's goroutines to end", func() bool { return runtime.NumGoroutine() <= base })
	})
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestAskTaskQuestions(t *testing.T) {
	for _, action := range []agenttool.Action{agenttool.ActionAccept, agenttool.ActionDecline, agenttool.ActionCancel} {
		t.Run(string(action), func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
			task.askFor("k1")
			p := s.next(t)
			want := TaskQuestion{CallID: p.call, Tool: "slow", TaskID: "task_q", Key: "k1"}
			if p.call == "" || p.info != want || p.q.Message != "question k1" {
				t.Errorf("asked %+v under call %q with %q", p.info, p.call, p.q.Message)
			}
			s.say(action)
			eventually(t, "the answer", func() bool { return slices.Equal(task.log(), []string{"k1:" + string(action)}) })
			s.none(t)
		})
	}
}

func TestAskTaskQuestionsInOrderAndOnce(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	task.keep = true // answered keys stay listed
	askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
	task.askFor("b", "a")
	for _, key := range []string{"a", "b"} {
		if p := s.next(t); p.info.Key != key {
			t.Fatalf("asked %q, want %q", p.info.Key, key)
		}
		s.none(t)
		s.say(agenttool.ActionAccept)
	}
	task.askFor("a") // listed again, and changed
	s.none(t)
}

func TestAskTaskQuestionsElicitorError(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
	task.askFor("k")
	for range 3 {
		s.next(t)
		s.replies <- reply{err: errors.New("nobody there")}
	}
	if got := task.log(); len(got) != 0 {
		t.Fatalf("answers = %v for a question nobody answered", got)
	}
	s.next(t)
	s.say(agenttool.ActionAccept)
	eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
}

func TestAskTaskQuestionsReusedKey(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
	task.askFor("k")
	s.next(t)
	s.say(agenttool.ActionAccept)
	eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
	s.none(t) // the watcher has read the state without the key
	task.askFor("k")
	s.next(t)
	s.say(agenttool.ActionDecline)
	eventually(t, "the second answer", func() bool { return slices.Equal(task.log(), []string{"k:accept", "k:decline"}) })
}

func TestAskTaskQuestionsStopsAskingAFailingElicitor(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	failed := make(chan string, 8)
	askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit, OnWatchError: func(id string, _ error) { failed <- id }})
	fail := func() {
		for range elicitorFailures {
			s.next(t)
			s.replies <- reply{err: errors.New("nobody there")}
		}
		s.none(t) // four times the longest wait, and no more
	}
	task.askFor("k")
	fail()
	if len(failed) != 1 {
		t.Fatalf("reports = %d, want 1", len(failed))
	}
	task.mu.Lock()
	task.notify() // a change of nothing
	task.mu.Unlock()
	s.none(t)
	task.askFor("k2")
	fail() // the count starts over
	if len(failed) != 2 {
		t.Errorf("reports = %d, want 2", len(failed))
	}
}

func TestAskTaskQuestionsNotes(t *testing.T) {
	for _, tc := range []struct {
		name string
		play func(*testing.T, *questionTask, *scripted)
		want string
	}{
		{"taken", func(t *testing.T, task *questionTask, s *scripted) {
			s.replies <- reply{ans: agenttool.Answer{Action: agenttool.ActionAccept, By: agenttool.ByHuman, Note: "make it quick"}}
			eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
		}, "make it quick"},
		{"refused", func(t *testing.T, task *questionTask, s *scripted) {
			task.mu.Lock()
			task.refuse = 100
			task.mu.Unlock()
			s.replies <- reply{ans: agenttool.Answer{Action: agenttool.ActionAccept, Note: "make it quick"}}
			eventually(t, "the tries", func() bool { return len(task.log()) == 1+answerRetries })
		}, "did not reach the task: the task refused it. The user said: make it quick"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			a := askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
			task.askFor("k")
			s.next(t)
			tc.play(t, task, s)
			time.Sleep(20 * time.Millisecond)
			if got := notesIn(a); len(got) != 0 || len(a.State().Notes) != 0 || a.State().Steering != 0 {
				t.Fatalf("notes %q before the late result, steering %d", got, a.State().Steering)
			}
			task.finish()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.WaitForTasks(ctx); err != nil {
				t.Fatal(err)
			}
			got := notesIn(a)
			if len(got) != 1 || !strings.Contains(got[0], tc.want) || tc.name == "taken" && got[0] != tc.want {
				t.Errorf("notes after the late output = %q, want %q", got, tc.want)
			}
			// What the person said is theirs, and what the harness says of it is not.
			if n := len(a.PersonMessages()); (n == 1) != (tc.name == "taken") {
				t.Errorf("%d messages are the person's", n)
			}
		})
	}
}

// endingTask is a task an answer ends, which is seen before Answer returns.
type endingTask struct {
	notifyingTask
	replies time.Duration
}

func (t endingTask) Answer(ctx context.Context, key string, a agenttool.Answer) error {
	_ = t.notifyingTask.Answer(ctx, key, a)
	t.finish()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(t.replies):
		return nil
	}
}

// TestAskTaskQuestionsAnswerThatEndsTheTask: the model is not told that an
// answer the task took did not reach it, and an answer nobody confirms does
// not hold the late result up.
func TestAskTaskQuestionsAnswerThatEndsTheTask(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replies time.Duration
		want    string
	}{
		{"confirmed after the end", 50 * time.Millisecond, "make it quick"},
		{"never confirmed", time.Hour, lostWithdrawn + ". The user said: make it quick"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			a := askAgent(t, endingTask{notifyingTask{task}, tc.replies}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
			task.askFor("k")
			s.next(t)
			s.replies <- reply{ans: agenttool.Answer{Action: agenttool.ActionAccept, Note: "make it quick"}}
			<-task.done
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.WaitForTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if got := notesIn(a); len(got) != 1 || !strings.HasSuffix(got[0], tc.want) || tc.replies < time.Hour && got[0] != tc.want {
				t.Errorf("notes after the late output = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAskTaskQuestionsStalledIsAskedAgain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rearm time.Duration
		wake  func(*Agent)
	}{
		{"after a while", 150 * time.Millisecond, func(*Agent) {}},
		{"on retry", time.Hour, func(a *Agent) { a.RetryTaskQuestions() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			failed := make(chan string, 8)
			a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{questionTool(notifyingTask{task})}, Tasks: true, AskTaskQuestions: true, ToolElicitor: s.elicit, OnWatchError: func(id string, _ error) { failed <- id }})
			ts := a.taskState()
			ts.retryFirst, ts.retryMost, ts.rearmAfter = time.Millisecond, 2*time.Millisecond, tc.rearm
			if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
				t.Fatal(err)
			}
			defer func() { _, _ = a.CloseTasks(context.Background()) }()
			nobody := func() {
				s.next(t)
				s.replies <- reply{err: errors.New("nobody there")}
			}
			task.askFor("k")
			for range elicitorFailures {
				nobody()
			}
			tc.wake(a)
			if tc.rearm < time.Hour {
				nobody() // one try, and stopped again
				s.none(t)
				if len(failed) != 1 {
					t.Errorf("reports = %d, want 1", len(failed))
				}
			}
			s.next(t)
			s.say(agenttool.ActionAccept)
			eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
		})
	}
}

func TestRetryTaskQuestionsEndsABackOff(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{questionTool(notifyingTask{task})}, Tasks: true, AskTaskQuestions: true, ToolElicitor: s.elicit})
	ts := a.taskState()
	ts.retryFirst, ts.retryMost = time.Hour, time.Hour
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = a.CloseTasks(context.Background()) }()
	task.askFor("k")
	s.next(t)
	s.replies <- reply{err: errors.New("nobody there")}
	s.none(t)
	a.RetryTaskQuestions()
	s.next(t)
}

// TestAskTaskQuestionsStoppedTaskNote: an answer still unsent when the
// agent stops the task says so, and no note is kept once tasks close.
func TestAskTaskQuestionsStoppedTaskNote(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	task.refuse = 100
	a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{questionTool(notifyingTask{task})}, Tasks: true, AskTaskQuestions: true, ToolElicitor: s.elicit})
	ts := a.taskState()
	ts.retryFirst, ts.retryMost = time.Hour, time.Hour
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil {
		t.Fatal(err)
	}
	task.askFor("k")
	s.next(t)
	s.say(agenttool.ActionAccept)
	eventually(t, "the first try", func() bool { return len(task.log()) == 1 })
	ts.mu.Lock()
	lt := ts.live["task_q"]
	ts.mu.Unlock()
	lt.cancel(CancelReasonAborted, false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.WaitForTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := notesIn(a); len(got) != 1 || !strings.Contains(got[0], "did not reach the task: the task was stopped.") {
		t.Errorf("notes = %q", got)
	}
	ts.mu.Lock()
	ts.notes = map[string]lateNotes{"call": {}}
	ts.mu.Unlock()
	if _, err := a.CloseTasks(ctx); err != nil {
		t.Fatal(err)
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.notes) != 0 {
		t.Errorf("notes kept after CloseTasks: %v", ts.notes)
	}
}

// TestAskTaskQuestionsAnswerToAWithdrawnQuestion: an elicitor that
// answers a question the task dropped meanwhile.
func TestAskTaskQuestionsAnswerToAWithdrawnQuestion(t *testing.T) {
	task := newQuestionTask()
	asked, reply := make(chan context.Context), make(chan struct{})
	a := askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: func(ctx context.Context, _ agenttool.Elicitation) (agenttool.Answer, error) {
		asked <- ctx
		<-reply
		return agenttool.Answer{Action: agenttool.ActionAccept, By: agenttool.ByPolicy, Note: "go on"}, nil
	}})
	task.askFor("k")
	qctx := <-asked
	task.drop("k")
	<-qctx.Done()
	close(reply)
	time.Sleep(20 * time.Millisecond)
	task.finish()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.WaitForTasks(ctx); err != nil {
		t.Fatal(err)
	}
	got := notesIn(a)
	if len(got) != 1 || !strings.Contains(got[0], "The policy's answer") || !strings.Contains(got[0], "the question was withdrawn. The policy said: go on") {
		t.Errorf("notes = %q", got)
	}
	if log := task.log(); len(log) != 0 {
		t.Errorf("answers = %v for a withdrawn question", log)
	}
}

// notesIn is the text of the messages after the late output.
func notesIn(a *Agent) []string {
	var out []string
	late := false
	for _, item := range a.State().Transcript {
		if o, ok := item.(*openresponses.FunctionCallOutput); ok {
			if _, ok := openresponses.ItemLate(o); ok {
				late = true
			}
			continue
		}
		if m, ok := item.(*openresponses.Message); ok && late && m.Role != openresponses.RoleAssistant {
			out = append(out, m.Text())
		}
	}
	return out
}

func TestAskTaskQuestionsRefusedAnswer(t *testing.T) {
	for _, tc := range []struct {
		name           string
		refuse, tries  int
		reportsFailure bool
	}{
		{"sent again", 2, 3, false},
		{"given up", 10, 1 + answerRetries, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			task.refuse = tc.refuse
			failed := make(chan string, 1)
			askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit, OnWatchError: func(id string, _ error) { failed <- id }})
			task.askFor("k")
			s.next(t)
			s.say(agenttool.ActionAccept)
			eventually(t, "the tries", func() bool { return len(task.log()) == tc.tries })
			s.none(t)
			if n := len(task.log()); n != tc.tries || (len(failed) == 1) != tc.reportsFailure {
				t.Errorf("tries = %d, failures = %d", n, len(failed))
			}
		})
	}
}

func TestAskTaskQuestionsEndWithdraws(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(*Agent, *questionTask)
	}{
		{"task ends", func(_ *Agent, task *questionTask) { task.finish() }},
		{"tasks closed", func(a *Agent, _ *questionTask) { _, _ = a.CloseTasks(context.Background()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			a := askAgent(t, notifyingTask{task}, Config{AskTaskQuestions: true, ToolElicitor: s.elicit})
			task.askFor("k")
			p := s.next(t)
			tc.end(a, task)
			select {
			case <-p.ctx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the open question was not withdrawn")
			}
			if got := task.log(); len(got) != 0 {
				t.Errorf("answers = %v", got)
			}
		})
	}
}

func TestAskTaskQuestionsDroppedQuestion(t *testing.T) {
	for _, tc := range []struct {
		name string
		task func(*questionTask) agenttool.Task
	}{
		{"notified", func(q *questionTask) agenttool.Task { return notifyingTask{q} }},
		{"polled", func(q *questionTask) agenttool.Task { return q }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, s := newQuestionTask(), newScripted()
			askAgent(t, tc.task(task), Config{AskTaskQuestions: true, ToolElicitor: s.elicit, TaskQuestionPoll: 5 * time.Millisecond})
			task.askFor("k")
			p := s.next(t)
			task.drop("k")
			select {
			case <-p.ctx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the dropped question was not withdrawn")
			}
			s.none(t)
			if got := task.log(); len(got) != 0 {
				t.Errorf("answers = %v for a withdrawn question", got)
			}
			task.askFor("k")
			s.next(t)
			s.say(agenttool.ActionAccept)
			eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
		})
	}
}

func TestAskTaskQuestionsAbortWithdraws(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	var a *Agent
	hold := agenttool.New("hold", "", func(ctx context.Context, _ struct{}) (string, error) {
		task.askFor("k")
		<-ctx.Done()
		return "", ctx.Err()
	})
	a = New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{questionTool(notifyingTask{task}), hold}, Tasks: true, AskTaskQuestions: true, ToolElicitor: s.elicit})
	asked := make(chan put, 1)
	go func() {
		p := <-s.asked
		asked <- p
		a.Abort()
	}()
	if _, err := a.Prompt(context.Background(), openresponses.UserText("go")); err != nil && !errors.Is(err, context.Canceled) {
		t.Log(err)
	}
	select {
	case p := <-asked:
		select {
		case <-p.ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the open question was not withdrawn")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nothing was asked")
	}
	if _, err := a.CloseTasks(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAskTaskQuestionsOff(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	askAgent(t, notifyingTask{task}, Config{ToolElicitor: s.elicit})
	task.askFor("k")
	s.none(t)
}

func TestAskTaskQuestionsPolls(t *testing.T) {
	task, s := newQuestionTask(), newScripted()
	askAgent(t, task, Config{AskTaskQuestions: true, ToolElicitor: s.elicit, TaskQuestionPoll: 5 * time.Millisecond})
	task.askFor("k")
	s.next(t)
	s.say(agenttool.ActionAccept)
	eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
}

func TestAskTaskQuestionsInheritedElicitorAndResume(t *testing.T) {
	t.Run("run context", func(t *testing.T) {
		task, s := newQuestionTask(), newScripted()
		a := New(Config{Model: &taskModel{}, Tools: []agenttool.Tool{questionTool(notifyingTask{task})}, Tasks: true, AskTaskQuestions: true})
		ctx, cancel := context.WithCancel(agenttool.ContextWithElicitor(context.Background(), s.elicit))
		if _, err := a.Prompt(ctx, openresponses.UserText("go")); err != nil {
			t.Fatal(err)
		}
		cancel()
		task.askFor("k")
		p := s.next(t)
		if p.ctx.Err() != nil {
			t.Errorf("asking context: %v", p.ctx.Err())
		}
		s.say(agenttool.ActionAccept)
		eventually(t, "the answer", func() bool { return len(task.log()) == 1 })
		if _, err := a.CloseTasks(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("resumed", func(t *testing.T) {
		task, s := newQuestionTask(), newScripted()
		a := New(Config{Model: &taskModel{}, Tasks: true, AskTaskQuestions: true, ToolElicitor: s.elicit})
		err := a.ResumeTask(context.Background(), "call_1", questionTool(notifyingTask{task}), agenttool.Background{ID: "task_q"})
		if err != nil {
			t.Fatal(err)
		}
		task.askFor("k")
		if p := s.next(t); p.call != "call_1" || p.info.Tool != "slow" {
			t.Errorf("asked under %q, %+v", p.call, p.info)
		}
		s.say(agenttool.ActionDecline)
		eventually(t, "the answer", func() bool { return slices.Equal(task.log(), []string{"k:decline"}) })
		if _, err := a.CloseTasks(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// droppingTask has one answer it could not deliver.
type droppingTask struct {
	notifyingTask
	told chan struct{}
}

func (d droppingTask) DroppedAnswers() []error {
	select {
	case <-d.told:
		return []error{errors.New("lost")}
	default:
		return nil
	}
}

func TestAskTaskQuestionsTellsOfDroppedAnswers(t *testing.T) {
	task := newQuestionTask()
	d := droppingTask{notifyingTask{task}, make(chan struct{}, 1)}
	failed := make(chan error, 4)
	askAgent(t, d, Config{AskTaskQuestions: true, ToolElicitor: newScripted().elicit, OnWatchError: func(_ string, err error) { failed <- err }})
	d.told <- struct{}{}
	task.mu.Lock()
	task.notify()
	task.mu.Unlock()
	select {
	case err := <-failed:
		if !strings.Contains(err.Error(), "lost") {
			t.Errorf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dropped answer was not told")
	}
}
