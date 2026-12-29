package agentturn

// The harness's answering of a held task's questions, for
// [Config.AskTaskQuestions]. Experimental, as agenttool RFC 0002 is.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// taskQuestionPoll is [Config.TaskQuestionPoll] when it is zero.
const taskQuestionPoll = time.Second

// The waits before a question is tried again: the first, doubling to the
// most.
const (
	askRetryFirst = 2 * time.Second
	askRetryMost  = time.Minute
)

// answerRetries is how many times an answer the task refused is sent
// again before the question is given up.
const answerRetries = 3

// elicitorFailures is how many times in a row a task's elicitor may fail
// before the agent stops asking until the task changes, so a task held
// for hours with nobody to ask writes no more records of asking.
const elicitorFailures = 5

// askRearm is how long after the agent stops asking it tries once more.
const askRearm = 10 * time.Minute

// askSettle is how long a task's end waits for its asking to stop, so the
// notes of its answers go with the late result.
const askSettle = time.Second

// answerGrace is how long an answer on its way may still be taken once its
// task has ended. It is under askSettle, which waits for it.
const answerGrace = askSettle / 2

// TaskQuestion is a held task's question put to the elicitor after the
// call that started the task returned ([Config.AskTaskQuestions]). The
// call is on the elicitor's context as agenttool.CallFrom too, as for a
// question a tool asks mid-call.
//
// Experimental: agenttool RFC 0002.
type TaskQuestion struct {
	// CallID and Tool are the call that handed the task back.
	CallID, Tool string
	// TaskID is the task's, and Key the question's in its state.
	TaskID, Key string
}

// PermissionTask is implemented by a task some of whose questions ask for
// a permission rather than for information: a call another agent's policy
// escalated to its caller. Under [Config.AskTaskQuestions] such a
// question is put to the elicitor with the call on its context
// ([AskedCallFrom]), and is the host's to decide, never a model's.
//
// Experimental: agenttool RFC 0002.
type PermissionTask interface {
	agenttool.Task
	// Permission returns the call the question key asks to allow, and
	// whether the question is one that does.
	Permission(key string) (AskedCall, bool)
}

// AnswerDropper is a task that may take an answer and then be unable to
// deliver it, as one whose answers go on together is. Under
// [Config.AskTaskQuestions] each such answer is told to
// [Config.OnWatchError].
//
// Experimental: agenttool RFC 0002.
type AnswerDropper interface {
	agenttool.Task
	// DroppedAnswers returns an error for each answer Answer took that
	// will not be delivered, each once.
	DroppedAnswers() []error
}

// tellDropped reports the answers lt's task took and dropped.
func (ts *agentTasks) tellDropped(lt *liveTask) {
	if d, ok := lt.task.(AnswerDropper); ok {
		for _, err := range d.DroppedAnswers() {
			ts.questionFailed(lt, fmt.Errorf("agentturn: task %s: %w", lt.task.ID(), err))
		}
	}
}

type taskQuestionKey struct{}

// TaskQuestionFrom returns the task question the elicitor on ctx is
// being asked, when the agent asked it for a held task.
//
// Experimental: agenttool RFC 0002.
func TaskQuestionFrom(ctx context.Context) (TaskQuestion, bool) {
	q, ok := ctx.Value(taskQuestionKey{}).(TaskQuestion)
	return q, ok
}

// toolElicitor is the elicitor a call of a run under ctx asks through:
// [Config.ToolElicitor], else the one ctx carries, else nil.
func toolElicitor(cfg Config, ctx context.Context) agenttool.Elicitor {
	if cfg.ToolElicitor != nil {
		return cfg.ToolElicitor
	}
	inherited, _ := agenttool.ElicitorFrom(ctx)
	return inherited
}

// questionsOf sets on lt what answering its task's questions needs, when
// cfg asks for it and there is someone to ask. ctx is the context of the
// run or the resume the task came from.
func questionsOf(lt *liveTask, cfg Config, ctx context.Context) {
	if !cfg.AskTaskQuestions {
		return
	}
	lt.elicit = toolElicitor(cfg, ctx)
	lt.poll = cfg.TaskQuestionPoll
	if lt.poll <= 0 {
		lt.poll = taskQuestionPoll
	}
}

// askedQuestion is what the agent remembers of one question of a task.
type askedQuestion struct {
	// done is set once the task took the answer, or the agent gave up.
	done bool
	// answer is the answer the task has not taken, to be sent again, and
	// note what was said with it, for the model once the task has it.
	answer *agenttool.Answer
	note   openresponses.Item
	// permission is set for a question that asks for one, whose answer
	// nothing tells the model of.
	permission bool
	// at is when to try again, and wait the wait that led to it.
	at     time.Time
	wait   time.Duration
	failed int
}

// RetryTaskQuestions asks again, at once, every held task's question that
// waits because the elicitor failed, those the agent stopped asking
// included ([Config.AskTaskQuestions]): for a host to call when somebody
// who can answer arrives.
//
// Experimental: agenttool RFC 0002.
func (a *Agent) RetryTaskQuestions() {
	ts := a.taskState()
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.retries++
	if ts.retry != nil {
		close(ts.retry)
		ts.retry = nil
	}
}

// retrying is how many times [Agent.RetryTaskQuestions] has been called,
// and a channel closed at the next call.
func (ts *agentTasks) retrying() (int, <-chan struct{}) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.retry == nil {
		ts.retry = make(chan struct{})
	}
	return ts.retries, ts.retry
}

// ask puts the questions of lt's task to lt's elicitor, one at a time in
// the order of their keys, until the task ends or ctx is done: the task
// was cancelled or the agent's tasks closed.
func (ts *agentTasks) ask(ctx context.Context, lt *liveTask) {
	answerer := lt.task.(agenttool.TaskAnswerer)
	notifier, _ := lt.task.(agenttool.TaskNotifier)
	// What the answerer says with an answer is kept until the task has the
	// answer, then held with the task for its late result.
	var said openresponses.Item
	elicit := answerNoting(lt.elicit, func(note openresponses.Item, _ string) { said = note })
	ctx = agenttool.ContextWithElicitor(ctx, elicit)
	first, most := ts.askRetry()
	asked := map[string]*askedQuestion{}
	// lost tells the model of an answer the task never took.
	lost := func(q *askedQuestion, why string) {
		if q.answer != nil {
			if !q.permission {
				lt.hold(lostAnswerNote(lt, *q.answer, why))
			}
			q.answer, q.note = nil, nil
		}
	}
	// why is why an answer given now would not reach the task.
	why := func() string {
		lt.mu.Lock()
		defer lt.mu.Unlock()
		if lt.why != "" || ts.closed.Err() != nil {
			return lostStopped
		}
		return lostWithdrawn
	}
	defer func() {
		for _, k := range slices.Sorted(maps.Keys(asked)) {
			lost(asked[k], why())
		}
		ts.tellDropped(lt)
	}()
	// failures counts the elicitor's in a row, and gaveUp is the state at
	// which the agent stopped asking, empty while it asks.
	failures, gaveUp := 0, ""
	// rearm is when a stopped asking is tried once more, reported whether
	// the stop has been told, and retries the calls of
	// RetryTaskQuestions seen.
	var rearm time.Time
	reported := false
	retries, _ := ts.retrying()
	// again has every waiting question asked at once.
	again := func() {
		gaveUp = ""
		for _, q := range asked {
			q.at, q.wait = time.Time{}, 0
		}
	}
	for ctx.Err() == nil {
		n, retryAsked := ts.retrying()
		if n != retries {
			retries, failures, reported = n, 0, false
			again()
		}
		// The channel before the state, so no change is missed.
		var changed <-chan struct{}
		if notifier != nil {
			changed = notifier.Changed()
		}
		st, err := lt.task.State(ctx)
		ts.tellDropped(lt)
		if ctx.Err() != nil || err == nil && st.Status.Terminal() {
			return
		}
		var retry time.Time
		if err == nil {
			keys := slices.Sorted(maps.Keys(st.Questions))
			// A key no longer listed is forgotten: listed again, it is a
			// new question.
			for k, q := range asked {
				if _, ok := st.Questions[k]; !ok {
					lost(q, lostWithdrawn)
					delete(asked, k)
				}
			}
			switch {
			case gaveUp == "":
			case gaveUp != stateOfAsking(st):
				failures, reported = 0, false
				again()
			case !time.Now().Before(rearm):
				// One try: another failure stops it again.
				failures = elicitorFailures - 1
				again()
			}
			key, ok := "", false
			now := time.Now()
			for _, k := range keys {
				q := asked[k]
				if q != nil && q.done || gaveUp != "" && (q == nil || q.answer == nil) {
					continue
				}
				if q == nil || !now.Before(q.at) {
					key, ok = k, true
					break
				}
				if retry.IsZero() || q.at.Before(retry) {
					retry = q.at
				}
			}
			if ok {
				q := asked[key]
				if q == nil {
					q = &askedQuestion{}
					asked[key] = q
				}
				later := func() {
					q.wait = min(max(2*q.wait, first), most)
					q.at = time.Now().Add(q.wait)
				}
				if q.answer == nil {
					qctx := context.WithValue(ctx, taskQuestionKey{}, TaskQuestion{CallID: lt.callID, Tool: lt.tool, TaskID: lt.task.ID(), Key: key})
					said = nil
					if p, ok := lt.task.(PermissionTask); ok {
						if call, ok := p.Permission(key); ok {
							q.permission = true
							qctx = ContextWithAskedCall(qctx, call)
						}
					}
					ans, err, withdrawn := askOpen(qctx, lt, notifier, changed, key, elicit, st.Questions[key])
					if withdrawn {
						// The task no longer asks it. An answer given all
						// the same reaches nothing.
						if err == nil && ans.Action != agenttool.ActionCancel && !q.permission {
							lt.hold(lostAnswerNote(lt, ans, why()))
						}
						delete(asked, key)
						continue
					}
					if ctx.Err() != nil {
						if err == nil {
							q.answer = &ans
						}
						return
					}
					if err != nil {
						// Nobody answered: the question waits.
						later()
						if failures++; failures >= elicitorFailures {
							gaveUp = stateOfAsking(st)
							rearm = time.Now().Add(ts.askStall())
							if !reported {
								reported = true
								ts.questionFailed(lt, fmt.Errorf("agentturn: task %s: asking question %q failed %d times, waiting for the task to change: %w", lt.task.ID(), key, failures, err))
							}
						}
						continue
					}
					failures = 0
					q.answer, q.note, q.wait = &ans, said, 0
				}
				err := ts.answer(ctx, lt, answerer, key, *q.answer)
				switch {
				case err == nil:
					lt.hold(q.note)
					q.done, q.answer, q.note = true, nil, nil
				case ctx.Err() != nil:
					return
				case q.failed >= answerRetries:
					lost(q, lostRefused)
					q.done = true
					ts.questionFailed(lt, fmt.Errorf("agentturn: task %s: answer to question %q refused, given up: %w", lt.task.ID(), key, err))
				default:
					q.failed++
					later()
				}
				continue
			}
		}
		// A task that does not say when it changes is polled, as is one
		// whose state could not be read.
		if notifier == nil || err != nil {
			if at := time.Now().Add(lt.poll); retry.IsZero() || at.Before(retry) {
				retry = at
			}
		}
		if err == nil && gaveUp != "" && (retry.IsZero() || rearm.Before(retry)) {
			retry = rearm
		}
		var timer <-chan time.Time
		if !retry.IsZero() {
			timer = time.After(time.Until(retry))
		}
		select {
		case <-changed:
			// A refused answer is sent again at the next change.
			for _, q := range asked {
				if q.answer != nil {
					q.at = time.Time{}
				}
			}
		case <-timer:
		case <-retryAsked:
		case <-lt.task.Done():
			return
		case <-ctx.Done():
			return
		}
	}
}

// answer gives lt's task the answer to its question key, under ctx. An end of
// the task does not cut it off at once: that is often the answer's own doing,
// and a poll may read it before the answer's reply is in.
func (ts *agentTasks) answer(ctx context.Context, lt *liveTask, to agenttool.TaskAnswerer, key string, ans agenttool.Answer) error {
	actx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	defer context.AfterFunc(ctx, func() {
		if lt.ended() {
			select {
			case <-time.After(answerGrace):
			case <-ts.closed.Done():
			case <-actx.Done():
			}
		}
		cancel()
	})()
	return to.Answer(actx, key, ans)
}

// askStall is how long after the asking stops it is tried again.
func (ts *agentTasks) askStall() time.Duration {
	if ts.rearmAfter > 0 {
		return ts.rearmAfter
	}
	return askRearm
}

// stateOfAsking is what of a task's state a change of starts asking again:
// its status and the keys of its questions.
func stateOfAsking(st agenttool.TaskState) string {
	return fmt.Sprintf("%s %q", st.Status, slices.Sorted(maps.Keys(st.Questions)))
}

// Why an answer did not reach its task.
const (
	lostWithdrawn = "the question was withdrawn"
	lostRefused   = "the task refused it"
	lostStopped   = "the task was stopped"
)

// lostAnswerNote is what the model reads of an answer its task never took:
// the harness's words, with what the answerer said named for them.
func lostAnswerNote(lt *liveTask, ans agenttool.Answer, why string) openresponses.Item {
	whose := "The user's"
	switch ans.By {
	case agenttool.ByPolicy:
		whose = "The policy's"
	case agenttool.ByAgent:
		whose = "Another agent's"
	}
	text := fmt.Sprintf("%s answer to a question of your call %q (%q) did not reach the task: %s.", whose, oneLine(lt.callID), oneLine(lt.tool), why)
	if ans.Note != "" {
		text += " " + saidBy(ans.By, ans.Note)
	}
	return openresponses.DeveloperText(text)
}

// hold keeps a note of one of the task's answers for its late result.
func (lt *liveTask) hold(note openresponses.Item) {
	if note == nil {
		return
	}
	lt.mu.Lock()
	defer lt.mu.Unlock()
	lt.notes = append(lt.notes, note)
}

// lateNotes are the notes held for the late output of one call's task.
type lateNotes struct {
	task  string
	items []openresponses.Item
}

// keepTaskNotes hands the notes held on lt to its late result, after its
// asking has stopped or askSettle has passed.
func (ts *agentTasks) keepTaskNotes(lt *liveTask) {
	if lt.asked == nil {
		return
	}
	select {
	case <-lt.asked:
	case <-time.After(askSettle):
	}
	lt.mu.Lock()
	items := lt.notes
	lt.notes = nil
	lt.mu.Unlock()
	if len(items) == 0 {
		return
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.isClosed {
		return
	}
	if ts.notes == nil {
		ts.notes = map[string]lateNotes{}
	}
	ts.notes[lt.callID] = lateNotes{task: lt.task.ID(), items: items}
}

// takeNotes removes and returns the notes held for the late output of the
// call callID's task.
func (ts *agentTasks) takeNotes(callID, task string) []openresponses.Item {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	n, ok := ts.notes[callID]
	if !ok || n.task != task {
		return nil
	}
	delete(ts.notes, callID)
	return n.items
}

// sayAfterLate appends, after the late output item, the notes of the
// answers its task was given, as a note said under a call: held for the
// call, then appended. Only a transcript that holds the call is told.
func (r *runner) sayAfterLate(item openresponses.Item) error {
	out, ok := item.(*openresponses.FunctionCallOutput)
	if !ok || r.tasks == nil {
		return nil
	}
	late, ok := openresponses.ItemLate(out)
	if !ok {
		return nil
	}
	// Taken whether or not they are said, so none is kept for good.
	notes := r.tasks.takeNotes(out.CallID, late.Task)
	if !slices.ContainsFunc(r.transcript, func(it openresponses.Item) bool {
		call, ok := it.(*openresponses.FunctionCall)
		return ok && call.CallID == out.CallID
	}) {
		return nil
	}
	for _, note := range notes {
		n := Note{Item: note, Mode: InputTool, CallID: out.CallID}
		r.hold(n)
		if err := r.notesHeld(); err != nil {
			return err
		}
		before := len(r.transcript)
		err := r.appendOne(n.Item, n.Mode, Trigger{}, Trigger{})
		if len(r.transcript) > before {
			r.notes = slices.DeleteFunc(r.notes, func(h Note) bool { return sameNote(h, n) })
		}
		if err != nil {
			return err
		}
		if err := r.notesHeld(); err != nil {
			return err
		}
	}
	return nil
}

// askOpen asks q, lt's question key, and watches the task while the question
// is open: one the task no longer lists, or a task that has ended, has the
// asking context cancelled and withdrawn reported. changed is the channel
// obtained before the state that listed key. It returns once elicit has.
func askOpen(ctx context.Context, lt *liveTask, notifier agenttool.TaskNotifier, changed <-chan struct{}, key string, elicit agenttool.Elicitor, q agenttool.Elicitation) (ans agenttool.Answer, err error, withdrawn bool) {
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ans, err = elicit(actx, q)
	}()
	// listed reads the task, and is true when it cannot be read.
	listed := func() (bool, error) {
		st, err := lt.task.State(ctx)
		if err != nil {
			return true, err
		}
		_, ok := st.Questions[key]
		return ok && !st.Status.Terminal(), nil
	}
	var stateErr error
	for {
		var timer <-chan time.Time
		if notifier == nil || stateErr != nil {
			timer = time.After(lt.poll)
		}
		select {
		case <-done:
			ok, _ := listed()
			return ans, err, !ok
		case <-changed:
		case <-timer:
		case <-lt.task.Done():
			cancel()
			<-done
			return ans, err, true
		case <-ctx.Done():
			<-done
			return ans, err, true
		}
		if notifier != nil {
			changed = notifier.Changed()
		}
		var ok bool
		if ok, stateErr = listed(); !ok {
			cancel()
			<-done
			return ans, err, true
		}
	}
}

// askRetry is the first and the longest wait between tries.
func (ts *agentTasks) askRetry() (time.Duration, time.Duration) {
	first, most := ts.retryFirst, ts.retryMost
	if first <= 0 {
		first = askRetryFirst
	}
	if most <= 0 {
		most = askRetryMost
	}
	return first, most
}

// questionFailed tells [Config.OnWatchError] of a question given up.
func (ts *agentTasks) questionFailed(lt *liveTask, err error) {
	ts.a.mu.Lock()
	report := ts.a.cfg.OnWatchError
	ts.a.mu.Unlock()
	if report != nil {
		report(lt.task.ID(), err)
	}
}
