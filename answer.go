package agentturn

// The tool a model answers a held task's question with, for
// [Config.AskTaskQuestions]. Experimental, as agenttool RFC 0002 is.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
)

// TaskAnswerTool is the name of the tool the agent offers the model under
// [Config.AskTaskQuestions] to answer a question one of its tasks waits
// on. It takes the task's id, the question's key, an action, accept or
// decline, and for an accept the content the question's form asks for.
// It is a call like any other, which [Config.BeforeToolCall] sees, and it
// claims its facts (agenttool.Factual) as a call of itself whose
// arguments add "tool", the name of the tool whose task asks, so a rule
// can be written for one provider's questions. A tool of the host's own
// with the name stands in its place.
//
// Experimental: agenttool RFC 0002.
const TaskAnswerTool = "task_answer"

// ReplyTask is a task whose questions are answered by a later call of the
// tool that started it, as tools/a2a's are by the next message to a
// conversation, so [TaskAnswerTool] is not how to answer them.
//
// Experimental: agenttool RFC 0002.
type ReplyTask interface {
	agenttool.Task
	// ReplyTo returns the conversation a later call names to answer the
	// question key, empty for one that names none, and false when no
	// later call can answer it.
	ReplyTo(key string) (conversation string, ok bool)
}

const taskAnswerDesc = "Answer a question one of your tasks is waiting on, when a message told you to. Give the task's id and the question's key from that message, action accept with the content it asks for, or decline."

var taskAnswerSchema = json.RawMessage(`{"type":"object","properties":{` +
	`"id":{"type":"string","description":"the task's id"},` +
	`"key":{"type":"string","description":"the question's key"},` +
	`"action":{"type":"string","enum":["accept","decline"]},` +
	`"content":{"type":"object","description":"on accept, the fields the question asks for"}},` +
	`"required":["id","key","action"],"additionalProperties":false}`)

type taskAnswerArgs struct {
	ID      string          `json:"id"`
	Key     string          `json:"key"`
	Action  string          `json:"action"`
	Content json.RawMessage `json:"content,omitempty"`
}

// holdsCall reports whether t holds the call callID.
func holdsCall(t Transcript, callID string) bool {
	return slices.ContainsFunc(t, func(it openresponses.Item) bool {
		call, ok := it.(*openresponses.FunctionCall)
		return ok && call.CallID == callID
	})
}

// liveByID is the task held under id, nil when none is.
func (ts *agentTasks) liveByID(id string) *liveTask {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.live[id]
}

// answerTool is [TaskAnswerTool] over the agent's tasks.
func (ts *agentTasks) answerTool() agenttool.Tool {
	return agenttool.NewFunc(TaskAnswerTool, taskAnswerDesc, taskAnswerSchema, func(ctx context.Context, call agenttool.Call) (agenttool.Result, error) {
		text, err := ts.answerCall(ctx, call.Args)
		if err != nil {
			return agenttool.Result{}, err
		}
		return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: text}}, nil
	}, agenttool.WithFacts(ts.answerFacts))
}

// answerFacts claims the call with the name of the tool whose task it
// answers, whatever the model wrote there.
func (ts *agentTasks) answerFacts(_ context.Context, raw json.RawMessage) (agenttool.Facts, error) {
	var in taskAnswerArgs
	if err := json.Unmarshal(raw, &in); err != nil {
		return agenttool.Facts{}, fmt.Errorf("invalid arguments: %w", err)
	}
	lt := ts.liveByID(in.ID)
	if lt == nil {
		return agenttool.Facts{}, nil
	}
	args, err := json.Marshal(struct {
		taskAnswerArgs
		Tool string `json:"tool"`
	}{in, lt.tool})
	if err != nil {
		return agenttool.Facts{}, err
	}
	return agenttool.Facts{Calls: []agenttool.FactCall{{Args: args, Text: fmt.Sprintf("answer a question of the task %s's call started (%s)", lt.tool, in.Action)}}}, nil
}

var errNoSuchQuestion = errors.New("no such question: it was withdrawn or already answered, or the task has ended")

// answerCall is one call of [TaskAnswerTool].
func (ts *agentTasks) answerCall(ctx context.Context, raw json.RawMessage) (string, error) {
	var in taskAnswerArgs
	if err := json.Unmarshal(raw, &in); err != nil {
		return "", fmt.Errorf("invalid arguments: %w", err)
	}
	action := agenttool.Action(in.Action)
	if action != agenttool.ActionAccept && action != agenttool.ActionDecline {
		return "", fmt.Errorf("invalid arguments: action %q is not accept or decline", in.Action)
	}
	// Only a task of a call this conversation holds is its to answer.
	transcript, _ := TranscriptFromContext(ctx)
	lt := ts.liveByID(in.ID)
	if lt == nil || !holdsCall(transcript, lt.callID) {
		return "", fmt.Errorf("no such task %q: it has ended, or is not one of this conversation's", in.ID)
	}
	answerer, ok := lt.task.(agenttool.TaskAnswerer)
	if !ok {
		return "", errNoSuchQuestion
	}
	st, err := lt.task.State(ctx)
	if err != nil {
		return "", fmt.Errorf("the task could not be read: %w", err)
	}
	q, listed := st.Questions[in.Key]
	if !listed || st.Status.Terminal() {
		return "", errNoSuchQuestion
	}
	if p, ok := lt.task.(PermissionTask); ok {
		if _, permission := p.Permission(in.Key); permission {
			return "", errors.New("that question asks for a permission, which is not yours to give: the harness asks the person")
		}
	}
	if q.URL != "" {
		return "", errors.New("that question is answered by a person at a URL, not by you")
	}
	if p, ok := lt.task.(ReplyTask); ok {
		if conversation, ok := p.ReplyTo(in.Key); ok {
			return "", errors.New("that question is not answered with " + TaskAnswerTool + ": " + replyHow(lt.tool, conversation))
		}
	}
	answer := agenttool.Answer{Action: action, Content: in.Content, By: agenttool.ByAgent}
	if err := q.Check(answer); err != nil {
		return "", fmt.Errorf("the answer does not fit the question: %w", err)
	}
	if !lt.claim(in.Key) {
		return "", errNoSuchQuestion
	}
	if err := answerer.Answer(ctx, in.Key, answer); err != nil {
		lt.unclaim(in.Key)
		return "", fmt.Errorf("the task refused the answer: %w", err)
	}
	return "Delivered. What the task does next follows as the late result of the call that started it.", nil
}

// replyHow says how a [ReplyTask]'s question is answered.
func replyHow(tool, conversation string) string {
	if conversation == "" {
		return fmt.Sprintf("send your reply by calling the %s tool again with it as the input, naming no conversation.", tool)
	}
	return fmt.Sprintf("send your reply by calling the %s tool with it as the input and conversation %q.", tool, conversation)
}

// claim marks the question key answered, false when it already is.
func (lt *liveTask) claim(key string) bool {
	lt.mu.Lock()
	defer lt.mu.Unlock()
	if lt.answered[key] {
		return false
	}
	if lt.answered == nil {
		lt.answered = map[string]bool{}
	}
	lt.answered[key] = true
	return true
}

func (lt *liveTask) unclaim(key string) {
	lt.mu.Lock()
	defer lt.mu.Unlock()
	delete(lt.answered, key)
}
