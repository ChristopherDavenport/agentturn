package a2a

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// sentOn is an A2A task of another agent as a harness has it from an MCP
// server that sends to agents (a2a-mcp): a task that server owns, whose cancel
// is the A2A task's, and which ends when the agent's events do.
type sentOn struct {
	h    a2asrv.RequestHandler
	id   a2a.TaskID
	done chan struct{}
	end  atomic.Value // a2a.TaskState
}

// sendOn sends msg to h, and returns its task once the agent has named it.
func sendOn(h a2asrv.RequestHandler, msg *a2a.Message) *sentOn {
	t := &sentOn{h: h, done: make(chan struct{})}
	named := make(chan struct{})
	go func() {
		defer close(t.done)
		for ev, err := range h.OnSendMessageStream(context.Background(), &a2a.MessageSendParams{Message: msg}) {
			if err != nil {
				return
			}
			if t.id == "" {
				t.id = ev.TaskInfo().TaskID
				close(named)
			}
			if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
				t.end.Store(st.Status.State)
			}
		}
	}()
	<-named
	return t
}

func (t *sentOn) ID() string            { return "agents/" + string(t.id) }
func (t *sentOn) Done() <-chan struct{} { return t.done }
func (t *sentOn) Cancel(ctx context.Context) error {
	_, err := t.h.OnCancelTask(ctx, &a2a.TaskIDParams{ID: t.id})
	return err
}
func (t *sentOn) State(context.Context) (agenttool.TaskState, error) {
	st := agenttool.TaskState{ID: t.ID(), Status: agenttool.TaskWorking}
	select {
	case <-t.done:
	default:
		return st, nil
	}
	if t.end.Load() == a2a.TaskStateCanceled {
		st.Status = agenttool.TaskCancelled
		return st, nil
	}
	res := agenttool.Text("the other agent is done")
	st.Status, st.Result = agenttool.TaskCompleted, &res
	return st, nil
}

// TestACancelReachesTheAgentsAgent: the cancel of a task whose agent sent work
// to an agent of its own has stopped that one too by the time it is answered, for
// a host that says such work ends, whether the first waits on the work or was only just told of it.
func TestACancelReachesTheAgentsAgent(t *testing.T) {
	for _, held := range []bool{true, false} {
		name := map[bool]string{true: "while the first waits on it", false: "as it is handed back"}[held]
		t.Run(name, func(t *testing.T) {
			digging, dug := make(chan struct{}), make(chan struct{})
			dig := agenttool.NewFunc("dig", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				close(digging)
				<-ctx.Done()
				close(dug)
				return agenttool.Result{}, ctx.Err()
			})
			inner := &countingModel{inner: callsThenDone{"dig"}}
			second := New(agentturn.Config{Model: inner, Tools: []agenttool.Tool{dig}}).RequestHandler()
			var sent *sentOn
			send := agenttool.NewFunc("send", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
				sent = sendOn(second, userMessage("dig"))
				<-digging
				if !held {
					<-ctx.Done()
				}
				res := agenttool.Text("sent")
				res.Task = sent
				return res, nil
			})
			outer, store := &countingModel{inner: callsThenDone{"send"}}, &MemoryStore{}
			exec := New(agentturn.Config{Model: outer, Tools: []agenttool.Tool{send}, Tasks: true}, aliceAsks, WithConversationStore(store),
				WithEndedTasks(func(k agentturn.KeptTask) bool { return k.Tool == "send" }))
			h := exec.RequestHandler()
			stream := events(t, h, userMessage("go"))
			id := (<-stream).TaskInfo().TaskID
			<-digging
			if held {
				for ev := range stream {
					if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Status.Message != nil && st.Status.Message.Metadata[MetaHeld] != nil {
						break
					}
				}
			}
			asked := outer.count()
			canceledOnce(t, exec, h, store, id, stream)
			select {
			case <-dug:
			default:
				t.Fatal("the agent's agent works on after the cancel was answered")
			}
			if task, err := second.OnGetTask(context.Background(), &a2a.TaskQueryParams{ID: sent.id}); err != nil || task.Status.State != a2a.TaskStateCanceled {
				t.Errorf("its task = %+v, %v, want it canceled", task, err)
			}
			if outer.count() != asked || inner.count() != 1 {
				t.Errorf("the models were asked %d and %d times, want %d and 1", outer.count(), inner.count(), asked)
			}
		})
	}
}

// TestACancelOfARunNoClaimNames: a run whose cancel is registered is stopped,
// though no conversation is held for its task.
func TestACancelOfARunNoClaimNames(t *testing.T) {
	stopped := 0
	exec := New(agentturn.Config{Model: callsThenDone{"none"}})
	exec.cancels["t1"] = func() { stopped++ }
	q := &capture{}
	if err := exec.Cancel(context.Background(), &a2asrv.RequestContext{TaskID: "t1", ContextID: "c1"}, q); err != nil {
		t.Fatal(err)
	}
	if stopped != 1 || len(q.events) != 1 || q.events[0].(*a2a.TaskStatusUpdateEvent).Status.State != a2a.TaskStateCanceled {
		t.Errorf("stopped %d times, events %+v, want the run stopped and the task canceled", stopped, q.events)
	}
}

// TestAGrantAfterTheCancelRunsNothing: a person who allows a call once its task
// was canceled allows nothing.
func TestAGrantAfterTheCancelRunsNothing(t *testing.T) {
	var ran atomic.Int32
	deploy := agenttool.NewFunc("deploy", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
		ran.Add(1)
		return agenttool.Text("deployed"), nil
	})
	asked := make(chan struct{})
	model, store := &countingModel{inner: callsThenDone{"deploy"}}, &MemoryStore{}
	exec := New(agentturn.Config{Model: model, Tools: []agenttool.Tool{deploy},
		BeforeToolCall: func(context.Context, agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
			return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "deploys are asked"}, nil
		},
		ToolElicitor: func(ctx context.Context, _ agenttool.Elicitation) (agenttool.Answer, error) {
			close(asked)
			<-ctx.Done()
			return agenttool.Answer{Action: agenttool.ActionAccept}, nil
		}}, aliceAsks, WithConversationStore(store))
	h := exec.RequestHandler()
	stream := events(t, h, userMessage("go"))
	id := (<-stream).TaskInfo().TaskID
	<-asked
	canceledOnce(t, exec, h, store, id, stream)
	if ran.Load() != 0 || model.count() != 1 {
		t.Errorf("the call ran %d times and the model was asked %d, want 0 and 1", ran.Load(), model.count())
	}
}
