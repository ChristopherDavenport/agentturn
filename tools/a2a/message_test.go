package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// TestWhatTheAgentTellsItsCaller: a front/a2a agent's Tell reaches the
// caller's inbox at once, in the call or after the hand-back, and is not in
// the final result.
func TestWhatTheAgentTellsItsCaller(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tasks bool
	}{{"handed back", true}, {"in the call", false}} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			releaseWork := sync.OnceFunc(func() { close(release) })
			work := agenttool.New("work", "says where it is, and works until released", func(ctx context.Context, _ struct{}) (string, error) {
				err := fronta2a.Tell(ctx, "halfway")
				<-release
				return "worked", err
			})
			exec := fronta2a.New(agentturn.Config{Name: "Worker", Model: worksThenReads{}, Tools: []agenttool.Tool{work}})
			card := &a2a.AgentCard{Name: "Remote", Capabilities: a2a.AgentCapabilities{Streaming: true}}
			expose(t, a2asrv.NewJSONRPCHandler(exec.RequestHandler()), card)
			client, err := dial(card)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Destroy() })
			t.Cleanup(releaseWork)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			sink := &fakeSink{}
			ctx = agenttool.ContextWithEvents(ctx, sink)
			var local agenttool.LocalTasks
			if tc.tasks {
				ctx = agenttool.ContextWithTasks(ctx, &local)
			}
			var res agenttool.Result
			done := make(chan struct{})
			go func() {
				defer close(done)
				res, err = New(client, card, WithHandBack()).Execute(ctx, agenttool.Call{ID: "c1", Args: followArgs})
			}()
			// The work is not released: this is while the agent works.
			waitFor(t, "the message", func() bool { return len(sink.events()) > 0 })
			releaseWork()
			<-done
			if err != nil {
				t.Fatal(err)
			}
			ev := sink.events()[0]
			var data struct {
				Agent, Task, Text, State string
				MessageID                string `json:"message_id"`
			}
			if err := json.Unmarshal(ev.Data, &data); err != nil {
				t.Fatal(err)
			}
			if ev.Name != MessageEvent || data.MessageID == "" || ev.ID != data.Task+"/message/"+data.MessageID ||
				data.Agent != "Remote" || data.Text != "halfway" || data.State != "working" {
				t.Errorf("event = %s %s %s", ev.Name, ev.ID, ev.Data)
			}
			if tc.tasks {
				if res.Task == nil {
					t.Fatalf("result = %+v, want the task handed back", res)
				}
				completedWith(t, res.Task, "read: go")
			} else if res.Output.Text != "read: go" {
				t.Errorf("result = %q", res.Output.Text)
			}
		})
	}
}

// marked is a status that says text to the caller.
func marked(info a2a.TaskInfoProvider, text string) *a2a.TaskStatusUpdateEvent {
	msg := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: text})
	msg.SetMeta(fronta2a.MetaMessage, true)
	return a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, msg)
}

// TestAPolledMessageIsOneEvent: tasks/get shows one status again and again,
// and a message with no ID is told apart by its text.
func TestAPolledMessageIsOneEvent(t *testing.T) {
	for _, noID := range []bool{false, true} {
		t.Run(fmt.Sprintf("no ID %v", noID), func(t *testing.T) {
			f := newFollowing(t)
			task := f.found()
			say := func(text string) {
				f.tell(func(info a2a.TaskInfoProvider) a2a.Event {
					ev := marked(info, text)
					if noID {
						ev.Status.Message.ID = ""
					}
					return ev
				})
			}
			say("one")
			f.reported("one")
			seen := f.net.gets.Load()
			waitFor(t, "more polls", func() bool { return f.net.gets.Load() > seen+3 })
			f.reported("one")
			say("two")
			f.reported("one", "two")
			evs := f.sink.events()
			if evs[0].ID == evs[1].ID || noID && !strings.HasSuffix(evs[0].ID, "/message/"+sigOf([]byte("one"))) {
				t.Errorf("event ids %q and %q", evs[0].ID, evs[1].ID)
			}
			f.art("m1", "the answer")
			f.complete()
			completedWith(t, task, "the answer")
		})
	}
}

// TestAResumedTaskTellsTheMessageItFinds: one sent while nobody followed.
func TestAResumedTaskTellsTheMessageItFinds(t *testing.T) {
	f := newFollowing(t)
	f.tool.pollInterval = time.Hour // only the read that finds it
	ctx := context.Background()
	sent, err := f.tool.client.SendMessage(ctx, &a2a.MessageSendParams{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.TextPart{Text: "go"}),
		Config:  &a2a.MessageSendConfig{Blocking: new(bool)},
	})
	if err != nil {
		t.Fatal(err)
	}
	id := sent.TaskInfo().TaskID
	f.tell(func(info a2a.TaskInfoProvider) a2a.Event { return marked(info, "while you were away") })
	waitFor(t, "the message on the task", func() bool {
		task, err := f.tool.client.GetTask(ctx, &a2a.TaskQueryParams{ID: id})
		return err == nil && task.Status.Message != nil
	})
	task, err := f.tool.ResumeTask(agenttool.ContextWithEvents(ctx, f.sink), agenttool.Background{ID: string(id)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = task.Cancel(ctx) })
	f.reported("while you were away")
}

func TestAMessageLeavesAHeldTaskHeld(t *testing.T) {
	info := a2a.TaskInfo{TaskID: "t1", ContextID: "ctx"}
	held := a2a.NewMessageForTask(a2a.MessageRoleAgent, info, a2a.TextPart{Text: "held"})
	held.SetMeta(fronta2a.MetaHeld, map[string]any{"tasks": float64(1)})
	said := marked(info, "psst")
	for _, ev := range []a2a.Event{said, &a2a.Task{ID: "t1", ContextID: "ctx", Status: said.Status}} {
		var out outcome
		out.absorb(a2a.NewStatusUpdateEvent(info, a2a.TaskStateWorking, held))
		out.absorb(ev)
		if !out.held || out.heldNew || out.heldID != held.ID || out.heldOn == nil || out.status != nil || out.said == nil {
			t.Errorf("%T: held %v new %v id %q on %v status %v said %v", ev, out.held, out.heldNew, out.heldID, out.heldOn, out.status, out.said)
		}
	}
}
