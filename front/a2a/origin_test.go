package a2a

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// entriesByKind stands in for a session recorder: the entry of an item is
// its type, and an item it does not hold has none.
type entriesByKind struct{ lacks string }

func (entriesByKind) SessionOf(context.Context) string { return "agents-session" }
func (r entriesByKind) EntryOf(ctx context.Context, item openresponses.Item) (string, bool) {
	kind := item.ItemType()
	return kind, kind != r.lacks && agentturn.RunIDFromContext(ctx) != ""
}

// originRig serves an agent whose tool tells, under alice, whose origins are
// exchanged, and bob, whose are not.
type originRig struct {
	h        a2asrv.RequestHandler
	mu       sync.Mutex
	triggers []agentturn.Trigger
}

func newOriginRig(model agentturn.Model, terminate bool, r Entries, opts ...Option) *originRig {
	rig := &originRig{}
	say := agenttool.NewFunc("say", "", nil, func(ctx context.Context, _ agenttool.Call) (agenttool.Result, error) {
		rig.mu.Lock()
		rig.triggers = append(rig.triggers, agentturn.TriggerFromContext(ctx))
		rig.mu.Unlock()
		res := agenttool.Text("said")
		res.Terminate = terminate
		return res, Tell(ctx, "half way")
	})
	opts = append([]Option{
		WithAuthenticator(tokenAuth(map[string]string{"a": "alice", "b": "bob"})),
		WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
			return ContextWithEntries(ctx, r), nil, nil
		}),
	}, opts...)
	rig.h = New(agentturn.Config{Model: model, Tools: []agenttool.Tool{say}}, opts...).RequestHandler()
	return rig
}

// said is what the stream of a message carried of origins, in order.
func (r *originRig) said(t *testing.T, token string, msg *a2a.Message) []string {
	t.Helper()
	var out []string
	add := func(what string, meta map[string]any) {
		o, ok := meta[MetaOrigin]
		if !ok {
			out = append(out, what)
			return
		}
		m := o.(map[string]any)
		out = append(out, fmt.Sprintf("%s %v/%v", what, m["session"], m["entry"]))
	}
	for ev, err := range r.h.OnSendMessageStream(as(token), &a2a.MessageSendParams{Message: msg}) {
		if err != nil {
			t.Fatal(err)
		}
		switch ev := ev.(type) {
		case *a2a.TaskArtifactUpdateEvent:
			add("artifact", ev.Artifact.Metadata)
		case *a2a.TaskStatusUpdateEvent:
			if ev.Status.Message != nil {
				add(string(ev.Status.State), ev.Status.Message.Metadata)
			}
		}
	}
	return out
}

func fromCallerMessage(origin any) *a2a.Message {
	msg := userMessage("go")
	msg.SetMeta(MetaOrigin, origin)
	return msg
}

func TestOriginsCrossAConnectionTheHostSaysSoOf(t *testing.T) {
	alice := WithOrigins(func(_ context.Context, principal string) bool { return principal == "alice" })
	const at = " agents-session/"
	for _, tc := range []struct {
		name      string
		token     string
		terminate bool
		entries   entriesByKind
		opts      []Option
		want      []string
	}{
		{name: "exchanged", token: "a", opts: []Option{alice},
			want: []string{"working" + at + "function_call", "artifact" + at + "message", "completed" + at + "message"}},
		{name: "a terminating result", token: "a", terminate: true, opts: []Option{alice},
			want: []string{"working" + at + "function_call", "completed" + at + "function_call_output"}},
		{name: "an answer not recorded", token: "a", entries: entriesByKind{lacks: "message"}, opts: []Option{alice},
			want: []string{"working" + at + "function_call", "artifact", "completed"}},
		{name: "another principal", token: "b", opts: []Option{alice}, want: []string{"working", "artifact", "completed"}},
		{name: "no option", token: "a", want: []string{"working", "artifact", "completed"}},
		{name: "who may decide is another thing", token: "a", opts: []Option{WithChosenBy(func(context.Context, string) bool { return true })},
			want: []string{"working", "artifact", "completed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newOriginRig(callsSay(1), tc.terminate, tc.entries, tc.opts...)
			got := rig.said(t, tc.token, fromCallerMessage(map[string]any{"session": "callers-session", "call": "call_1"}))
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("said %q, want %q", got, tc.want)
			}
			exchanged := strings.Contains(strings.Join(tc.want, ""), at)
			trigger := rig.triggers[0]
			if trigger.Kind != "a2a" || (trigger.Extra["session"] == "callers-session" && trigger.Extra["call"] == "call_1" && trigger.Extra["task"] != "") != exchanged || !exchanged && trigger.Extra != nil {
				t.Errorf("trigger %+v, exchanged %v", trigger, exchanged)
			}
		})
	}
}

// recordedLate is a recorder that holds a message only once it was asked for it
// before, as one does whose response was named after its items ended. The entry
// of a message is its text.
type recordedLate struct {
	mu    sync.Mutex
	asked map[string]bool
}

func (*recordedLate) SessionOf(context.Context) string { return "agents-session" }
func (r *recordedLate) EntryOf(_ context.Context, item openresponses.Item) (string, bool) {
	m, ok := item.(*openresponses.Message)
	if !ok {
		return "", false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	held := r.asked[m.Text()]
	r.asked[m.Text()] = true
	return m.Text(), held
}

// Each message said before a tool runs has a status, and so an origin, of its
// own, found though the message ended before it was recorded.
func TestEachProgressMessageHasItsOwnOrigin(t *testing.T) {
	model := &played{steps: []step{{says: []string{"looking", "closely"}, calls: []string{"say"}}, {says: []string{"done"}}}}
	rig := newOriginRig(model, false, &recordedLate{asked: map[string]bool{}}, WithOrigins(func(context.Context, string) bool { return true }))
	got := rig.said(t, "a", userMessage("go"))
	want := []string{"working agents-session/looking", "working agents-session/closely", "working", "artifact agents-session/done", "completed"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("said %q, want %q", got, want)
	}
}

// What a caller says of its origin is data: only short strings are kept.
func TestACallersOriginThatIsNoneIsDropped(t *testing.T) {
	all := WithOrigins(func(context.Context, string) bool { return true })
	for name, tc := range map[string]struct {
		origin any
		extra  []string
	}{
		"no object":  {"session", nil},
		"no strings": {map[string]any{"session": 1.0, "call": map[string]any{}}, nil},
		"too long":   {map[string]any{"session": strings.Repeat("s", maxOriginID+1), "call": "c"}, []string{"call"}},
		"others":     {map[string]any{"session": "s", "kind": "human", "ref": "me", "entry": "e"}, []string{"session"}},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newOriginRig(callsSay(1), false, entriesByKind{}, all)
			rig.said(t, "a", fromCallerMessage(tc.origin))
			trigger := rig.triggers[0]
			if len(trigger.Extra) != len(tc.extra)+1 || trigger.Extra["task"] == "" || trigger.Kind != "a2a" || trigger.Ref != "alice" {
				t.Errorf("trigger %+v, want %q", trigger, tc.extra)
			}
			for _, k := range tc.extra {
				if trigger.Extra[k] == nil {
					t.Errorf("trigger %+v lacks %s", trigger, k)
				}
			}
		})
	}
}

// A steer into a working task is a call of the caller's own: its trigger names
// the one it came from, and its message still.
func TestASteersTriggerNamesItsCall(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	work := agenttool.New("work", "works until released", func(ctx context.Context, _ struct{}) (string, error) {
		close(entered)
		<-release
		return "worked", nil
	})
	via := &triggering{}
	h := New(agentturn.Config{Model: &worksOnce{}, Tools: []agenttool.Tool{work}}, WithDeliverWhileBusy(),
		WithOrigins(func(context.Context, string) bool { return true }),
		WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
			return ContextWithRedeliverer(ctx, via), nil, nil
		})).RequestHandler()
	res, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: userMessage("work"), Config: nonBlocking})
	if err != nil {
		t.Fatal(err)
	}
	task := res.(*a2a.Task)
	<-entered
	steer := a2a.NewMessageForTask(a2a.MessageRoleUser, task, a2a.TextPart{Text: "again"})
	steer.SetMeta(MetaOrigin, map[string]any{"session": "callers-session", "call": "call_2"})
	if _, err := h.OnSendMessage(context.Background(), &a2a.MessageSendParams{Message: steer, Config: nonBlocking}); err != nil {
		t.Fatal(err)
	}
	close(release)
	finalTask(t, h, task.ID)
	via.mu.Lock()
	defer via.mu.Unlock()
	want := map[string]any{"session": "callers-session", "call": "call_2", "task": string(task.ID), "message": steer.ID}
	if len(via.triggers) != 1 || !reflect.DeepEqual(via.triggers[0].Extra, want) {
		t.Errorf("triggers %+v, want one with %v", via.triggers, want)
	}
}
