package a2a

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
	"github.com/a2aproject/a2a-go/a2a"
)

// decodes is a conversation store that keeps JSON, as one on disk does: each
// load is of new items.
type decodes struct {
	MemoryStore
	mu   sync.Mutex
	kept map[string][]byte
}

func (s *decodes) Load(_ context.Context, contextID string) (agentturn.Transcript, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kept[contextID] == nil {
		return nil, nil
	}
	var items openresponses.Items
	err := json.Unmarshal(s.kept[contextID], &items)
	return agentturn.Transcript(items), err
}

func (s *decodes) Save(_ context.Context, contextID string, t agentturn.Transcript) error {
	raw, err := json.Marshal(openresponses.Items(t))
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kept == nil {
		s.kept = map[string][]byte{}
	}
	s.kept[contextID] = raw
	return nil
}

// stepping calls "step" steps times after each message, and then answers. It
// keeps its last request.
type stepping struct {
	steps int
	mu    sync.Mutex
	last  openresponses.Items
}

func (m *stepping) CreateStream(ctx context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	m.mu.Lock()
	m.last = req.Input
	m.steps--
	left := m.steps
	m.mu.Unlock()
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	if left < 0 {
		if err := em.Item(openresponses.AssistantText("done")); err != nil {
			return err
		}
		return em.Complete()
	}
	w, err := em.FunctionCall("", "step")
	if err != nil {
		return err
	}
	if err := w.Arguments(`{}`); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

func (m *stepping) again(steps int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steps = steps
}

// folding is a transform that folds at eight items, and says of each call which
// messages it was told whom the agent works for wrote.
type folding struct {
	*compact.Transform
	mu    sync.Mutex
	folds int
	told  []string
}

func newFolding() *folding {
	f := &folding{}
	f.Transform = compact.NewLocal(&echo.Adapter{}, compact.WithBudget(12), compact.WithKeepLast(2), compact.WithPersonTotal(6),
		compact.WithEstimator(func(items openresponses.Items) int { return len(items) }),
		compact.WithOnFold(func(context.Context, compact.Fold) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.folds++
			return nil
		}))
	return f
}

func (f *folding) transform(ctx context.Context, t agentturn.Transcript) (agentturn.Transcript, error) {
	persons := agentturn.PersonMessagesFromContext(ctx)
	var told []string
	for _, item := range t {
		if persons.Has(item) {
			told = append(told, item.(*openresponses.Message).Text())
		}
	}
	f.mu.Lock()
	f.told = told
	f.mu.Unlock()
	return f.Transform.Transform(ctx, t)
}

func (f *folding) heard() (int, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.folds, slices.Clone(f.told)
}

func timesIn(items openresponses.Items, text string) int {
	n := 0
	for _, item := range items {
		if m, ok := item.(*openresponses.Message); ok && m.Role == openresponses.RoleUser && m.Text() == text {
			n++
		}
	}
	return n
}

const brief = "Rename Frobnicate to Twiddle, in pkg/a.go and nowhere else."

// TestACallersWordsSurviveItsAgentsFolds: what a caller asked is in the request
// word for word after a dozen folds, over the tasks of a conversation, and so is
// what it said to a working task. The summary's word for it is not enough: the
// caller is to a served agent what the person is to the one they talk to.
func TestACallersWordsSurviveItsAgentsFolds(t *testing.T) {
	for name, store := range map[string]ConversationStore{"in memory": &MemoryStore{}, "decoded afresh": &decodes{}} {
		t.Run(name, func(t *testing.T) {
			at, steered := make(chan struct{}), make(chan struct{})
			var once sync.Once
			step := agenttool.NewFunc("step", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
				once.Do(func() {
					close(at)
					<-steered
				})
				return agenttool.Text("stepped"), nil
			})
			model, fold := &stepping{steps: 80}, newFolding()
			h := New(agentturn.Config{Model: model, Tools: []agenttool.Tool{step}, Transform: fold.transform}, aliceAsks, WithConversationStore(store), WithDeliverWhileBusy()).RequestHandler()
			stream := events(t, h, userMessage(brief))
			first := (<-stream).TaskInfo()
			<-at
			steer := a2a.NewMessageForTask(a2a.MessageRoleUser, first, a2a.TextPart{Text: "leave the tests alone"})
			if _, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: steer, Config: nonBlocking}); err != nil {
				t.Fatal(err)
			}
			close(steered)
			for range stream {
			}
			folds, _ := fold.heard()
			model.again(80)
			next := userMessage("now the docs")
			next.ContextID = first.ContextID
			for range events(t, h, next) {
			}
			all, told := fold.heard()
			if folds < 12 || all-folds < 12 {
				t.Fatalf("%d folds in the first task and %d in the second, want a dozen each", folds, all-folds)
			}
			want := []string{brief, "leave the tests alone", "now the docs"}
			if !slices.Equal(told, want) {
				t.Errorf("the folds were told to keep %q, want %q", told, want)
			}
			for _, text := range want {
				if n := timesIn(model.last, text); n != 1 {
					t.Errorf("the last request holds %q %d times, want once", text, n)
				}
			}
		})
	}
}

// TestTheNoteOfAnApprovalIsKept: what a caller says with an approval is the
// caller's, as a message is.
func TestTheNoteOfAnApprovalIsKept(t *testing.T) {
	for _, parked := range []bool{false, true} {
		t.Run(fmt.Sprintf("the agent parked %v", parked), func(t *testing.T) {
			fold := newFolding()
			release := make(chan struct{})
			deploy := agenttool.NewFunc("deploy", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
				return agenttool.Text("deployed"), nil
			})
			calls := []string{"deploy"}
			if parked {
				calls = []string{"work", "deploy"}
			}
			attached := 0
			h := New(agentturn.Config{Model: &worksThenAsks{calls: calls}, Tools: []agenttool.Tool{backgroundWork(release, make(chan struct{})), deploy}, Tasks: true, Transform: fold.transform,
				BeforeToolCall: func(_ context.Context, info agentturn.ToolCallInfo) (*agentturn.ToolDecision, error) {
					if info.Call.Name != "deploy" {
						return nil, nil
					}
					return &agentturn.ToolDecision{Action: agentturn.Defer, Reason: "deploys are asked"}, nil
				}}, aliceAsks, WithEscalation(), WithRecorderFor(func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
				attached++
				return ctx, nil, nil
			})).RequestHandler()
			res, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: userMessage(brief)})
			if err != nil {
				t.Fatal(err)
			}
			close(release)
			task := res.(*a2a.Task)
			yes := a2a.NewMessageForTask(a2a.MessageRoleUser, task, ApprovalPart(Approval{CallID: waitingOn(t, task), Approve: true, Note: "only to staging"}))
			if _, err := h.OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: yes}); err != nil {
				t.Fatal(err)
			}
			if (attached == 1) != parked {
				t.Errorf("%d agents, parked %v", attached, parked)
			}
			if _, told := fold.heard(); !slices.Equal(told, []string{brief, "The caller alice said: only to staging"}) {
				t.Errorf("the folds were told to keep %q, want the brief and the note", told)
			}
		})
	}
}

// TestWhatIsNotTheCallersIsNotKept: a late result, an event, what a hook adds
// and what a hand-off says are folded as anything else is.
func TestWhatIsNotTheCallersIsNotKept(t *testing.T) {
	t.Run("a late result, an event and a hook's message", func(t *testing.T) {
		release := make(chan struct{})
		fold := newFolding()
		src := saysThenEnds{make(chan struct{})}
		exec := New(agentturn.Config{Model: &worksOnce{}, Tools: []agenttool.Tool{backgroundWork(release, make(chan struct{}))}, Tasks: true, Transform: fold.transform,
			ToolRecorder: func(context.Context, *agenttool.Record) error { return nil },
			BeforeTurn: func(_ context.Context, info agentturn.TurnStartInfo) (openresponses.Items, error) {
				return openresponses.Items{openresponses.UserText("a reminder of the host's"), agentturn.Hidden(openresponses.UserText("a hidden one"))}, nil
			}}, aliceAsks, WithHoldForWatches(), WithRecorderFor(func(ctx context.Context, _ string, a *agentturn.Agent) (context.Context, func(), error) {
			return ctx, nil, a.Watch(ctx, agentturn.WatchedSource{ID: "s", Src: src, Consent: agenttool.ConsentConfig})
		}))
		h := exec.RequestHandler()
		stream := events(t, h, userMessage(brief))
		for ev := range stream {
			if st, ok := ev.(*a2a.TaskStatusUpdateEvent); ok && st.Status.Message != nil && st.Status.Message.Metadata[MetaHeld] != nil {
				break
			}
		}
		close(release)
		close(src.say)
		var last a2a.Event
		for last = range stream {
		}
		if st, ok := last.(*a2a.TaskStatusUpdateEvent); !ok || st.Status.State != a2a.TaskStateCompleted {
			t.Fatalf("the task ended %+v", last)
		}
		tr, _ := exec.store.Load(context.Background(), last.TaskInfo().ContextID)
		if len(lateTexts(tr)) == 0 || !strings.Contains(itemTypes(openresponses.Items(tr)), agenttool.EventItemType) {
			t.Fatalf("the conversation holds no late result or no event: %s", itemTypes(openresponses.Items(tr)))
		}
		if _, told := fold.heard(); !slices.Equal(told, []string{brief}) {
			t.Errorf("the folds were told to keep %q, want the brief alone", told)
		}
	})
	t.Run("a hand-off's note", func(t *testing.T) {
		fold := newFolding()
		transfer := agenttool.NewFunc("transfer", "", nil, func(context.Context, agenttool.Call) (agenttool.Result, error) {
			return agenttool.Result{Output: openresponses.FunctionCallOutputData{Text: "transferred"}, Terminate: true}, nil
		})
		receiver := agentturn.Config{Name: "receiver", Model: &echo.Adapter{}, Transform: fold.transform}
		h := New(agentturn.Config{Model: callsThenDone{"transfer"}, Tools: []agenttool.Tool{transfer}}, aliceAsks,
			WithHandoff(func(context.Context, *agentturn.RunEnd, []*agentturn.ToolEnd) (agentturn.Config, bool) {
				return receiver, true
			}),
			WithHandoffTrim(func(_ context.Context, _, _ agentturn.Config, t agentturn.Transcript) agentturn.Transcript {
				return append(slices.Clone(t[:1]), openresponses.UserText("You were handed this by triage."), openresponses.AssistantText("over to you"))
			})).RequestHandler()
		for range events(t, h, userMessage(brief)) {
		}
		if _, told := fold.heard(); !slices.Equal(told, []string{brief}) {
			t.Errorf("the receiver's folds were told to keep %q, want the brief alone", told)
		}
	})
}

// TestAHostsCopyOfACallersWordsIsNobodys: once the conversation holds the
// caller's words a second time, from the host, the next task cannot tell which
// copy is whose, and keeps neither. What the caller itself said twice is kept.
func TestAHostsCopyOfACallersWordsIsNobodys(t *testing.T) {
	for name, store := range map[string]ConversationStore{"in memory": &MemoryStore{}, "decoded afresh": &decodes{}} {
		t.Run(name, func(t *testing.T) {
			fold := newFolding()
			noted := false
			h := New(agentturn.Config{Model: &echo.Adapter{}, Transform: fold.transform,
				BeforeTurn: func(context.Context, agentturn.TurnStartInfo) (openresponses.Items, error) {
					if noted {
						return nil, nil
					}
					noted = true
					return openresponses.Items{openresponses.UserText(brief)}, nil
				}}, aliceAsks, WithConversationStore(store)).RequestHandler()
			for _, tc := range []struct {
				says string
				kept []string
			}{
				{brief, []string{brief}}, // the caller's own, by identity
				{"go on", []string{"go on"}},
				{"go on", []string{"go on", "go on"}},
				{"and stop", []string{"go on", "go on", "and stop"}},
			} {
				msg := userMessage(tc.says)
				msg.ContextID = "c1"
				for range events(t, h, msg) {
				}
				if _, told := fold.heard(); !slices.Equal(told, tc.kept) {
					t.Errorf("after %q the folds were told to keep %q, want %q", tc.says, told, tc.kept)
				}
			}
		})
	}
}

// saysThenEnds is a source of one event, once say is closed, and no more.
type saysThenEnds struct{ say chan struct{} }

func (s saysThenEnds) Watch(ctx context.Context, _ string, sink agenttool.EventSink) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.say:
	}
	return sink.Emit(ctx, agenttool.EventOccurrence{ID: "e1", Name: "said", Data: json.RawMessage(fmt.Sprintf("%q", "an event"))})
}
