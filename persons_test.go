package agentturn

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// personTexts is the text of each message of t that ctx names as the
// person's.
func personTexts(ctx context.Context, t Transcript) []string {
	persons := PersonMessagesFromContext(ctx)
	var out []string
	for _, item := range t {
		if persons.Has(item) {
			out = append(out, item.(*openresponses.Message).Text())
		}
	}
	return out
}

// TestTheTransformKnowsThePersonsMessages is the loop's half of #298:
// the transform's context names the user messages that came in under
// the person's trigger, and none the host composed, copied or hid, nor
// one that came in under no trigger. A caller's trigger names a served agent's
// messages in the same way.
func TestTheTransformKnowsThePersonsMessages(t *testing.T) {
	for _, kind := range []string{TriggerHuman, TriggerA2A} {
		t.Run(kind, func(t *testing.T) { transformKnows(t, kind) })
	}
}

func transformKnows(t *testing.T, kind string) {
	must := func(item openresponses.Item, err error) openresponses.Item {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	var seen []string
	a := New(Config{Model: &echo.Adapter{}, Transform: func(ctx context.Context, t Transcript) (Transcript, error) {
		seen = personTexts(ctx, t)
		return t, nil
	}})
	person := ContextWithTrigger(context.Background(), Trigger{Kind: kind})
	_, err := a.Prompt(person,
		openresponses.UserText("typed"),
		Hidden(openresponses.UserText("hidden")),
		Copied(openresponses.UserText("copied")),
		must(WithProvenance(openresponses.UserText("layered"), Provenance{Layers: []Layer{{Source: "dax.prompts", ID: "review"}}})),
		must(WithProvenance(openresponses.UserText("reminder"), Provenance{Source: Trigger{Kind: "reminder"}})),
		must(WithProvenance(openresponses.UserText("claimed"), Provenance{Source: Trigger{Kind: kind}})),
		openresponses.DeveloperText("developer"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"typed", "claimed"}; !slices.Equal(seen, want) {
		t.Errorf("the transform was told the person wrote %q, want %q", seen, want)
	}
	// A follow-up queued under the person's trigger is theirs; a prompt
	// under no trigger makes no claim. The first run's stay named.
	if err := a.Queue(person, QueueFollowUp, openresponses.UserText("followed")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Prompt(context.Background(), openresponses.UserText("untriggered")); err != nil {
		t.Fatal(err)
	}
	if want := []string{"typed", "claimed", "followed"}; !slices.Equal(seen, want) {
		t.Errorf("after a second run the transform was told the person wrote %q, want %q", seen, want)
	}
	if got := a.PersonMessages(); len(got) != 3 {
		t.Errorf("the agent knows %d of them, want 3", len(got))
	}
}

// TestAHostsPersonMessagesReachTheTransformAlone: what a host attaches
// for Run reaches the transform, and no hook, whose runs are prompted
// with copies.
func TestAHostsPersonMessagesReachTheTransformAlone(t *testing.T) {
	asked := openresponses.UserText("asked before")
	var seen []string
	hooked := true
	cfg := Config{
		Model: &echo.Adapter{},
		Transform: func(ctx context.Context, t Transcript) (Transcript, error) {
			seen = personTexts(ctx, t)
			return t, nil
		},
		BeforeTurn: func(ctx context.Context, _ TurnStartInfo) (openresponses.Items, error) {
			hooked = PersonMessagesFromContext(ctx) != nil
			return nil, nil
		},
	}
	ctx := ContextWithPersonMessages(context.Background(), PersonMessages{asked: true})
	for ev := range Run(ctx, Transcript{asked, openresponses.AssistantText("ok")}, openresponses.Items{openresponses.UserText("next")}, cfg) {
		if end, ok := ev.(*RunEnd); ok && end.Err != nil {
			t.Fatal(end.Err)
		}
	}
	if want := []string{"asked before"}; !slices.Equal(seen, want) {
		t.Errorf("the transform was told the person wrote %q, want %q", seen, want)
	}
	if hooked {
		t.Error("a hook's context names the person's messages")
	}
}

// notesOf collects, by its text, the trigger of each message's item_end, and in
// *persons what the transform is last told the person wrote.
func notesOf(cfg Config, persons *[]string) (Config, func(*Agent) map[string]Trigger) {
	cfg.Transform = func(ctx context.Context, t Transcript) (Transcript, error) {
		*persons = personTexts(ctx, t)
		return t, nil
	}
	return cfg, func(a *Agent) map[string]Trigger {
		ends := map[string]Trigger{}
		a.Subscribe(func(_ context.Context, ev Event) error {
			if end, ok := ev.(*ItemEnd); ok {
				if m, ok := end.Item.(*openresponses.Message); ok {
					ends[m.Text()] = end.Trigger
				}
			}
			return nil
		})
		return ends
	}
}

// TestAnApprovalsNoteIsThePersons: what a person says with an approval, or the
// caller of a served agent, is theirs, so a fold keeps it. What a policy or another
// model says with one is not, nor is what a hook says of the call, whoever resumes.
func TestAnApprovalsNoteIsThePersons(t *testing.T) {
	human, caller, timer := Trigger{Kind: TriggerHuman, Ref: "chris"}, Trigger{Kind: TriggerA2A, Ref: "alice"}, Trigger{Kind: "timer"}
	for _, tc := range []struct {
		name, by string
		under    Trigger
		trigger  Trigger
		persons  bool
	}{
		{"nobody named, a person's resume", "", human, human, true},
		{"a person", agenttool.ByHuman, human, human, true},
		{"nobody named, a caller's resume", "", caller, caller, true},
		{"nobody named, a timer's resume", "", timer, timer, false},
		{"nobody named, no trigger", "", Trigger{}, Trigger{}, false},
		{"a policy, on a person's resume", agenttool.ByPolicy, human, Trigger{}, false},
		{"another model, on a person's resume", agenttool.ByAgent, human, Trigger{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var persons []string
			cfg, watch := notesOf(Config{Model: &twoCalls{}, Tools: abTools(), BeforeToolCall: func(context.Context, ToolCallInfo) (*ToolDecision, error) {
				return &ToolDecision{Action: Defer, Note: "it runs in the sandbox"}, nil
			}}, &persons)
			a := New(cfg)
			ends := watch(a)
			end, err := a.Prompt(context.Background(), openresponses.UserText("x"))
			if err != nil {
				t.Fatal(err)
			}
			var answers []Answer
			for i, p := range end.Pending {
				ans := Approve(p.Call.CallID).WithBy(tc.by)
				if i == 0 {
					ans = ans.WithNote("use ci/ instead")
				}
				answers = append(answers, ans)
			}
			if _, err := a.Resume(ContextWithTrigger(context.Background(), tc.under), answers...); err != nil {
				t.Fatal(err)
			}
			if got := ends["use ci/ instead"]; !reflect.DeepEqual(got, tc.trigger) {
				t.Errorf("the note's item_end has the trigger %+v, want %+v", got, tc.trigger)
			}
			if got := slices.Contains(persons, "use ci/ instead"); got != tc.persons {
				t.Errorf("the person's messages are %q; the note among them: %v, want %v", persons, got, tc.persons)
			}
			if slices.Contains(persons, "it runs in the sandbox") || !ends["it runs in the sandbox"].IsZero() {
				t.Errorf("the policy's note is under %+v, the person's messages are %q", ends["it runs in the sandbox"], persons)
			}
		})
	}
}

// TestAnAnswerToAQuestionIsThePersons is TestAnApprovalsNoteIsThePersons for what is
// said answering a question while the run goes on: [Ask]'s, about a call, and a
// tool's own. A person named as the answerer is one whatever the run came from, and
// is not the caller of a served agent; an answer that names nobody is under what
// the run came from.
func TestAnAnswerToAQuestionIsThePersons(t *testing.T) {
	human, caller, timer := Trigger{Kind: TriggerHuman, Ref: "chris"}, Trigger{Kind: TriggerA2A, Ref: "alice"}, Trigger{Kind: "timer"}
	read := agenttool.New("read", "", func(context.Context, echoArgs) (string, error) { return "contents", nil })
	nested := agenttool.New("eval", "", func(ctx context.Context, _ echoArgs) (string, error) {
		_, err := Invoke(ctx, "read", json.RawMessage(`{"text":"t"}`))
		return "done", err
	})
	asks := agenttool.New("eval", "", func(ctx context.Context, _ echoArgs) (string, error) {
		elicit, _ := agenttool.ElicitorFrom(ctx)
		_, err := elicit(ctx, agenttool.Elicitation{Message: "which one?"})
		return "done", err
	})
	for _, tc := range []struct {
		name, by string
		under    Trigger
		trigger  Trigger
		persons  bool
	}{
		{"nobody named, a person's run", "", human, human, true},
		{"a person, on their run", agenttool.ByHuman, human, human, true},
		{"nobody named, a caller's run", "", caller, caller, true},
		{"a person, on a caller's run", agenttool.ByHuman, caller, Trigger{Kind: TriggerHuman}, true},
		{"a person, on a timer's run", agenttool.ByHuman, timer, Trigger{Kind: TriggerHuman}, true},
		{"nobody named, a timer's run", "", timer, Trigger{}, false},
		{"a policy, on a person's run", agenttool.ByPolicy, human, Trigger{}, false},
		{"another model, on a person's run", agenttool.ByAgent, human, Trigger{}, false},
	} {
		for what, eval := range map[string]agenttool.Tool{"asked about a call": nested, "a tool's question": asks} {
			t.Run(tc.name+", "+what, func(t *testing.T) {
				var persons []string
				cfg, watch := notesOf(Config{Model: callsNamed{names: []string{"eval"}}, MaxTurns: 2, Tools: []agenttool.Tool{eval, read},
					BeforeToolCall: func(_ context.Context, info ToolCallInfo) (*ToolDecision, error) {
						if info.Call.Name == "read" {
							return &ToolDecision{Action: Defer, Note: "it runs in the sandbox"}, nil
						}
						return nil, nil
					},
					ToolElicitor: func(context.Context, agenttool.Elicitation) (agenttool.Answer, error) {
						return agenttool.Answer{Action: agenttool.ActionAccept, Note: "only go.mod", By: tc.by}, nil
					}}, &persons)
				a := New(cfg)
				ends := watch(a)
				if _, err := a.Prompt(ContextWithTrigger(context.Background(), tc.under), openresponses.DeveloperText("x")); err != nil {
					t.Fatal(err)
				}
				if got, said := ends["only go.mod"]; !said || !reflect.DeepEqual(got, tc.trigger) {
					t.Errorf("the note's item_end (%v) has the trigger %+v, want %+v", said, got, tc.trigger)
				}
				if got := slices.Contains(persons, "only go.mod"); got != tc.persons {
					t.Errorf("the person's messages are %q; the note among them: %v, want %v", persons, got, tc.persons)
				}
				if slices.Contains(persons, "it runs in the sandbox") {
					t.Error("the policy's note is among the person's messages")
				}
			})
		}
	}
}
