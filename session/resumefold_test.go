package session

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentsession"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/agentturn/compact"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// foldedSession is a session of three runs under cfg whose third folds
// the first two out of the context, its recorder still attached to
// nothing.
func foldedSession(t *testing.T, cfg agentturn.Config, keep int, opts ...Option) (*agentsession.MemoryStore, *Recorder, *agentsession.Session) {
	t.Helper()
	ctx := context.Background()
	store := agentsession.NewMemoryStore()
	rec, s, err := Start(ctx, store, agentsession.Header{}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	tr := compact.NewLocal(&echo.Adapter{}, compact.WithBudget(4), compact.WithKeepLast(keep), compact.WithEstimator(countItems), compact.WithOnFold(rec.Fold))
	cfg.Transform = tr.Transform
	a := agentturn.New(cfg)
	defer rec.Attach(a)()
	for _, text := range []string{"one", "two", "three"} {
		if _, err := a.Prompt(ctx, openresponses.UserText(text)); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.Contains(entryTypes(s), "compaction") {
		t.Fatalf("no compaction in %q", entryTypes(s))
	}
	return store, rec, s
}

// runAt prompts an agent seeded from s at its leaf, checks that every
// response of s verifies, and returns the config entries the run wrote
// and the context at the leaf after it.
func runAt(t *testing.T, rec *Recorder, s *agentsession.Session, cfg agentturn.Config) ([]*agentsession.ConfigEntry, agentsession.Context) {
	t.Helper()
	opts, err := AgentOptions(s)
	if err != nil {
		t.Fatal(err)
	}
	a := agentturn.New(cfg, opts...)
	defer rec.Attach(a)()
	before := len(s.Entries())
	if _, err := a.Prompt(context.Background(), openresponses.UserText("next")); err != nil {
		t.Fatal(err)
	}
	verifyAll(t, s)
	var written []*agentsession.ConfigEntry
	for _, e := range s.Entries()[before:] {
		if c, ok := e.(*agentsession.ConfigEntry); ok {
			written = append(written, c)
		}
	}
	cx, err := s.Context()
	if err != nil {
		t.Fatal(err)
	}
	return written, cx
}

// namedParts has the recorder write the parts in *parts.
func namedParts(parts *[]agentsession.InstructionPart) Option {
	return WithInstructionsParts(func(context.Context, openresponses.Request) ([]agentsession.InstructionPart, []agentsession.OmittedPart) {
		return *parts, nil
	})
}

func partLines(parts []agentsession.InstructionPart) []string {
	var out []string
	for _, p := range parts {
		out = append(out, p.ID+": "+p.Text)
	}
	return out
}

func TestResumeAfterAFold(t *testing.T) {
	ctx := context.Background()
	start := []agentsession.InstructionPart{{ID: "tone", Text: "Be brief."}, {ID: "units", Text: "Use metric units."}, {ID: "sources", Text: "Cite sources."}}
	resume := func(t *testing.T, store agentsession.Store, id string, opts ...Option) (*Recorder, *agentsession.Session) {
		t.Helper()
		rec, s, err := Resume(ctx, store, id, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return rec, s
	}

	// A recorder that resumes writes no config entry for settings that
	// did not change.
	for _, withParts := range []bool{false, true} {
		name := "unchanged settings"
		if withParts {
			name += " in parts"
		}
		t.Run(name, func(t *testing.T) {
			parts := slices.Clone(start)
			var opts []Option
			if withParts {
				opts = append(opts, namedParts(&parts))
			}
			cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Instructions: agentsession.JoinInstructions(parts)}
			store, _, s := foldedSession(t, cfg, 2, opts...)
			rec, s := resume(t, store, s.ID(), opts...)
			written, cx := runAt(t, rec, s, cfg)
			if len(written) != 0 {
				t.Errorf("%d config entries written, the first replacing: %t", len(written), written[0].Replace)
			}
			if cx.Settings.Model != "m" || cx.Settings.Instructions != cfg.Instructions {
				t.Errorf("in force: model %q, instructions %q", cx.Settings.Model, cx.Settings.Instructions)
			}
		})
	}

	t.Run("one part changed", func(t *testing.T) {
		parts := slices.Clone(start)
		opts := namedParts(&parts)
		cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Instructions: agentsession.JoinInstructions(parts)}
		store, _, s := foldedSession(t, cfg, 2, opts)
		rec, s := resume(t, store, s.ID(), opts)

		parts[1].Text = "Use imperial units."
		cfg.Instructions = agentsession.JoinInstructions(parts)
		written, cx := runAt(t, rec, s, cfg)

		if len(written) != 1 || written[0].Replace {
			t.Fatalf("config entries = %d, want one delta", len(written))
		}
		// The delta names the changed part by its text and keeps the
		// rest.
		var texts []string
		kept := 0
		for _, p := range written[0].InstructionsParts {
			if p.Text != "" {
				texts = append(texts, p.ID+": "+p.Text)
			}
			kept += p.Keep
		}
		if !slices.Equal(texts, []string{"units: Use imperial units."}) || kept != 2 {
			t.Errorf("the delta carries %q and keeps %d", texts, kept)
		}
		if got, want := partLines(cx.Settings.InstructionsParts), partLines(parts); !slices.Equal(got, want) || cx.Settings.Instructions != cfg.Instructions {
			t.Errorf("in force: %q, want %q", got, want)
		}
	})

	t.Run("model switched", func(t *testing.T) {
		cfg := agentturn.Config{Model: reasons{}, ModelName: "m1"}
		// The fold keeps the last turn, its reasoning item with it.
		store, _, s := foldedSession(t, cfg, 4)
		rec, s := resume(t, store, s.ID())
		cfg.ModelName = "m2"
		written, cx := runAt(t, rec, s, cfg)

		if len(written) != 1 || written[0].Replace || written[0].Omit == nil || written[0].Omit.Reasoning != agentsession.OmitOtherModels {
			t.Fatalf("config entries = %d, want one delta with the reasoning rule", len(written))
		}
		if cx.Settings.Model != "m2" || cx.Settings.Omit.Reasoning != agentsession.OmitOtherModels || len(cx.Settings.Omit.Items) != 0 {
			t.Errorf("in force: model %q, omit %+v", cx.Settings.Model, cx.Settings.Omit)
		}
		if !slices.ContainsFunc(cx.OmittedItems, func(o agentsession.OmittedItem) bool { return o.Reason == agentsession.OmitOtherModels }) {
			t.Error("the context leaves no reasoning of the other model out")
		}
	})

	// A rewind reseeds the recorder as a resume does.
	for _, tc := range []struct {
		name string
		// to is the run whose end the leaf is moved to, counting from
		// the first, or 0 for the first entry of the path.
		to int
		// whole says that the path holds no config there.
		whole bool
	}{
		{name: "rewound to after the fold", to: 3},
		{name: "rewound to before the fold", to: 1},
		{name: "rewound to before any config", to: 0, whole: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Instructions: "Be brief."}
			_, rec, s := foldedSession(t, cfg, 2)
			runAt(t, rec, s, cfg)
			path := s.Path(s.Leaf())
			target, ends := path[0].Base().ID, 0
			for _, e := range path {
				if r, ok := e.(*agentsession.RunEntry); ok && r.Phase == agentsession.RunEnd {
					if ends++; ends == tc.to {
						target = e.Base().ID
					}
				}
			}
			if err := rec.Rebase(s, target); err != nil {
				t.Fatal(err)
			}
			written, cx := runAt(t, rec, s, cfg)
			switch {
			case tc.whole && (len(written) != 1 || !written[0].Replace):
				t.Errorf("config entries = %d, want one whole one", len(written))
			case !tc.whole && len(written) != 0:
				t.Errorf("%d config entries written for unchanged settings", len(written))
			}
			if cx.Settings.Model != "m" || cx.Settings.Instructions != "Be brief." {
				t.Errorf("in force: model %q, instructions %q", cx.Settings.Model, cx.Settings.Instructions)
			}
		})
	}

	// A fold's first_kept names an entry before it, so no path holds a
	// compaction alone; a writer may still put one over items with no
	// config entry. Its checkpoint sets the settings, and the first run
	// still writes a config whole.
	t.Run("a fold and no config", func(t *testing.T) {
		store := agentsession.NewMemoryStore()
		s, err := store.Create(ctx, agentsession.Header{})
		if err != nil {
			t.Fatal(err)
		}
		first, err := store.Append(ctx, s.ID(), agentsession.NewItemEntry(openresponses.UserText("go")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Append(ctx, s.ID(), &agentsession.CompactionEntry{FirstKept: first, Summary: openresponses.UserText("summary"), Config: agentsession.Settings{Model: "m", Instructions: "Be brief."}}); err != nil {
			t.Fatal(err)
		}
		rec, s := resume(t, store, s.ID())
		written, cx := runAt(t, rec, s, agentturn.Config{Model: &echo.Adapter{}, ModelName: "m", Instructions: "Be brief."})
		if len(written) != 1 || !written[0].Replace {
			t.Fatalf("config entries = %d, want one whole one", len(written))
		}
		if cx.Settings.Model != "m" || cx.Settings.Instructions != "Be brief." {
			t.Errorf("in force: model %q, instructions %q", cx.Settings.Model, cx.Settings.Instructions)
		}
	})
}

// reasons answers each request with reasoning and a message.
type reasons struct{}

func (reasons) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	for _, step := range []string{"reasoning", "answer"} {
		if err := emitStep(em, step); err != nil {
			return err
		}
	}
	return em.Complete()
}
