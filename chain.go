package agentturn

import (
	"context"

	"github.com/ChristopherDavenport/openresponses"
)

// The Chain functions join several values for one hook into one. Every
// hook on [Config] is a plain field, so two layers that each want it,
// a memory that re-renders the instructions and a guard that inspects
// the request, silently leave one assignment standing when a product
// follows both their READMEs in turn. A chain says which layers a hook
// runs, in what order, in one place:
//
//	cfg.BeforeModelCall = agentturn.ChainBeforeModelCall(
//		memory.BeforeModelCall(),   // edits the request
//		guard.BeforeModelCall(),    // inspects what will be sent
//	)
//
// The order is the caller's and it matters: a hook that edits the
// request belongs before one that inspects it, so the guard sees what
// the model will. Every chain runs its functions in order, skips nil
// ones, and returns nil when given none, so a chain of nothing is the
// same as no hook. A chain of one behaves exactly as that one function.

// ChainBeforeModelCall runs each hook on the request in order, so each
// sees what the ones before it left. The first error stops the chain
// and is returned, which ends the run with a [ModelBlocked] event as a
// single hook's error does.
func ChainBeforeModelCall(fns ...func(context.Context, *openresponses.Request) error) func(context.Context, *openresponses.Request) error {
	var kept []func(context.Context, *openresponses.Request) error
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, req *openresponses.Request) error {
		for _, fn := range kept {
			if err := fn(ctx, req); err != nil {
				return err
			}
		}
		return nil
	}
}

// ChainPresentRequest runs each hook on the request in order, skipping
// nil ones, and returns nil when given none.
func ChainPresentRequest(fns ...func(context.Context, *openresponses.Request)) func(context.Context, *openresponses.Request) {
	var kept []func(context.Context, *openresponses.Request)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, req *openresponses.Request) {
		for _, fn := range kept {
			fn(ctx, req)
		}
	}
}

// ChainTransform runs each transform in order, each on what the one
// before it returned, and returns the last one's transcript, so a
// product's own shaping, a redaction or a filter, runs before the
// compact transform and the fold is over what the product shaped. The
// first error stops the chain and is returned, which fails the turn as
// a single transform's error does. Each is given a copy of the slice,
// as the loop gives one, so none can reach the working transcript
// through another's result.
//
// A request a product transform changed is one the record cannot
// rebuild, so its response carries no hash, as with one transform. A
// fold after it is still recorded: compact names the first item it
// kept, and a session recorder finds that item's entry by the item
// rather than by the fold's index, which counts the shaped transcript.
// A transform before the fold that replaces items rather than keeping,
// dropping or adding them leaves the fold nothing the recorder wrote,
// and the recorder writes the fold as one it could not place rather
// than name the wrong entry; the run goes on. A fold that kept nothing
// names no item, and after a transform that dropped items its index is
// not the recorder's: keep at least one item.
func ChainTransform(fns ...func(context.Context, Transcript) (Transcript, error)) func(context.Context, Transcript) (Transcript, error) {
	var kept []func(context.Context, Transcript) (Transcript, error)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, t Transcript) (Transcript, error) {
		for _, fn := range kept {
			var err error
			if t, err = fn(ctx, append(Transcript(nil), t...)); err != nil {
				return nil, err
			}
		}
		return t, nil
	}
}

// ChainBeforeTurn runs each hook in order and appends what they return,
// in that order, so every layer contributes its items to the turn. The
// first error stops the chain and is returned; the items of the hooks
// that already ran are dropped with the turn.
func ChainBeforeTurn(fns ...func(context.Context, TurnStartInfo) (openresponses.Items, error)) func(context.Context, TurnStartInfo) (openresponses.Items, error) {
	var kept []func(context.Context, TurnStartInfo) (openresponses.Items, error)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, info TurnStartInfo) (openresponses.Items, error) {
		var items openresponses.Items
		for _, fn := range kept {
			got, err := fn(ctx, info)
			if err != nil {
				return nil, err
			}
			items = append(items, got...)
		}
		return items, nil
	}
}

// ChainShouldStopAfterTurn runs each hook in order until one stops the
// run: the first true ends the run, and the hooks after it do not run,
// since there is no turn left for them to judge. The first error stops
// the chain and is returned, so an error wrapping [ErrGuard] from any
// hook ends the run as a guard stop with that error on RunEnd.Err. A
// layer that must see every turn, a meter for one, belongs in a
// subscriber rather than here.
func ChainShouldStopAfterTurn(fns ...func(context.Context, TurnInfo) (bool, error)) func(context.Context, TurnInfo) (bool, error) {
	var kept []func(context.Context, TurnInfo) (bool, error)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, info TurnInfo) (bool, error) {
		for _, fn := range kept {
			stop, err := fn(ctx, info)
			if err != nil {
				return false, err
			}
			if stop {
				return true, nil
			}
		}
		return false, nil
	}
}

// ChainBeforeToolCall folds the decisions of each hook, in order, into
// one: the strictest action wins, Block over Defer over Allow, which is
// deny over ask over allow as a permission policy reads it. A Block
// ends the chain, since nothing after it can make the call run; a Defer
// does not, so a later layer still sees the call and can refuse it.
// Among decisions of one action the first reason and decider stand;
// a decision that takes the fold to a stricter action brings its own,
// because the reason has to explain the decision that stands and a
// block's reason is what the model reads. Two deferrals make a call
// held ([ToolDecision.Held]) only if both held it: a deferral that asks
// about it wins, with its reason, subject and decline text. The decline
// text comes only from a deferral of the kind that stands: for a call
// asked about, the first among the deferrals that ask, never a hold's,
// which is worded for the refusal of a held call, by an answer that
// ended the turn; for a held call, the first among the holds. The first note stands, and
// Terminate is set when any decision sets it. Arguments a decision rewrites are passed to the
// hooks after it, so each sees what the call will actually run with and
// the last rewrite is what the tool receives. The first error stops the
// chain and fails the turn.
//
// A nil result from every hook is a nil decision, which allows the call
// as a single hook's nil does.
func ChainBeforeToolCall(fns ...func(context.Context, ToolCallInfo) (*ToolDecision, error)) func(context.Context, ToolCallInfo) (*ToolDecision, error) {
	var kept []func(context.Context, ToolCallInfo) (*ToolDecision, error)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, info ToolCallInfo) (*ToolDecision, error) {
		var out *ToolDecision
		for _, fn := range kept {
			d, err := fn(ctx, info)
			if err != nil {
				return nil, err
			}
			if d == nil {
				continue
			}
			if out == nil {
				c := *d
				out = &c
			} else {
				out.merge(d)
			}
			if out.Args != nil {
				info.Args = out.Args
			}
			if out.Action == Block {
				return out, nil
			}
		}
		return out, nil
	}
}

// strictness ranks the actions as a permission policy reads them: deny
// over ask over allow. The constants are in another order, since Allow
// has to be the zero value.
func strictness(a ToolAction) int {
	switch a {
	case Block:
		return 2
	case Defer:
		return 1
	}
	return 0
}

// merge folds next into d under the chain's rules.
func (d *ToolDecision) merge(next *ToolDecision) {
	switch {
	case strictness(next.Action) > strictness(d.Action):
		// The stricter decision stands, and the reason that explains it
		// stands with it: a block's reason is what the model reads as
		// the error output.
		d.Action, d.Reason, d.By = next.Action, next.Reason, next.By
		d.Held, d.Subject, d.DeclineText = next.Held, next.Subject, next.DeclineText
	case d.Action == Defer && next.Action == Defer && d.Held && !next.Held:
		// A call one hook only held beside another and a later one asks
		// about is asked about: held only if every deferring hook held
		// it, and the ask's reason and part explain the question.
		d.Held, d.Reason, d.By, d.Subject, d.DeclineText = false, next.Reason, next.By, next.Subject, next.DeclineText
	}
	if d.Reason == "" {
		d.Reason = next.Reason
	}
	if d.By == "" {
		d.By = next.By
	}
	if d.DeclineText == "" && d.Action == Defer && next.Action == Defer && d.Held == next.Held {
		// Only a deferral of the kind that stands words its refusal.
		d.DeclineText = next.DeclineText
	}
	if d.Note == "" {
		d.Note = next.Note
	}
	if next.Args != nil {
		d.Args = next.Args
	}
	d.Terminate = d.Terminate || next.Terminate
}

// ChainOutputGuard runs each guard on the message in order, each seeing
// what the ones before it left: a guard that returns a replacement
// hands that replacement to the next. The last replacement is what
// reaches the transcript, and a chain in which no guard replaced
// anything keeps the model's own message. The first error stops the
// chain and is returned, so one wrapping [ErrGuard] stops the run as a
// policy and any other fails it.
func ChainOutputGuard(fns ...func(context.Context, OutputInfo) (*openresponses.Message, error)) func(context.Context, OutputInfo) (*openresponses.Message, error) {
	var kept []func(context.Context, OutputInfo) (*openresponses.Message, error)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, info OutputInfo) (*openresponses.Message, error) {
		var replaced *openresponses.Message
		for _, fn := range kept {
			out, err := fn(ctx, info)
			if err != nil {
				return nil, err
			}
			if out != nil {
				replaced = out
				info.Message = out
			}
		}
		return replaced, nil
	}
}

// ChainAfterToolCall runs each hook on a call's result in order, each
// seeing the result as the hooks before it left it: an override one
// returns, its result and its error, is the ToolResultInfo.Result and
// Err the next is given, and a hook that returns no override passes the
// result on unchanged. The chain's override is the last one returned,
// and none when no hook overrode, so the tool's own result stands. The
// first error stops the chain and is returned, the hooks after it not
// run, which fails the turn as a single hook's error does.
func ChainAfterToolCall(fns ...func(context.Context, ToolResultInfo) (*ToolOverride, error)) func(context.Context, ToolResultInfo) (*ToolOverride, error) {
	var kept []func(context.Context, ToolResultInfo) (*ToolOverride, error)
	for _, fn := range fns {
		if fn != nil {
			kept = append(kept, fn)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return func(ctx context.Context, info ToolResultInfo) (*ToolOverride, error) {
		var out *ToolOverride
		for _, fn := range kept {
			o, err := fn(ctx, info)
			if err != nil {
				return nil, err
			}
			if o != nil {
				out = o
				info.Result, info.Err = o.Result, o.Err
			}
		}
		return out, nil
	}
}
