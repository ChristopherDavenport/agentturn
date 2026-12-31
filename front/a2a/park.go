package a2a

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/a2aproject/a2a-go/a2a"
)

// DefaultParkedFor is how long [WithParkedFor] keeps a parked agent when
// it is not given one.
const DefaultParkedFor = time.Hour

// DefaultMaxParked is how many agents [WithMaxParked] keeps parked when
// it is not given a number.
const DefaultMaxParked = 64

// WithMaxParked sets how many agents may be parked at once ([WithParkedFor]):
// with that many parked, the next task that stops for its caller's answer
// parks none, and its agent's tasks end with the question, as they do with
// parking off. An agent already parked keeps its place, when a message
// did not answer it and when the answered run stops for another answer. n of 0 is [DefaultMaxParked]; an n under 0 sets no limit.
func WithMaxParked(n int) Option { return func(e *Executor) { e.maxParked = n } }

// parkFull reports whether no further agent may be parked. e.mu is held.
func (e *Executor) parkFull() bool {
	limit := e.maxParked
	if limit == 0 {
		limit = DefaultMaxParked
	}
	return limit > 0 && len(e.parks) >= limit
}

// WithParkedFor sets how long a task that stopped for its caller's answer
// keeps its agent and the background work that agent's calls handed back
// (agenttool RFC 0002), waiting for the answer: after d the work is ended
// and the record let go of, and the conversation waits on the answer as
// it does after a restart, which a later answer resumes from the stored
// conversation under a new agent. d of 0 is [DefaultParkedFor]; a d under
// 0 keeps no agent, so the work ends with each question, as it did
// before agents were parked. The bound runs from the question: a message
// that does not answer it does not start it again, and a further question
// after an answered run does. See the package documentation's section on
// the agent's tasks.
func WithParkedFor(d time.Duration) Option { return func(e *Executor) { e.parkedFor = d } }

// parkBound is how long a parked agent waits, or 0 when none is kept.
func (e *Executor) parkBound() time.Duration {
	switch {
	case e.parkedFor == 0:
		return DefaultParkedFor
	case e.parkedFor < 0:
		return 0
	}
	return e.parkedFor
}

// parked is the agent of a task that stopped input-required while the
// tasks its calls handed back were in motion: kept, with the record
// attached to it and the run's context, so the message that answers the
// task resumes the same agent and the work it started goes on. It
// belongs to whoever removed it from the executor's registry: the
// message that answers, or a cancel, another task of the conversation,
// the bound, the end of its context or Close, which end it.
type parked struct {
	e         *Executor
	task      a2a.TaskID
	contextID string
	agent     *agentturn.Agent
	// ctx is the context the agent's runs are under, the one RecorderFor
	// returned, and cancel ends it. Neither is the request's: the
	// request that parked the agent is over.
	ctx         context.Context
	cancel      context.CancelFunc
	cancelCause context.CancelCauseFunc
	// detach lets go of the record, once; nil without a recorder.
	detach      func()
	quarantined *agentturn.QuarantineSet
	// caller is the list of caller-owned tools the agent's configuration
	// reads, which the answering message may change.
	caller *offeredTools

	mu      sync.Mutex
	timer   *time.Timer
	stopCtx func() bool
	once    sync.Once
	// ended is closed when end has finished.
	ended chan struct{}
	// deadline is when the bound passes, set when the agent is parked for
	// a question and kept over the messages that do not answer it; zero
	// for one not parked for its question yet.
	deadline time.Time
	// admitted says the agent has been parked, and so has its place under
	// [WithMaxParked]. Guarded by the executor's mu.
	admitted bool
}

// lease is one claim of a conversation: done is closed when it is let go
// of, and ending says its holder is ending the conversation's parked
// agent, which a message waits out rather than being refused. canceling is
// the task a cancel holds it for, "" for none, whose own message waits too.
// task is the task whose run holds it, "" for a cancel's claim or one that
// ends a park.
type lease struct {
	done      chan struct{}
	ending    bool
	canceling a2a.TaskID
	task      a2a.TaskID
	// canceled says that a cancel found the task's run before it had answered.
	canceled bool
}

// take claims the conversation, which is free. e.mu is held.
func (e *Executor) take(contextID string) *lease {
	if e.busy == nil {
		e.busy = map[string]*lease{}
	}
	held := &lease{done: make(chan struct{})}
	e.busy[contextID] = held
	return held
}

// letGo frees the conversation and wakes what waited for it. e.mu is
// held.
func (e *Executor) letGo(contextID string) {
	if held := e.busy[contextID]; held != nil {
		close(held.done)
		delete(e.busy, contextID)
	}
}

// watch starts the bound, or what is left of it, and the watch on the
// context's end, each of which ends the park when it still holds it.
func (p *parked) watch() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.deadline.IsZero() {
		p.deadline = time.Now().Add(p.e.parkBound())
	}
	p.timer = time.AfterFunc(time.Until(p.deadline), p.expire)
	p.stopCtx = context.AfterFunc(p.ctx, p.expire)
}

// unwatch stops what watch started.
func (p *parked) unwatch() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.timer != nil {
		p.timer.Stop()
	}
	if p.stopCtx != nil {
		p.stopCtx()
	}
}

// parkRetry is how soon the bound tries again to end a park whose
// conversation a cancel of another task holds.
const parkRetry = 50 * time.Millisecond

// again sets the bound to pass after d.
func (p *parked) again(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.timer != nil {
		p.timer.Reset(d)
	}
}

// expire ends the park when it is still the executor's: the bound
// passed, or the context ended. The conversation is held while it ends,
// and a message that comes meanwhile waits for it to be free, so a record
// is never attached beside the one being let go of and the answer is not
// refused for it.
func (p *parked) expire() {
	if !p.e.holdPark(p) {
		return
	}
	defer p.e.releasePark(p)
	p.end()
}

// end closes the agent's tasks, and then lets go of the record, once:
// nothing wakes between the two, and no second record is attached to the
// session while this one is. The caller owns the park.
func (p *parked) end() {
	p.once.Do(func() {
		p.unwatch()
		p.e.closeTasks(p.ctx, p.agent)
		if p.detach != nil {
			p.detach()
		}
		p.cancel()
		p.e.mu.Lock()
		delete(p.e.unended, p)
		p.e.mu.Unlock()
		close(p.ended)
	})
}

// holdPark removes p from the registry and holds its conversation in the
// same step, and reports whether p was there, which makes the caller its
// owner, to end it and then releasePark. A park still registered on a
// conversation that is held, by a cancel of another of its tasks or by a
// message, is left there, to be tried again.
func (e *Executor) holdPark(p *parked) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.parks[p.task] != p {
		return false
	}
	if e.busy[p.contextID] != nil {
		p.again(parkRetry)
		return false
	}
	delete(e.parks, p.task)
	e.take(p.contextID).ending = true
	return true
}

// releasePark frees the conversation holdPark held, and wakes the
// messages that waited for it.
func (e *Executor) releasePark(p *parked) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.letGo(p.contextID)
}

// Close ends every parked agent ([WithParkedFor]) as its bound would, the
// work it left running and then its record, and keeps none parked from
// then on. It waits for them all, and returns ctx's error if ctx ends
// first, the ending going on behind it. It may be called again. Tasks with
// a run in flight are not its concern: it neither stops nor waits for one,
// a run that resumed a parked agent included, and such a task that stops
// for its caller from then on parks nothing.
func (e *Executor) Close(ctx context.Context) error {
	e.mu.Lock()
	e.closed = true
	parks := slices.Collect(maps.Keys(e.unended))
	e.mu.Unlock()
	if len(parks) == 0 {
		return nil
	}
	var wg sync.WaitGroup
	for _, p := range parks {
		wg.Go(func() { e.closePark(p) })
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// closePark ends p while it is registered, holding its conversation as the
// bound does and waiting for one that is held, and waits for p when
// another is ending it.
func (e *Executor) closePark(p *parked) {
	for {
		e.mu.Lock()
		if e.parks[p.task] != p {
			_, ending := e.unended[p]
			e.mu.Unlock()
			if ending {
				<-p.ended
			}
			return
		}
		if held := e.busy[p.contextID]; held != nil {
			e.mu.Unlock()
			select {
			case <-held.done:
			case <-p.ended:
			}
			continue
		}
		delete(e.parks, p.task)
		e.take(p.contextID).ending = true
		e.mu.Unlock()
		p.end()
		e.releasePark(p)
		return
	}
}

// parkEnding is what claim returns, in place of the busy error, for a
// conversation held while the bound ends its park, or while a cancel of the
// message's own task settles it: the message waits for done and claims again.
type parkEnding struct{ done <-chan struct{} }

func (*parkEnding) Error() string { return "the conversation is being let go of" }

// restWait is how long inMotion waits for an agent with no task running
// to come to rest.
const restWait = 250 * time.Millisecond

// inMotion reports whether the agent has work its calls handed back that
// is not settled, which a run that stopped for input must not end: a task
// still running, or a late result that came after the calls were pending
// and is queued for the run that answers them; and, under
// [WithHoldForWatches], a watch that may wake it, whose events wait for
// that run too. The steers a task left owed are queued too, and are not
// counted.
func (e *Executor) inMotion(ctx context.Context, agent *agentturn.Agent, contextID string) bool {
	if len(agent.Tasks()) > 0 || e.holdWatches && wakingWatches(agent) > 0 {
		return true
	}
	// A task that ended leaves Tasks before its late result is queued:
	// the agent counts it until then, so one not at rest in time is in
	// motion. An agent at rest, its calls pending or not, answers at once.
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), restWait)
	defer stop()
	// Only a wait that ran out says so: a report that failed is returned
	// by a wait that is over.
	if err := agent.WaitForTasks(ctx); err != nil && errors.Is(err, ctx.Err()) {
		return true
	}
	st := agent.State()
	e.mu.Lock()
	owed := len(e.owed[contextID].steers)
	e.mu.Unlock()
	return len(st.Steered)+len(st.Queued) > owed
}

// samePending reports whether answers answer exactly the calls the agent
// has pending.
func samePending(pending []agentturn.PendingCall, answers []agentturn.Answer) bool {
	if len(pending) != len(answers) {
		return false
	}
	want := make(map[string]bool, len(pending))
	for _, p := range pending {
		want[p.Call.CallID] = true
	}
	for _, a := range answers {
		if !want[a.CallID] {
			return false
		}
		delete(want, a.CallID)
	}
	return len(want) == 0
}

// sameTools reports whether two lists of caller-owned tools are the same.
func sameTools(a, b []*openresponses.FunctionTool) bool {
	return slices.EqualFunc(a, b, func(x, y *openresponses.FunctionTool) bool { return reflect.DeepEqual(x, y) })
}
