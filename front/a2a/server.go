package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// ServerPath is where a [Server]'s JSON-RPC endpoint is; its card is at
// a2asrv.WellKnownAgentCardPath.
const ServerPath = "/a2a"

// ErrServerClosed is the cause (context.Cause) that ends the runs of a [Server]
// that closes, and the error of a run that would begin after.
var ErrServerClosed = errors.New("front/a2a: the server is stopping")

// ServerOptions are what a [Server] says of itself on its card.
type ServerOptions struct {
	// URL is where callers reach the server, when a proxy or a tunnel is before
	// it, as [CheckURL] takes one. A path in it is a prefix the proxy strips.
	// Empty, the card names the origin each request reached.
	URL string
	// Version is the agent's own.
	Version string
}

// Server serves an agent over A2A for as long as a program runs: an [Executor],
// its JSON-RPC endpoint and its card, both behind the [Authenticator], and an end
// at which its runs have written theirs.
type Server struct {
	exec *Executor
	cfg  agentturn.Config
	base *url.URL
	o    ServerOptions

	// stop ends every run, with ErrServerClosed for its cause.
	stop    context.Context
	endRuns context.CancelCauseFunc

	mu      sync.Mutex
	closing bool
	// work counts what Close waits for: the requests, the records attached, and
	// the executions, which taken holds by their request's context.
	work  sync.WaitGroup
	taken sync.Map
}

// NewServer returns the server of cfg's agent; opts are those of [New], and
// [WithAuthenticator] is required among them. A store that outlives the program,
// such as [OpenFileStore]'s, stays its opener's to close, after [Server.Close].
func NewServer(cfg agentturn.Config, o ServerOptions, opts ...Option) (*Server, error) {
	s := &Server{exec: New(cfg, opts...), cfg: cfg, o: o}
	if s.exec.auth == nil {
		return nil, errors.New("front/a2a: a server needs an authenticator (WithAuthenticator)")
	}
	if o.URL != "" {
		var err error
		if s.base, err = checkURL(o.URL); err != nil {
			return nil, err
		}
	}
	s.stop, s.endRuns = context.WithCancelCause(context.Background())
	record := s.exec.recorderFor
	if record == nil {
		record = func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
			return ctx, nil, nil
		}
	}
	s.exec.recorderFor, s.exec.server = s.during(record), s
	return s, nil
}

// Executor is the one the server serves.
func (s *Server) Executor() *Executor { return s.exec }

// Mount serves the endpoint at [ServerPath] and the card on mux. The endpoint is
// [Executor.RequestHandler]'s with no options; a program that needs some, push
// notifications say, mounts one of [Server.Executor] itself.
func (s *Server) Mount(mux *http.ServeMux) {
	mux.Handle(ServerPath, s.accepting(s.exec.Handler(a2asrv.NewJSONRPCHandler(s.exec.RequestHandler()))))
	mux.Handle("GET "+a2asrv.WellKnownAgentCardPath, s.accepting(s.exec.Handler(http.HandlerFunc(s.serveCard))))
}

// begin counts one more piece of work, unless the server is closing.
func (s *Server) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.work.Add(1)
	return true
}

// take counts an execution until [Executor.Cleanup].
func (s *Server) take(reqCtx *a2asrv.RequestContext) bool {
	if !s.begin() {
		return false
	}
	s.taken.Store(reqCtx, true)
	return true
}

// Cleanup is a2asrv.AgentExecutionCleaner's, which the A2A server calls once the
// last status of an execution is in the task store, after Execute has returned:
// what [Server.Close] waits for.
func (e *Executor) Cleanup(_ context.Context, reqCtx *a2asrv.RequestContext, _ a2a.SendMessageResult, _ error) {
	if e.server == nil {
		return
	}
	if _, ok := e.server.taken.LoadAndDelete(reqCtx); ok {
		e.server.work.Done()
	}
}

func (s *Server) accepting(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.begin() {
			http.Error(w, "the server is stopping", http.StatusServiceUnavailable)
			return
		}
		defer s.work.Done()
		next.ServeHTTP(w, r)
	})
}

// during is record, with each run ended by Close, which waits until it is
// detached.
func (s *Server) during(record RecorderFor) RecorderFor {
	return func(ctx context.Context, contextID string, a *agentturn.Agent) (context.Context, func(), error) {
		if !s.begin() {
			return nil, nil, ErrServerClosed
		}
		ctx, cancel := context.WithCancelCause(ctx)
		unhook := context.AfterFunc(s.stop, func() { cancel(context.Cause(s.stop)) })
		var detach func()
		done := func() {
			unhook()
			cancel(nil)
			if detach != nil {
				detach()
			}
			s.work.Done()
		}
		var err error
		if ctx, detach, err = record(ctx, contextID, a); err != nil || ctx == nil {
			done()
			return nil, nil, err
		}
		return ctx, done, nil
	}
}

// card is the agent as it is now, its tools those it would offer.
func (s *Server) card(r *http.Request) *a2a.AgentCard {
	u := url.URL{Scheme: "http", Host: r.Host}
	if r.TLS != nil {
		u.Scheme = "https"
	}
	if s.base != nil {
		u = *s.base
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + ServerPath
	return s.exec.Secure(AgentCard(r.Context(), s.cfg, u.String(), s.o.Version))
}

// serveCard sends none of the cross-origin headers the SDK's handler does: the
// card is its authenticated reader's, and no page in a browser has a use for it.
func (s *Server) serveCard(w http.ResponseWriter, r *http.Request) {
	data, err := json.Marshal(s.card(r))
	if err != nil {
		http.Error(w, "the agent card", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(data)
}

// Close refuses new work, with 503, and ends the runs going and the agents parked
// for an answer ([WithParkedFor]). It returns once each is detached from its
// record, the last status of its task is in the task store and the requests in
// flight are answered, or with ctx's error when ctx ends first: once it has
// returned nil the stores can be closed. The listener is the program's to close.
func (s *Server) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.endRuns(ErrServerClosed)
	err := s.exec.Close(ctx)
	done := make(chan struct{})
	go func() {
		s.work.Wait()
		close(done)
	}()
	select {
	case <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CheckURL says what is wrong with raw as a [ServerOptions.URL], for a program to
// say as it reads one: it is https, or http to this machine's loopback, with no
// credentials, query or fragment.
func CheckURL(raw string) error {
	_, err := checkURL(raw)
	return err
}

func checkURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	switch {
	case u.Host == "" || u.Opaque != "":
		return nil, fmt.Errorf("%q: want an absolute URL with a host", raw)
	case u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "":
		return nil, fmt.Errorf("%q: want no credentials, query or fragment", raw)
	case u.Scheme != "https" && !(u.Scheme == "http" && loopback(u.Hostname())):
		return nil, fmt.Errorf("%q: want https, or http to loopback; what a caller sends in the clear to another host is anyone's", raw)
	}
	return u, nil
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}
