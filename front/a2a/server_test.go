package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// served is a Server under httptest, for alice, who has a-token.
type served struct {
	*Server
	url string
	hc  *http.Client
}

func serveUnder(t *testing.T, start func(*httptest.Server), cfg agentturn.Config, o ServerOptions, opts ...Option) served {
	t.Helper()
	s, err := NewServer(cfg, o, append(opts, WithAuthenticator(tokenAuth(map[string]string{"a-token": "alice"})))...)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.Mount(mux)
	srv := httptest.NewUnstartedServer(mux)
	start(srv)
	t.Cleanup(srv.Close)
	return served{s, srv.URL, srv.Client()}
}

// do sends a request with token and returns the status, headers and body.
func (s served) do(t *testing.T, method, path, token string, tweak func(*http.Request)) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, s.url+path, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tasks/get","params":{"id":"t"}}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if tweak != nil {
		tweak(req)
	}
	res, err := s.hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, res.Header, string(body)
}

// client reads the server's card and returns alice's client of what it names.
func (s served) client(t *testing.T) *a2aclient.Client {
	t.Helper()
	client, err := a2aclient.NewFromCard(t.Context(), s.cardOf(t, nil), a2aclient.WithInterceptors(bearer{scheme: "Bearer", token: "a-token"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Destroy() })
	return client
}

func (s served) cardOf(t *testing.T, tweak func(*http.Request)) *a2a.AgentCard {
	t.Helper()
	code, h, body := s.do(t, http.MethodGet, a2asrv.WellKnownAgentCardPath, "a-token", tweak)
	var card a2a.AgentCard
	if err := json.Unmarshal([]byte(body), &card); err != nil || code != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("the card = %d %v %s, %v", code, h, body, err)
	}
	return &card
}

// TestAServerIsBehindItsAuthenticator pins that neither the endpoint nor the
// card says anything to a caller it does not know, and that no page in a browser
// can read the card.
func TestAServerIsBehindItsAuthenticator(t *testing.T) {
	if _, err := NewServer(agentturn.Config{Model: &echo.Adapter{}}, ServerOptions{}); err == nil {
		t.Error("a server that authenticates nobody is made")
	}
	s := serveUnder(t, (*httptest.Server).Start, agentturn.Config{Name: "secretive", Model: &echo.Adapter{}}, ServerOptions{Version: "7"})
	origin := func(r *http.Request) { r.Header.Set("Origin", "https://evil.example") }
	for _, token := range []string{"", "b-token"} {
		for method, path := range map[string]string{http.MethodPost: ServerPath, http.MethodGet: a2asrv.WellKnownAgentCardPath} {
			if code, h, body := s.do(t, method, path, token, origin); code != http.StatusUnauthorized || strings.Contains(body, "secretive") || h.Get("Access-Control-Allow-Origin") != "" {
				t.Errorf("%s %s as %q = %d %v %s, want 401 and nothing of the agent", method, path, token, code, h, body)
			}
		}
	}
	if _, h, _ := s.do(t, http.MethodGet, a2asrv.WellKnownAgentCardPath, "a-token", origin); h.Get("Access-Control-Allow-Origin") != "" {
		t.Errorf("the card has cross-origin headers: %v", h)
	}
	card := s.cardOf(t, nil)
	if card.Name != "secretive" || card.Version != "7" || len(card.Security) != 1 {
		t.Errorf("card = %+v", card)
	}
	if task := send(t, s.client(t), userMessage("hello")); task.Status.State != a2a.TaskStateCompleted {
		t.Errorf("task = %s %q", task.Status.State, taskText(task))
	}
}

// TestTheCardNamesWhereItWasReached pins the URL on the card: the origin the
// request came to, never one a header claims, or the one the program gives.
func TestTheCardNamesWhereItWasReached(t *testing.T) {
	cfg := agentturn.Config{Model: &echo.Adapter{}}
	plain := serveUnder(t, (*httptest.Server).Start, cfg, ServerOptions{})
	tunnel := func(r *http.Request) {
		r.Host = "tunnel.example:9000"
		r.Header.Set("X-Forwarded-Proto", "https")
		r.Header.Set("X-Forwarded-Host", "elsewhere.example")
	}
	secure := serveUnder(t, (*httptest.Server).StartTLS, cfg, ServerOptions{})
	behind := serveUnder(t, (*httptest.Server).Start, cfg, ServerOptions{URL: "https://agent.example/dax/"})
	for _, tt := range []struct {
		s     served
		tweak func(*http.Request)
		want  string
	}{
		{plain, nil, plain.url + "/a2a"},
		{plain, tunnel, "http://tunnel.example:9000/a2a"},
		{secure, nil, secure.url + "/a2a"},
		{behind, tunnel, "https://agent.example/dax/a2a"},
	} {
		if got := tt.s.cardOf(t, tt.tweak).URL; got != tt.want {
			t.Errorf("the card names %q, want %q", got, tt.want)
		}
	}

	for url, ok := range map[string]bool{
		"https://agent.example": true, "https://agent.example:8443/dax/": true, "http://127.0.0.1:7878": true, "http://localhost:7878": true, "http://[::1]:7878": true,
		"http://agent.example": false, "ftp://agent.example": false, "https://": false, "agent.example": false, "https://user:pw@agent.example": false,
		"https://agent.example/?q=1": false, "https://agent.example/?": false, "https://agent.example/#x": false, "://": false,
	} {
		if _, err := NewServer(cfg, ServerOptions{URL: url}, WithAuthenticator(tokenAuth(nil))); (err == nil) != ok {
			t.Errorf("a server at %q: %v, want ok %v", url, err, ok)
		}
	}
}

// waitsForItsEnd is a model that answers nothing until its request ends.
type waitsForItsEnd struct{ entered chan struct{} }

func (m waitsForItsEnd) CreateStream(ctx context.Context, _ openresponses.Request, _ openresponses.EventSink) error {
	close(m.entered)
	<-ctx.Done()
	return ctx.Err()
}

// TestAServersCloseEndsItsWork pins that Close ends a run going, saying why, and
// returns once its record is let go of, and that nothing is taken after.
func TestAServersCloseEndsItsWork(t *testing.T) {
	model := waitsForItsEnd{make(chan struct{})}
	var cause error
	detached := false // written before Close returns, read after
	record := func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
		return ctx, func() { cause, detached = context.Cause(ctx), true }, nil
	}
	s := serveUnder(t, (*httptest.Server).Start, agentturn.Config{Model: model}, ServerOptions{}, WithRecorderFor(record))
	client := s.client(t)
	blocking := false
	if _, err := client.SendMessage(t.Context(), &a2a.MessageSendParams{Message: userMessage("go"), Config: &a2a.MessageSendConfig{Blocking: &blocking}}); err != nil {
		t.Fatal(err)
	}
	<-model.entered
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !detached || !errors.Is(cause, ErrServerClosed) {
		t.Errorf("after Close: detached %v, the run's cause %v, want ErrServerClosed", detached, cause)
	}
	for method, path := range map[string]string{http.MethodPost: ServerPath, http.MethodGet: a2asrv.WellKnownAgentCardPath} {
		if code, _, _ := s.do(t, method, path, "a-token", nil); code != http.StatusServiceUnavailable {
			t.Errorf("%s %s after Close = %d, want 503", method, path, code)
		}
	}
	// Another handler of the executor, which a program may have, takes none either.
	if _, err := s.Executor().RequestHandler().OnSendMessage(as("a-token"), &a2a.MessageSendParams{Message: userMessage("late")}); err == nil || !strings.Contains(err.Error(), ErrServerClosed.Error()) {
		t.Errorf("a message after Close: %v, want refused", err)
	}
	s.exec.mu.Lock()
	defer s.exec.mu.Unlock()
	if !s.exec.closed {
		t.Error("the agents parked for an answer were left")
	}
}

// TestAServersCloseGivesUp pins that Close waits no longer than it is told to,
// and that a record that could not be opened leaves nothing to wait for.
func TestAServersCloseGivesUp(t *testing.T) {
	model := waitsForItsEnd{make(chan struct{})}
	release := make(chan struct{})
	fails := true
	record := func(ctx context.Context, _ string, _ *agentturn.Agent) (context.Context, func(), error) {
		if fails {
			fails = false
			return nil, nil, errors.New("no session")
		}
		return ctx, func() { <-release }, nil
	}
	s := serveUnder(t, (*httptest.Server).Start, agentturn.Config{Model: model}, ServerOptions{}, WithRecorderFor(record))
	client := s.client(t)
	if _, err := client.SendMessage(t.Context(), &a2a.MessageSendParams{Message: userMessage("go")}); err == nil {
		t.Error("a message whose record cannot be opened is taken")
	}
	blocking := false
	if _, err := client.SendMessage(t.Context(), &a2a.MessageSendParams{Message: userMessage("go"), Config: &a2a.MessageSendConfig{Blocking: &blocking}}); err != nil {
		t.Fatal(err)
	}
	<-model.entered
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close over a record that does not end: %v, want its context's end", err)
	}
	close(release)
	if err := s.Close(t.Context()); err != nil {
		t.Errorf("a second Close: %v", err)
	}
}
