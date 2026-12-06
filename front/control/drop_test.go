package control

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/echo"
)

// TestADropOverTheWire pins POST /drop and Client.DropQueued: a remote
// front's cancel empties the agent's queues and gets back what they
// held, steers first; a principal who may only read cannot drop; and a
// Control that offers no drop answers agentturn.ErrNoDrop, which the
// deprecated ErrNoDrop matches, while a bare 404 or 405, a server that
// predates the route or anything else in the way, is an ordinary error
// naming the status.
func TestADropOverTheWire(t *testing.T) {
	t.Run("drops what is queued", func(t *testing.T) {
		a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}})
		c := serve(t, a)
		if err := c.Queue(t.Context(), agentturn.QueueFollowUp, openresponses.UserText("later")); err != nil {
			t.Fatal(err)
		}
		if err := c.Queue(t.Context(), agentturn.QueueSteer, openresponses.UserText("now")); err != nil {
			t.Fatal(err)
		}
		items, err := c.DropQueued(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 2 || text(items[0]) != "now" || text(items[1]) != "later" {
			t.Fatalf("dropped %v, want the steer then the follow-up", items)
		}
		if st := a.State(); st.Steering != 0 || st.FollowUps != 0 {
			t.Fatalf("agent state after the drop: %+v", st)
		}
		if again, err := c.DropQueued(t.Context()); err != nil || len(again) != 0 {
			t.Fatalf("second drop = %v, %v; want nothing", again, err)
		}
	})
	t.Run("needs the control scope", func(t *testing.T) {
		a := agentturn.New(agentturn.Config{Model: &echo.Adapter{}})
		a.FollowUp(openresponses.UserText("later"))
		c := serve(t, a, WithAuthenticator(func(*http.Request) (Principal, error) {
			return Principal{Name: "watcher", Scopes: []Scope{ScopeRead}}, nil
		}))
		if _, err := c.DropQueued(t.Context()); !errors.Is(err, ErrForbidden) {
			t.Errorf("err = %v, want ErrForbidden", err)
		}
		if st := a.State(); st.FollowUps != 1 {
			t.Errorf("a refused drop changed the queue: %+v", st)
		}
	})
	t.Run("a Control without one", func(t *testing.T) {
		c := serve(t, struct{ agentturn.Control }{agentturn.New(agentturn.Config{Model: &echo.Adapter{}})})
		_, err := c.DropQueued(t.Context())
		if !errors.Is(err, agentturn.ErrNoDrop) {
			t.Errorf("err = %v, want agentturn.ErrNoDrop", err)
		}
		if !errors.Is(err, ErrNoDrop) {
			t.Errorf("err = %v, want the deprecated ErrNoDrop to match", err)
		}
	})
	for _, tc := range []struct {
		name   string
		status int
		want   string
	}{
		{"a bare 404", http.StatusNotFound, "404"},
		{"a bare 405", http.StatusMethodNotAllowed, "405"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := Handler(agentturn.New(agentturn.Config{Model: &echo.Adapter{}}), WithInsecureNoAuth())
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/drop" {
					http.Error(w, http.StatusText(tc.status), tc.status)
					return
				}
				h.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			c, err := Dial(t.Context(), srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.DropQueued(t.Context())
			if err == nil || errors.Is(err, agentturn.ErrNoDrop) {
				t.Fatalf("err = %v, want an error that is not ErrNoDrop", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want it to name the status %s", err, tc.want)
			}
		})
	}
}

func text(it openresponses.Item) string {
	m, ok := it.(*openresponses.Message)
	if !ok || len(m.Content) == 0 {
		return ""
	}
	if t, ok := m.Content[0].(*openresponses.InputText); ok {
		return t.Text
	}
	return ""
}
