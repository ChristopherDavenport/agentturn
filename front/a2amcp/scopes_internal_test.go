package a2amcp

import (
	"context"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestAScopeEndsWithItsSession(t *testing.T) {
	var mu sync.Mutex
	var got *scopes
	scopesHook = func(s *scopes) { mu.Lock(); got = s; mu.Unlock() }
	defer func() { scopesHook = nil }()
	srv, err := NewServer("x", "0", Options{})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	sc := got
	mu.Unlock()
	open := func() *sdk.ServerSession {
		st, ct := sdk.NewInMemoryTransports()
		ss, err := srv.Connect(context.Background(), st, nil)
		if err != nil {
			t.Fatal(err)
		}
		cs, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(), ct, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cs.Close() })
		return ss
	}
	one, two := open(), open()
	a, b := sc.of(one), sc.of(two)
	if a == "" || a == b || len(a) != 32 || sc.of(one) != a {
		t.Fatalf("scopes %q %q: want distinct, stable 128-bit hex ids", a, b)
	}
	if sc.count() != 2 {
		t.Fatalf("%d scopes held, want 2", sc.count())
	}
	_ = one.Close()
	for deadline := time.Now().Add(5 * time.Second); sc.count() != 1; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d scopes held after a session ended, want 1", sc.count())
		}
	}
	if sc.of(two) != b {
		t.Errorf("the live session's scope changed")
	}
}
