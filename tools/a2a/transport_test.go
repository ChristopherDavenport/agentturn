package a2a

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
)

// The package's tests reach their remote agents one of two ways, and
// the whole package is meant to pass both:
//
//	go test ./...                               # JSON-RPC over an httptest server
//	A2A_TEST_TRANSPORT=inprocess go test ./...  # the same handler through WithInProcessHTTP
//
// A test serves its agent with expose and builds its client with dial,
// and names neither transport. TestTheInProcessJoinBehavesAsHTTP runs
// its scenarios both ways whatever the variable says.
const transportEnv = "A2A_TEST_TRANSPORT"

// inProcess reports whether the suite reaches its agents in process.
func inProcess() bool {
	switch v := os.Getenv(transportEnv); v {
	case "":
		return false
	case "inprocess":
		return true
	default:
		panic(transportEnv + ": unknown transport " + v)
	}
}

// exposed holds the handler of each card exposeOn made an in-process
// one, which dial reaches.
var exposed sync.Map // *a2a.AgentCard -> http.Handler

// expose serves over, an agent's HTTP handler, for the test and makes
// card name where it is: an httptest server's URL, or in process the
// agent's in-process URL.
func expose(t *testing.T, over http.Handler, card *a2a.AgentCard) {
	t.Helper()
	exposeOn(t, inProcess(), over, card)
}

func exposeOn(t *testing.T, inProcess bool, over http.Handler, card *a2a.AgentCard) {
	t.Helper()
	if !inProcess {
		srv := httptest.NewServer(over)
		t.Cleanup(srv.Close)
		card.URL, card.PreferredTransport = srv.URL, a2a.TransportProtocolJSONRPC
		return
	}
	card.URL, card.PreferredTransport = InProcessURL(card.Name), InProcessProtocol
	exposed.Store(card, over)
	t.Cleanup(func() { exposed.Delete(card) })
}

// dial builds a client for a card expose named, as a host does: from
// the card, with the in-process option when the card is an in-process
// one.
func dial(card *a2a.AgentCard, opts ...a2aclient.FactoryOption) (*a2aclient.Client, error) {
	if over, ok := exposed.Load(card); ok {
		opts = append(opts, WithInProcessHTTP(over.(http.Handler)))
	}
	return a2aclient.NewFromCard(context.Background(), card, opts...)
}
