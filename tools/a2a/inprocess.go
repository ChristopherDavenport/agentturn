package a2a

import (
	"context"
	"net/http"

	fronta2a "github.com/ChristopherDavenport/agentturn/front/a2a"
	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"
	"github.com/a2aproject/a2a-go/a2asrv"
)

// InProcessProtocol is the transport protocol the card of an agent
// served in this process names. No listener serves it: a client reaches
// the agent through [WithInProcessHTTP].
const InProcessProtocol a2a.TransportProtocol = "INPROCESS"

// InProcessURL is the URL the card of an agent served in this process
// names, and so the one [ObserveEndpoint] tells a call and its [Callee]
// record keeps: "inprocess:" and the agent's name. It is a name, not an
// address, and nothing dials it.
func InProcessURL(agent string) string { return "inprocess:" + agent }

// InProcessCard returns card as the card of an agent served in this
// process: a copy whose preferred interface is [InProcessProtocol] at
// [InProcessURL] of its name, with no others, so a client built from it
// can reach the agent no other way. A card that already is one is
// returned as it is, and a nil card is taken as an empty one.
func InProcessCard(card *a2a.AgentCard) *a2a.AgentCard {
	if card == nil {
		card = &a2a.AgentCard{}
	}
	if card.PreferredTransport == InProcessProtocol && card.URL != "" && len(card.AdditionalInterfaces) == 0 {
		return card
	}
	out := *card
	out.PreferredTransport, out.URL, out.AdditionalInterfaces = InProcessProtocol, InProcessURL(card.Name), nil
	return &out
}

// WithInProcessHTTP is the client factory option that reaches an
// [InProcessProtocol] interface, the one an [InProcessCard] names,
// through the SDK's JSON-RPC client transport over [HandlerRoundTripper]
// of over. over is the HTTP handler that serves the agent, the one a
// host would give a listener: [InProcessJSONRPC] of its request handler,
// wrapped as the host wraps it, in front/a2a's Executor.Handler when the
// executor authenticates. A client is built as for any agent:
//
//	a2aclient.NewFromCard(ctx, a2atool.InProcessCard(card), a2atool.WithInProcessHTTP(over))
//
// The join is HTTP in memory and not a direct call of the request
// handler, so that the agent served here behaves as the same agent
// behind a socket. A direct call would run the served agent under the
// caller's context, with its elicitor, its recorder, its trigger and
// every other value on it; would return the handler's own errors where
// a caller over the wire gets the SDK's a2a.Error read back from a
// JSON-RPC error object; and would share each message, task and
// metadata value by pointer, where the wire gives each side its own
// copy with JSON's types. Here the encoding, the SSE framing, the error
// objects and their reading back are the SDK's own, on both sides.
//
// What differs from a call over the network: the URL a call records is
// [InProcessURL] of the agent's name; the request carries the headers
// the client set and none of the three net/http's transport adds
// (Accept-Encoding, Content-Length and User-Agent), has no remote
// address and no TLS state; and no dial, connection or timeout failure
// can happen, since the HTTP client has no timeout and nothing is
// dialled. Authentication is unchanged: a handler wrapped with the
// executor's Handler refuses a request without credentials with the
// same 401, and an authenticated one runs under the same principal.
func WithInProcessHTTP(over http.Handler) a2aclient.FactoryOption {
	client := &http.Client{Transport: HandlerRoundTripper(over)}
	return a2aclient.WithTransport(InProcessProtocol, a2aclient.TransportFactoryFn(
		func(context.Context, string, *a2a.AgentCard) (a2aclient.Transport, error) {
			// The card's URL is a name. The request needs one a URL
			// parser takes, and it is never resolved.
			return a2aclient.NewJSONRPCTransport("http://inprocess.invalid/", client), nil
		}))
}

// InProcessJSONRPC is the HTTP handler [WithInProcessHTTP] takes for a
// request handler with nothing around it: the SDK's JSON-RPC handler of
// h, as a host mounts it.
func InProcessJSONRPC(h a2asrv.RequestHandler) http.Handler { return a2asrv.NewJSONRPCHandler(h) }

// HandlerRoundTripper is front/a2a's HandlerRoundTripper, which a program
// that calls its agent with another A2A client uses without this module.
func HandlerRoundTripper(h http.Handler) http.RoundTripper { return fronta2a.HandlerRoundTripper(h) }
