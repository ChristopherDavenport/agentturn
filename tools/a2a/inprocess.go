package a2a

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"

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

// HandlerRoundTripper returns a round tripper that serves each request
// by calling h in this process, on a goroutine of its own, with no
// listener and no socket. The request h gets carries the method, URL,
// host, headers and body of the caller's and none of its context's
// values. Its context ends when the caller's does, when the caller
// closes the response body, and when h returns, as a served request's
// does; a handler that waits on its request's context therefore ends
// whenever the caller leaves, and a write after that fails.
//
// The response is returned once h has written its header, by
// WriteHeader, a first Write or a Flush, and its body streams what h
// writes: a Write returns when the caller has read it, so there is
// nothing to flush and the http.Flusher a streaming handler needs is
// there. A caller whose context ends reads that context's error from
// the body. A handler that panics aborts its own response and nothing
// else, as under net/http's server: the round trip fails when the
// header was not yet written, and the body's reader gets an error after
// it. Informational (1xx) headers are dropped.
func HandlerRoundTripper(h http.Handler) http.RoundTripper { return handlerRoundTripper{h} }

type handlerRoundTripper struct{ h http.Handler }

// errAborted is what a caller gets of a response its handler did not
// finish.
var errAborted = errors.New("in-process request aborted")

func (rt handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	var body []byte
	if req.Body != nil {
		// A round tripper reads and closes the body, whatever follows.
		var err error
		body, err = io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	sctx, cancel := context.WithCancel(context.Background())
	sreq, err := http.NewRequestWithContext(sctx, req.Method, req.URL.String(), bytes.NewReader(body))
	if err != nil {
		cancel()
		return nil, err
	}
	if req.Header != nil {
		sreq.Header = req.Header.Clone()
	}
	if req.Host != "" {
		sreq.Host = req.Host
	}
	sreq.RequestURI = req.URL.RequestURI()
	pr, pw := io.Pipe()
	w := &pipeResponse{header: http.Header{}, pw: pw, ready: make(chan struct{})}
	stop := context.AfterFunc(ctx, func() {
		// The reader gets the context's error, as the body of a
		// cancelled request does, and the handler's writes fail. The
		// body is closed before the handler is told: a handler that
		// returned on its context first would close it as ended, and a
		// pipe keeps the first error it is closed with.
		_ = pw.CloseWithError(context.Cause(ctx))
		cancel()
	})
	go func() {
		defer cancel()
		defer stop()
		defer func() {
			// A handler that panics aborts its response, as net/http's
			// server does for one, and takes nothing else down.
			if r := recover(); r != nil {
				err := fmt.Errorf("%w: the handler panicked: %v", errAborted, r)
				w.abort(err)
				_ = pw.CloseWithError(err)
				return
			}
			w.WriteHeader(http.StatusOK)
			_ = pw.Close()
		}()
		rt.h.ServeHTTP(w, sreq)
	}()
	select {
	case <-w.ready:
	case <-ctx.Done():
		// The handler's context has ended with the caller's, and it is
		// the handler's to return on it.
		return nil, context.Cause(ctx)
	}
	if w.err != nil {
		cancel()
		return nil, w.err
	}
	text := http.StatusText(w.code)
	if text == "" {
		text = "status code " + strconv.Itoa(w.code)
	}
	resp := &http.Response{
		Status: strconv.Itoa(w.code) + " " + text, StatusCode: w.code,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: w.sent, Body: pipeBody{pr, cancel}, ContentLength: -1, Request: req,
	}
	if n, err := strconv.ParseInt(w.sent.Get("Content-Length"), 10, 64); err == nil && n >= 0 {
		resp.ContentLength = n
	}
	return resp, nil
}

// pipeResponse is the http.ResponseWriter of an in-memory request. Its
// code, sent and err are written once, before ready is closed, and read
// only after.
type pipeResponse struct {
	header http.Header
	pw     *io.PipeWriter
	once   sync.Once
	ready  chan struct{}
	code   int
	sent   http.Header
	err    error
}

func (w *pipeResponse) Header() http.Header { return w.header }

func (w *pipeResponse) WriteHeader(code int) {
	if code >= 100 && code < 200 {
		// An informational response is not the response's header, and
		// nothing here reads one.
		return
	}
	w.once.Do(func() {
		w.code, w.sent = code, w.header.Clone()
		close(w.ready)
	})
}

// abort ends a response whose header was not written with err.
func (w *pipeResponse) abort(err error) {
	w.once.Do(func() {
		w.err = err
		close(w.ready)
	})
}

func (w *pipeResponse) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	if len(p) == 0 {
		// A pipe hands an empty write to a reader as a read of nothing.
		return 0, nil
	}
	return w.pw.Write(p)
}

// Flush implements http.Flusher, which the SDK's SSE writer requires: a
// write is in the reader's hands when Write returns, so only the header
// can be waiting.
func (w *pipeResponse) Flush() { w.WriteHeader(http.StatusOK) }

// pipeBody ends the served request's context when the caller closes the
// response, as closing a connection does.
type pipeBody struct {
	*io.PipeReader
	cancel context.CancelFunc
}

func (b pipeBody) Close() error {
	b.cancel()
	return b.PipeReader.Close()
}
