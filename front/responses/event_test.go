package responses

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/ChristopherDavenport/agenttool"
	"github.com/ChristopherDavenport/agentturn"
	"github.com/ChristopherDavenport/openresponses"
	"github.com/ChristopherDavenport/openresponses/streamtest"
)

// offerReader answers with the offers its request carried.
type offerReader struct{ offers *[]openresponses.Presentation }

func (m offerReader) CreateStream(_ context.Context, req openresponses.Request, sink openresponses.EventSink) error {
	*m.offers, _ = openresponses.RequestOffers(req)
	em := openresponses.NewEmitter(sink, openresponses.NewResponse(req))
	w, err := em.Message(openresponses.PhaseFinalAnswer)
	if err != nil {
		return err
	}
	if err := w.Text("read"); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return em.Complete()
}

// TestAnEventItemInTheCallersConversationIsOfferedItsFrame: the adapter
// runs the low-level loop, which has no inbox, so no event reaches it
// from a tool; an event item the caller sends back among its input, as
// it holds the conversation, is a transcript item like any other and the
// loop offers its frame with the request.
func TestAnEventItemInTheCallersConversationIsOfferedItsFrame(t *testing.T) {
	var offers []openresponses.Presentation
	a := New(agentturn.Config{Model: offerReader{&offers}, ModelName: "m"})
	ev := agenttool.EventItem(agenttool.EventOccurrence{ID: "e1", Name: "pinged", Data: json.RawMessage(`{"n":1}`)})
	// The caller's input arrives as JSON.
	raw, err := json.Marshal(openresponses.Items{openresponses.UserText("go"), ev, openresponses.UserText("now?")})
	if err != nil {
		t.Fatal(err)
	}
	var input openresponses.Items
	if err := json.Unmarshal(raw, &input); err != nil {
		t.Fatal(err)
	}
	sink, err := streamtest.Run(context.Background(), a, request(input...))
	if err != nil {
		t.Fatal(err)
	}
	if sink.Response().OutputText() != "read" {
		t.Fatalf("response = %q", sink.Response().OutputText())
	}
	if len(offers) != 1 || offers[0].Of[0] != 1 {
		t.Fatalf("offers = %+v, want the event's at position 1", offers)
	}
	if m, ok := offers[0].Items[0].(*openresponses.Message); !ok || !strings.Contains(m.Text(), "[Event from") || !strings.Contains(m.Text(), `"n":1`) {
		t.Errorf("offered %#v, want the event's frame", offers[0].Items[0])
	}
}
