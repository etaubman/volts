package volts

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Hold one command on the wire to fill the four remaining slots. Fencing
// the socket on deadline must release every queued reader without replay.
func TestDeadlineFencesQueueAndReconnects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	inFlight := make(chan struct{})
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{"flux.json.v1"},
		})
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.CloseNow()
		read := func() scriptFrame {
			_, wire, err := ws.Read(ctx)
			var frame scriptFrame
			if err != nil || decode(wire, &frame) != nil {
				t.Errorf("read: %v", err)
			}
			return frame
		}
		write := func(body string) {
			if err := ws.Write(ctx, websocket.MessageText, []byte(body)); err != nil {
				t.Error(err)
			}
		}
		if read().Op != "HELLO" {
			t.Error("expected HELLO")
			return
		}
		write(`{"op":"WELCOME","version":1,"rid":"hello","extensions":{"dx_read_v1":{"version":1}}}`)
		frame := read()
		if frame.Op != "COUNT" {
			t.Error("expected count")
			return
		}
		if connections.Add(1) == 1 {
			close(inFlight)
			if _, _, err = ws.Read(ctx); err == nil {
				t.Error("sent more than one request before the first reply")
			}
			return
		}
		write(`{"op":"COUNT_RESULT","rid":"` + frame.RID + `","exact":true,"count":"9007199254740993",
			"cut":{"topic":"orders","generation":"new","partition":"0","offset":"18446744073709551615"}}`)
		_, _, _ = ws.Read(ctx)
	}))
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http")
	client, err := Connect(ctx, url, "")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	orders := OpenTopic[any](client, "orders")
	short, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	pending := make(chan error, 5)
	request := func(c context.Context) {
		_, err := orders.Count(c, nil, nil)
		pending <- err
	}
	go request(short)
	select {
	case <-inFlight:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := 0; i < cap(client.queue); i++ {
		go request(ctx)
	}
	for len(client.queue) < cap(client.queue) && short.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	if _, err = orders.Count(ctx, nil, nil); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected backpressure, got %v", err)
	}
	var expired, closed int
	for i := 0; i < 5; i++ {
		select {
		case err := <-pending:
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				expired++
			case errors.Is(err, ErrClosed):
				closed++
			default:
				t.Fatalf("unexpected result: %v", err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if expired != 1 || closed != 4 {
		t.Fatalf("expired %d, closed %d", expired, closed)
	}
	fresh, err := client.Reconnect(ctx, url, "")
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	answer, err := OpenTopic[any](fresh, "orders").Count(ctx, nil, nil)
	if err != nil || answer.Value != 9007199254740993 || answer.Cut.Offset != ^Uint64(0) {
		t.Fatal(answer, err)
	}
}

type scriptFrame struct {
	Op, RID string
}
