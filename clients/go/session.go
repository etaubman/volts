// Package volts provides typed, context-aware reads on negotiated JSON WebSockets.
// Requests are serialized on a dedicated data connection. A transport error fences
// the connection and fails every queued caller.
package volts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

var (
	ErrUnsupported = errors.New("volts: unsupported capability")
	ErrClosed      = errors.New("volts: disconnected")
	ErrInvalid     = errors.New("volts: invalid reply")
	ErrBusy        = errors.New("volts: pending request limit")
)

// Uint64 is encoded on the wire as canonical unsigned decimal text.
type Uint64 uint64

func (x Uint64) MarshalJSON() ([]byte, error) { return json.Marshal(strconv.FormatUint(uint64(x), 10)) }
func (x *Uint64) UnmarshalJSON(raw []byte) error {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ErrInvalid
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || strconv.FormatUint(n, 10) != s {
		return ErrInvalid
	}
	*x = Uint64(n)
	return nil
}

// BrokerError is a correlated terminal broker rejection.
type BrokerError struct {
	Code      string
	Retryable bool
	RID       string
}

func (e *BrokerError) Error() string { return fmt.Sprintf("volts: %s (rid %s)", e.Code, e.RID) }

type registry map[string]struct{ Version uint32 }
type request struct {
	ctx   context.Context
	rid   string
	data  []byte
	reply chan result
}
type result struct {
	data []byte
	err  error
}

type Client struct {
	ws       *websocket.Conn
	welcome  json.RawMessage
	registry registry
	seq      atomic.Uint64
	queue    chan request
	closed   chan struct{}
	once     sync.Once
}

// Connect opens one session. The access token is sent only as part of HELLO.
func Connect(ctx context.Context, url, token string) (*Client, error) {
	return connect(ctx, url, token, false)
}

func connect(ctx context.Context, url, token string, streams bool) (*Client, error) {
	const protocol = "flux.json.v1"
	socket, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: []string{protocol}})
	if err != nil {
		return nil, err
	}
	client := &Client{ws: socket, queue: make(chan request, 4), closed: make(chan struct{})}
	socket.SetReadLimit(1 << 20)
	if socket.Subprotocol() != protocol {
		client.Close()
		return nil, ErrUnsupported
	}
	hello := map[string]any{"op": "HELLO", "rid": "hello", "client": "volts-go", "versions": []int{1},
		"capabilities": []string{"dx_extensions_v1", "dx_read_v1", "dx_query_v1"}}
	if streams {
		hello["capabilities"] = []string{"dx_extensions_v1", "dx_read_v1", "dx_query_v1", "dx_changefeed_v1"}
	}
	if token != "" {
		hello["token"] = token
	}
	data, err := json.Marshal(hello)
	if err != nil {
		client.Close()
		return nil, err
	}
	outcome := client.exchange(ctx, "hello", data)
	if outcome.err != nil {
		client.Close()
		if streams && len(outcome.data) > 0 {
			return nil, &FrameError{outcome.err, outcome.data}
		}
		return nil, outcome.err
	}
	var welcome struct {
		Op         string
		Version    uint32
		Extensions registry
	}
	if decode(outcome.data, &welcome) != nil || welcome.Op != "WELCOME" || welcome.Version != 1 {
		client.Close()
		return nil, ErrInvalid
	}
	client.registry = welcome.Extensions
	if streams {
		if !client.Supports("dx_changefeed_v1") {
			client.Close()
			return nil, ErrUnsupported
		}
		client.welcome = outcome.data
	} else {
		go client.serve()
	}
	return client, nil
}

// Reconnect fences the current socket and returns a freshly negotiated client.
// The caller supplies credentials again, then rebinds topics to the returned
// client. Requests on the previous client are never replayed implicitly.
func (c *Client) Reconnect(ctx context.Context, url, token string) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.Close(); err != nil {
		return nil, err
	}
	return Connect(ctx, url, token)
}

func (c *Client) Supports(name string) bool { return c.registry[name].Version == 1 }
func (c *Client) Close() error {
	var err error
	c.once.Do(func() { close(c.closed); err = c.ws.CloseNow() })
	return err
}

func decode(data []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return ErrInvalid
	}
	return nil
}

func (c *Client) exchange(ctx context.Context, rid string, data []byte) result {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.ws.Write(ctx, websocket.MessageText, data); err != nil {
		return result{err: err}
	}
	for {
		kind, body, err := c.ws.Read(ctx)
		if err != nil {
			return result{err: err}
		}
		var header struct {
			Op, RID, Code string
			Retryable     bool
		}
		if kind != websocket.MessageText || decode(body, &header) != nil {
			return result{err: ErrInvalid}
		}
		if header.Op == "HEARTBEAT" {
			continue
		}
		if header.RID != rid {
			return result{err: ErrInvalid}
		}
		if header.Op == "ERROR" {
			if header.Code == "" {
				return result{err: ErrInvalid}
			}
			return result{data: body, err: &BrokerError{header.Code, header.Retryable, rid}}
		}
		return result{data: body}
	}
}
func (c *Client) serve() {
	defer c.Close()
	for {
		select {
		case <-c.closed:
			return
		case cmd := <-c.queue:
			if err := cmd.ctx.Err(); err != nil {
				cmd.reply <- result{err: err}
				continue
			}
			outcome := c.exchange(cmd.ctx, cmd.rid, cmd.data)
			cmd.reply <- outcome
			var refusal *BrokerError
			if outcome.err != nil && !errors.As(outcome.err, &refusal) {
				return
			}
		}
	}
}

func (c *Client) call(ctx context.Context, cap, op string, body map[string]any, expected string, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.Supports(cap) {
		return ErrUnsupported
	}
	rid := strconv.FormatUint(c.seq.Add(1), 10)
	body["op"] = op
	body["rid"] = rid
	wire, err := json.Marshal(body)
	if err != nil {
		return err
	}
	if len(wire) > 1<<20 {
		return errors.New("volts: request too large")
	}
	cmd := request{ctx: ctx, rid: rid, data: wire, reply: make(chan result, 1)}
	select {
	case <-c.closed:
		if err := ctx.Err(); err != nil {
			return err
		}
		return ErrClosed
	case c.queue <- cmd:
	default:
		return ErrBusy
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closed:
		if err := ctx.Err(); err != nil {
			return err
		}
		return ErrClosed
	case reply := <-cmd.reply:
		if err := ctx.Err(); err != nil {
			return err
		}
		if reply.err != nil {
			return reply.err
		}
		var header struct{ Op string }
		if decode(reply.data, &header) != nil || header.Op != expected {
			return ErrInvalid
		}
		return decode(reply.data, out)
	}
}
