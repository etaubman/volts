package volts

import (
	"context"
	"encoding/json"

	"github.com/coder/websocket"
)

// Stream is a dedicated JSON session. Use one reader and unique request IDs.
// Commands are never replayed. Reconnect by closing and calling ConnectStream.
type Stream struct{ client *Client }

// FrameError preserves the complete refusal. Use errors.As for *BrokerError.
type FrameError struct {
	error
	Frame json.RawMessage
}

func (e *FrameError) Unwrap() error { return e.error }

// ConnectStream requires changefeed version 1 and starts no background reader.
func ConnectStream(ctx context.Context, url, token string) (*Stream, error) {
	c, err := connect(ctx, url, token, true)
	if err != nil {
		return nil, err
	}
	return &Stream{c}, nil
}

func (s *Stream) Close() error { return s.client.Close() }

// Welcome returns an owned copy of the negotiated limits and extensions.
func (s *Stream) Welcome() json.RawMessage {
	return append(json.RawMessage(nil), s.client.welcome...)
}

// Send submits one command. Only a matching receipt confirms a write.
func (s *Stream) Send(ctx context.Context, command any) error {
	body, err := json.Marshal(command)
	if err != nil {
		return err
	}
	var header struct{ Op, RID string }
	if len(body) > 1<<20 || decode(body, &header) != nil || header.Op == "" || header.RID == "" {
		return ErrInvalid
	}
	return s.client.ws.Write(ctx, websocket.MessageText, body)
}

// Receive returns the next frame in wire order. A FrameError preserves the
// broker code, retryability and any recovery cursor. Continue for batch siblings.
func (s *Stream) Receive(ctx context.Context) (json.RawMessage, error) {
	kind, data, err := s.client.ws.Read(ctx)
	if err != nil {
		return nil, err
	}
	var header struct {
		Op, RID, Code string
		Retryable     bool
	}
	if kind != websocket.MessageText || decode(data, &header) != nil || header.Op == "" {
		s.Close()
		return nil, ErrInvalid
	}
	if header.Op == "ERROR" {
		return nil, &FrameError{&BrokerError{header.Code, header.Retryable, header.RID}, data}
	}
	return data, nil
}
