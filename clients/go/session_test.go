package volts

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

func TestExact(t *testing.T) {
	for _, s := range []string{"null", "1", `"1e2"`, `"01"`, `"18446744073709551616"`, `"-1"`} {
		if decode([]byte(s), new(Uint64)) == nil {
			t.Errorf("accepted %s", s)
		}
	}
	var n Uint64
	if decode([]byte(`"18446744073709551615"`), &n) != nil || n != ^Uint64(0) {
		t.Fatal(n)
	}
	raw, _ := n.MarshalJSON()
	if string(raw) != `"18446744073709551615"` {
		t.Fatal(string(raw))
	}
}
func TestLive(t *testing.T) {
	addr := os.Getenv("VOLTS_DX_LIVE")
	if addr == "" {
		t.Skip("scripts/test-dx.py starts a fresh loopback broker")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	s, err := Connect(ctx, addr, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.Supports("dx_read_v1") || s.Supports("dx_queue_v1") {
		t.Fatal("registry")
	}
	fresh, err := s.Reconnect(ctx, addr, "")
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if _, err = OpenTopic[any](s, "orders").Get(ctx, "A"); !errors.Is(err, ErrClosed) {
		t.Fatal("old handle stayed active", err)
	}
	s = fresh
	type Order struct {
		Qty json.Number `json:"qty"`
	}
	orders := OpenTopic[Order](s, "orders")
	first, err := orders.Get(ctx, "A")
	if err != nil || first.Value == nil || first.Value.Data.Qty != "100" {
		t.Fatal(first, err)
	}
	count, err := orders.Count(ctx, nil, nil)
	if err != nil || count.Value != 3 {
		t.Fatal(count, err)
	}
	batch, err := orders.GetMany(ctx, []string{"B", "missing", "B"})
	if err != nil || len(batch.Value) != 3 || batch.Value[1] != nil || *batch.Value[0] != *batch.Value[2] {
		t.Fatal(batch, err)
	}
	lookup, err := orders.GetAfter(ctx, "A", &first.Cut)
	if err != nil || lookup.Cut != first.Cut {
		t.Fatal(err)
	}
	if _, err = orders.Describe(ctx); err != nil {
		t.Fatal(err)
	}
	q := orders.Query(map[string]any{"sort": []any{map[string]any{"field": "/qty", "dir": "desc"}}}, nil)
	if _, err = q.Explain(ctx); err != nil {
		t.Fatal(err)
	}
	var got string
	err = q.Pages(ctx, 1, func(p Read[[]Row[Order]]) bool {
		if p.Cut != first.Cut {
			t.Fatal("different query image")
		}
		for _, r := range p.Value {
			got += r.Key
		}
		return true
	})
	if err != nil || got != "BAC" {
		t.Fatal(err, got)
	}
	aborted, stop := context.WithCancel(ctx)
	stop()
	if _, err = orders.Get(aborted, "A"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err = orders.Get(ctx, "B"); err != nil {
		t.Fatal(err)
	}
}
