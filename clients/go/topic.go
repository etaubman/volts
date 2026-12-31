package volts

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

const readCap = "dx_read_v1"
const queryCap = "dx_query_v1"

type Position struct {
	Topic      string `json:"topic"`
	Generation string `json:"generation"`
	Partition  string `json:"partition"`
	Offset     Uint64 `json:"offset"`
}

func (p Position) valid(name string) bool {
	return p.Topic == name && p.Generation != "" && p.Partition == "0"
}

type Row[T any] struct {
	Key     string
	Version Uint64
	Data    T
}
type Read[T any] struct {
	Cut   Position
	Value T
}
type Topic[T any] struct {
	c    *Client
	name string
}

func OpenTopic[T any](c *Client, name string) Topic[T] { return Topic[T]{c: c, name: name} }

type rawRow struct {
	Key     string
	Version *Uint64
	Data    json.RawMessage
}
type lookup struct {
	Key   string
	Found *bool
	Row   *rawRow
}

func (r rawRow) parse(cut Position) (*Row[json.RawMessage], error) {
	if r.Key == "" || r.Version == nil || *r.Version > cut.Offset || len(r.Data) == 0 || r.Data[0] != '{' {
		return nil, ErrInvalid
	}
	return &Row[json.RawMessage]{r.Key, *r.Version, r.Data}, nil
}

func materialize[T any](r *rawRow, cut Position) (*Row[T], error) {
	checked, err := r.parse(cut)
	if err != nil {
		return nil, err
	}
	value := &Row[T]{Key: checked.Key, Version: checked.Version}
	if err := decode(checked.Data, &value.Data); err != nil {
		return nil, fmt.Errorf("volts: document: %w", err)
	}
	return value, nil
}

func (t Topic[T]) lookup(ctx context.Context, keys []string, many bool, min *Position) (Read[[]*Row[T]], error) {
	var out Read[[]*Row[T]]
	if len(keys) < 1 || len(keys) > 256 {
		return out, fmt.Errorf("volts: require 1 to 256 keys")
	}
	args := map[string]any{"topic": t.name}
	op := "GET"
	if many {
		op = "GET_MANY"
		args["keys"] = keys
	} else {
		args["key"] = keys[0]
	}
	if min != nil {
		if !min.valid(t.name) {
			return out, ErrInvalid
		}
		args["minPosition"] = *min
	}
	var reply struct {
		lookup
		Items      []lookup
		Cut        Position
		Generation string
	}
	if err := t.c.call(ctx, readCap, op, args, op+"_RESULT", &reply); err != nil {
		return out, err
	}
	cut := reply.Cut
	if !cut.valid(t.name) || cut.Generation != reply.Generation ||
		(min != nil && (min.Generation != cut.Generation || min.Offset > cut.Offset)) {
		return out, ErrInvalid
	}
	items := reply.Items
	if !many {
		items = []lookup{reply.lookup}
	}
	if len(items) != len(keys) {
		return out, ErrInvalid
	}
	images := make([]*Row[T], len(items))
	for i, item := range items {
		if item.Key != keys[i] || item.Found == nil || *item.Found != (item.Row != nil) {
			return out, ErrInvalid
		}
		if !*item.Found {
			continue
		}
		if item.Row.Key != keys[i] {
			return out, ErrInvalid
		}
		row, err := materialize[T](item.Row, cut)
		if err != nil {
			return out, err
		}
		images[i] = row
	}
	return Read[[]*Row[T]]{cut, images}, nil
}

func (t Topic[T]) Get(ctx context.Context, key string) (Read[*Row[T]], error) {
	return t.GetAfter(ctx, key, nil)
}
func (t Topic[T]) GetAfter(ctx context.Context, key string, min *Position) (Read[*Row[T]], error) {
	result, err := t.lookup(ctx, []string{key}, false, min)
	if err != nil {
		return Read[*Row[T]]{}, err
	}
	return Read[*Row[T]]{result.Cut, result.Value[0]}, nil
}
func (t Topic[T]) GetMany(ctx context.Context, keys []string) (Read[[]*Row[T]], error) {
	return t.lookup(ctx, keys, true, nil)
}
func (t Topic[T]) Count(ctx context.Context, filter, params any) (Read[Uint64], error) {
	args := map[string]any{"topic": t.name}
	if filter != nil {
		args["filter"] = filter
	}
	if params != nil {
		args["params"] = params
	}
	var reply struct {
		Cut   Position
		Count *Uint64
		Exact bool
	}
	if err := t.c.call(ctx, readCap, "COUNT", args, "COUNT_RESULT", &reply); err != nil {
		return Read[Uint64]{}, err
	}
	if !reply.Cut.valid(t.name) || !reply.Exact || reply.Count == nil {
		return Read[Uint64]{}, ErrInvalid
	}
	return Read[Uint64]{reply.Cut, *reply.Count}, nil
}
func (t Topic[T]) Describe(ctx context.Context) (map[string]any, error) {
	var doc map[string]any
	err := t.c.call(ctx, readCap, "DESCRIBE_TOPIC", map[string]any{"topic": t.name}, "TOPIC_DESCRIPTION", &doc)
	if err == nil && doc["topic"] != t.name {
		return nil, ErrInvalid
	}
	return doc, err
}

type Query[T any] struct {
	topic  Topic[T]
	plan   any
	params any
}

func (t Topic[T]) Query(plan, params any) Query[T] { return Query[T]{t, plan, params} }
func (q Query[T]) fields() map[string]any {
	f := map[string]any{"topic": q.topic.name, "plan": q.plan}
	if q.params != nil {
		f["params"] = q.params
	}
	return f
}
func (q Query[T]) Explain(ctx context.Context) (map[string]any, error) {
	var reply map[string]any
	err := q.topic.c.call(ctx, queryCap, "EXPLAIN_QUERY", q.fields(), "QUERY_EXPLAIN", &reply)
	return reply, err
}

// Pages pulls one page at a time. Stop iteration by returning false. Yield runs
// on the caller's goroutine and can issue another request on this session.
func (q Query[T]) Pages(ctx context.Context, size int, yield func(Read[[]Row[T]]) bool) error {
	if size < 1 || size > 256 || yield == nil {
		return ErrInvalid
	}
	args := q.fields()
	args["pageSize"] = size
	op := "QUERY"
	var queryID string
	var pinned Position
	var done bool
	defer func() {
		if queryID == "" || done {
			return
		}
		deadline, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = q.topic.c.call(deadline, queryCap, "QUERY_CANCEL", map[string]any{"queryId": queryID}, "ACK", &struct{}{})
	}()
	for {
		var reply struct {
			Cut     Position
			Rows    *[]rawRow
			Done    *bool
			Cursor  string
			QueryID string
		}
		if err := q.topic.c.call(ctx, queryCap, op, args, "QUERY_PAGE", &reply); err != nil {
			return err
		}
		if !reply.Cut.valid(q.topic.name) || reply.QueryID == "" || reply.Done == nil || reply.Rows == nil ||
			*reply.Done != (reply.Cursor == "") || len(*reply.Rows) > size {
			return ErrInvalid
		}
		if queryID == "" {
			queryID, pinned = reply.QueryID, reply.Cut
		}
		if reply.QueryID != queryID || reply.Cut != pinned {
			return ErrInvalid
		}
		page := Read[[]Row[T]]{Cut: pinned}
		for _, item := range *reply.Rows {
			parsed, err := materialize[T](&item, pinned)
			if err != nil {
				return err
			}
			page.Value = append(page.Value, *parsed)
		}
		done = *reply.Done
		if !yield(page) || done {
			return nil
		}
		op = "QUERY_NEXT"
		args = map[string]any{"cursor": reply.Cursor}
	}
}
