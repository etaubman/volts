package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	volts "volts.local/client"
)

func run(url string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := volts.ConnectStream(ctx, url, "")
	if err != nil {
		return err
	}
	defer stream.Close()
	if err := stream.Send(ctx, map[string]any{
		"op": "PUBLISH", "rid": "quote", "topic": "orders", "key": "A",
		"data": map[string]int{"qty": 1},
	}); err != nil {
		return err
	}
	for {
		frame, err := stream.Receive(ctx)
		if err != nil {
			return err
		}
		var reply struct{ Op, RID, Offset string }
		if err := json.Unmarshal(frame, &reply); err != nil {
			return err
		}
		if reply.Op == "ACK" && reply.RID == "quote" {
			fmt.Println("Applied at", reply.Offset)
			return nil
		}
	}
}

func main() {
	if err := run(os.Args[1]); err != nil {
		log.Fatal(err)
	}
}
