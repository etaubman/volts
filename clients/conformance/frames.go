package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	volts "volts.local/client"
)

func output(frame json.RawMessage, err error) {
	if err != nil {
		var refusal *volts.FrameError
		if !errors.As(err, &refusal) {
			panic(err)
		}
		frame = refusal.Frame
	}
	fmt.Println(string(frame))
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	s, err := volts.ConnectStream(ctx, os.Args[1], os.Args[2])
	if err != nil {
		output(nil, err)
		return
	}
	defer s.Close()
	output(s.Welcome(), nil)
	input := bufio.NewScanner(os.Stdin)
	for input.Scan() {
		if len(input.Bytes()) > 0 {
			if err := s.Send(ctx, json.RawMessage(input.Bytes())); err != nil {
				panic(err)
			}
		}
		output(s.Receive(ctx))
	}
	if err := input.Err(); err != nil {
		panic(err)
	}
}
