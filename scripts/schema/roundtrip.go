package main

import (
    "bufio"
    "encoding/json"
    "fmt"
    "os"
    topic "generated/orders"
)

func main() {
    if topic.Name != "desk.orders" || topic.Version != "1.0.0" {
        panic("binding")
    }
    input := bufio.NewScanner(os.Stdin)
    for input.Scan() {
        row, err := topic.Decode(input.Bytes(),"A")
        if err != nil {
            fmt.Println("null")
            continue
        }
        encoded, err := json.Marshal(row)
        if err != nil {
            panic(err)
        }
        fmt.Println(string(encoded))
    }
    if input.Err() != nil {
        panic(input.Err())
    }
}
