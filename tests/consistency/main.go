// Consistency decides whether one correct store, which does one thing at a
// time, could have given all the answers in a recording (this is called
// linearizability).
//
//	go run ./tests/consistency -judge calls.jsonl
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/anishathalye/porcupine"
)

func main() {
	limit := flag.Duration("limit", 30*time.Second, "how long to search for an order of the calls about one record")
	recording := flag.String("judge", "", "the recording")
	flag.Parse()
	ops, err := load(*recording)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for _, f := range judge(ops, *limit) {
		if fmt.Println(f.Key, f.Result, f.Why); f.Result != porcupine.Ok {
			defer os.Exit(1)
		}
	}
}
