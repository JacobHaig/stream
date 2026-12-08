// Command stream runs declarative, incremental SQL pipelines: put .sql
// files in a folder and run them, with no Go code.
//
//	stream validate ./pipelines      # parse, bind, print schemas and plans
//	stream run ./pipelines --once    # process what is there, then stop
//	stream run ./pipelines           # keep tables up to date until Ctrl-C
//	stream show page_views --dir ./pipelines
//
// Run 'stream help' for every command and flag.
package main

import (
	"context"
	"os"

	"github.com/uhstray-io/stream/internal/cli"
)

func main() {
	os.Exit(cli.Main(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
