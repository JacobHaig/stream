package cli

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// A 24 MiB target gives one source a 1 MiB share. Three padded records
// fit in the file bound but need two pieces under that share. Check the
// committed files so a command that silently drops the option fails.
func TestEngineMemoryLimit(t *testing.T) {
	padding := strings.Repeat(" ", 384<<10)
	for _, command := range []string{"run", "serve"} {
		for _, test := range []struct {
			name   string
			config string
			flags  []string
			files  int
		}{
			{"default", "", nil, 1},
			{"configured", "memory_limit: 24MiB", nil, 2},
			{"override", "memory_limit: 96MiB", []string{"--memory-limit", "24MiB"}, 2},
			{"disable", "memory_limit: 24MiB", []string{"--memory-limit=0"}, 1},
		} {
			t.Run(command+"/"+test.name, func(t *testing.T) {
				dir := settingsProject(t, test.config+`
defaults:
  trigger: { every: 50ms }
  ingestion: { memory_bound: 4MiB }
`, map[string]string{"events": copyOf("events")})
				land(t, dir, "input.json", `{"id":1}`+padding, `{"id":2}`+padding, `{"id":3}`+padding)
				if command == "run" {
					runCLI(t, append([]string{"run", dir, "--once"}, test.flags...)...)
				} else {
					serveUntilWithFlags(t, dir, test.flags, "three rows", func(observe.Pipeline) bool {
						return rowCount(t, dir, "events") == 3
					}, "events")
				}
				commits, err := table.Log(t.Context(), filepath.Join(dir, "_lake", "events"))
				if err != nil {
					t.Fatal(err)
				}
				if len(commits) != 1 || len(commits[0].Adds) != test.files || rowCount(t, dir, "events") != 3 {
					t.Fatalf("want three rows in one commit with %d files, got %+v", test.files, commits)
				}
			})
		}
	}
}

func TestMemoryLimitErrors(t *testing.T) {
	dir := settingsProject(t, "memory_limit: 10MiB\n", map[string]string{"first": copyOf("first"), "second": copyOf("second")})
	land(t, dir, "input.json", `{"id":1}`)
	for _, command := range []string{"run", "serve", "validate"} {
		args := []string{command, dir}
		switch command {
		case "run":
			args = append(args, "--once")
		case "serve":
			args = append(args, "--addr", "127.0.0.1:0")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		output := &syncBuffer{}
		code := Main(ctx, args, output, output)
		cancel()
		if code != 1 || !strings.Contains(output.String(), "too small for 2 pipelines") {
			t.Errorf("%s: want a pipeline count error, got %d, %s", command, code, output)
		}
		if command != "validate" {
			output = &syncBuffer{}
			code = Main(t.Context(), append(args, "--memory-limit=-1"), output, output)
			if code != 2 || !strings.Contains(output.String(), "not a size") {
				t.Errorf("%s: want a flag error, got %d, %s", command, code, output)
			}
		}
	}
}
