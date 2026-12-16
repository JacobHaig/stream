// Command guarantees runs a SQL project through a budget pause and recovery.
package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/server"
)

//go:embed stream.yaml sql landing
var project embed.FS

func main() {
	dir := flag.String("dir", "", "new or empty project folder")
	keep := flag.Bool("keep", false, "keep the temporary project folder")
	flag.Parse()
	if err := start(*dir, *keep); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func start(dir string, keep bool) error {
	if dir == "" {
		temp, err := os.MkdirTemp("", "stream-guarantees-")
		if err != nil {
			return err
		}
		dir = temp
		if !keep {
			defer os.RemoveAll(dir)
		}
	} else if entries, err := os.ReadDir(dir); err != nil && !os.IsNotExist(err) {
		return err
	} else if len(entries) > 0 {
		return fmt.Errorf("choose a new or empty folder: %s is not empty", dir)
	}
	if err := os.CopyFS(dir, project); err != nil {
		return err
	}
	// The SQL reads landing/ relative to the project folder.
	original, err := os.Getwd()
	if err != nil {
		return err
	}
	if err := os.Chdir(dir); err != nil {
		return err
	}
	defer os.Chdir(original)
	fmt.Println("Project folder:", dir)
	return run(context.Background(), os.Stdout)
}

func run(ctx context.Context, out io.Writer) error {
	settings, err := config.Load("stream.yaml")
	if err != nil {
		return err
	}
	app, err := server.FromConfig(settings)
	if err != nil {
		return err
	}
	// Run the same scheduler as stream serve without opening a port.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	done := make(chan struct{})
	var serviceErr error
	go func() {
		defer close(done)
		serviceErr = app.RunService(ctx)
	}()
	defer func() { cancel(); <-done }()

	service := app.Service()
	wait := func(what string, ready func() bool) error {
		for !ready() {
			for _, update := range app.Recorder().Updates("shop", 0, 1) {
				if update.State == observe.UpdateFailed {
					return errors.New(update.Error)
				}
			}
			select {
			case <-done:
				return fmt.Errorf("service stopped waiting for %s: %v", what, serviceErr)
			case <-ctx.Done():
				return fmt.Errorf("waiting for %s: %w", what, ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
		}
		return nil
	}

	// All three rows count against the budget, including the quarantined row.
	if err := wait("budget pause", func() bool {
		state, _ := service.Snapshot("shop")
		return state.Budget != nil && state.Budget.Held
	}); err != nil {
		return err
	}
	state, _ := service.Snapshot("shop")
	limit := state.Budget.Limits[0]
	fmt.Fprintf(out, "Paused after commit: %s used %v, limit %v\n", limit.Dimension, limit.Used, limit.Limit)

	// A paused pipeline still reports how long its input has waited.
	if err := os.WriteFile("landing/second.jsonl", []byte(`{"order_id":104,"amount":35}`+"\n"), 0o644); err != nil {
		return err
	}
	level := func(want string) bool {
		for _, status := range service.Freshness("shop") {
			if status.Level == want {
				return true
			}
		}
		return false
	}
	if err := wait("freshness breach", func() bool { return level("breach") }); err != nil {
		return err
	}
	fmt.Fprintln(out, "Freshness breach: second.jsonl is waiting. Resuming shop.")
	if err := service.Resume("shop"); err != nil {
		return err
	}
	if err := wait("freshness recovery", func() bool { return level("ok") }); err != nil {
		return err
	}
	fmt.Fprintln(out, "Fresh again.")
	for _, name := range []string{"orders", "orders_quarantine"} {
		rows, err := stream.ReadSnapshot(ctx, filepath.Join(settings.Storage, name))
		if err != nil {
			return err
		}
		fmt.Fprintln(out, name)
		for _, line := range rows.Lines() {
			fmt.Fprintln(out, " ", line)
		}
	}
	versions, err := lineage.Versions(ctx, filepath.Join(settings.Storage, "orders"), lineage.VersionOptions{})
	if err != nil {
		return err
	}
	for _, version := range versions {
		for _, epoch := range version.Epochs {
			for _, read := range epoch.Reads {
				for _, file := range read.Files {
					fmt.Fprintf(out, "orders version %d read %s\n", version.Version, file.Key)
				}
			}
		}
	}
	return nil
}
