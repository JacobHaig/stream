// Package cli has the small helpers that the example programs share: choosing
// the data folder and making the logger.
package cli

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
)

// DataFolder returns the absolute path of the data folder. With an empty
// dir it creates a new temporary folder, with a folder named name inside it
// (so that a SQL project there is named name). Otherwise dir must be new or
// empty: in a folder from an earlier run, the old files were already read,
// and the example would have nothing to do.
func DataFolder(dir, name string) (string, error) {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			return "", err
		}
		dir = filepath.Join(tmp, name)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	if len(entries) > 0 {
		return "", fmt.Errorf("folder %s is not empty: choose a new or empty folder", dir)
	}
	return filepath.Abs(dir)
}

// Logger returns the logger for the engine's event log. By default it shows
// only warnings and errors; verbose shows every event.
func Logger(verbose bool) *slog.Logger {
	level := slog.LevelWarn
	if verbose {
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}
