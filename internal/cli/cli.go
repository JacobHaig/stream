// Package cli implements the stream command: run, validate and show SQL
// pipelines with no Go code.
//
// Commands are registered in a table (Register), so that later commands,
// such as `stream serve`, are added without touching the others. Each
// command parses its own flags with the flag package; flags may come before
// or after the positional arguments.
//
// Known limits:
//
//   - plan.Compile is all or nothing per pipeline: when one table of a
//     pipeline has an error, validate shows the logical plan text (not the
//     compiled operator tree) for every table of that pipeline.
//   - The compiled plan of a read_files scan names the source but not its
//     options (format, path); the logical plan text shows them.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// Env is where a command writes, and how.
type Env struct {
	Stdout io.Writer
	Stderr io.Writer
	// Color and ErrColor are true when Stdout and Stderr are terminals and
	// NO_COLOR is not set (see --color).
	Color, ErrColor bool
}

// Command is one subcommand of stream.
type Command struct {
	Name    string
	Summary string // one line, for `stream help`
	Usage   string // the synopsis, such as "stream run DIR [flags]"
	// Help is extra text printed after the flags by `stream CMD -h`.
	Help string
	// Flags declares the command's flags on fs and returns a function that
	// runs the command with the positional arguments.
	Flags func(fs *flag.FlagSet) func(ctx context.Context, env *Env, args []string) error
}

var commands []*Command

// Register adds a command. It panics if the name is taken.
func Register(c *Command) {
	if Lookup(c.Name) != nil {
		panic("cli: command " + c.Name + " registered twice")
	}
	commands = append(commands, c)
}

// Lookup returns the command with the name, or nil.
func Lookup(name string) *Command {
	for _, c := range commands {
		if c.Name == name {
			return c
		}
	}
	return nil
}

// ExitError makes Main exit with Code. If Err is nil, nothing more is
// printed (the command has already reported the problem).
type ExitError struct {
	Code int
	Err  error
}

func (e *ExitError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("exit %d", e.Code)
	}
	return e.Err.Error()
}

func (e *ExitError) Unwrap() error { return e.Err }

// usageError is a mistake on the command line: exit code 2.
func usageError(format string, args ...any) error {
	return &ExitError{Code: 2, Err: fmt.Errorf(format, args...)}
}

// failed is the error of a command that printed its own report: exit code 1.
var failed = &ExitError{Code: 1}

// Main runs the stream command with args (without the program name) and
// returns the exit code: 0 on success, 1 when the command failed, 2 for a
// usage error.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	noColor := os.Getenv("NO_COLOR") != ""
	env := &Env{Stdout: stdout, Stderr: stderr, Color: isTerminal(stdout) && !noColor, ErrColor: isTerminal(stderr) && !noColor}
	if len(args) == 0 {
		printHelp(stderr)
		return 2
	}
	name := args[0]
	switch name {
	case "help", "-h", "-help", "--help":
		if len(args) > 1 && Lookup(args[1]) != nil {
			return Main(ctx, []string{args[1], "-h"}, stdout, stderr)
		}
		printHelp(stdout)
		return 0
	case "-version", "--version":
		name = "version"
	}
	cmd := Lookup(name)
	if cmd == nil {
		fmt.Fprintf(stderr, "stream: unknown command %q\n\n", name)
		printHelp(stderr)
		return 2
	}
	fs := flag.NewFlagSet("stream "+cmd.Name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	run := cmd.Flags(fs)
	color := fs.String("color", "auto", "colour output: auto (when the output is a terminal and NO_COLOR is unset), always or never")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: %s\n\n%s\n", cmd.Usage, cmd.Summary)
		var hasFlags bool
		fs.VisitAll(func(*flag.Flag) { hasFlags = true })
		if hasFlags {
			fmt.Fprintf(fs.Output(), "\nFlags:\n")
			fs.PrintDefaults()
		}
		if cmd.Help != "" {
			fmt.Fprintf(fs.Output(), "\n%s\n", strings.TrimSpace(cmd.Help))
		}
	}
	pos, err := parseInterleaved(fs, args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		return 2 // the flag package printed the error and the usage
	}
	switch *color {
	case "auto":
	case "always":
		env.Color, env.ErrColor = true, true
	case "never":
		env.Color, env.ErrColor = false, false
	default:
		fmt.Fprintf(stderr, "stream %s: --color must be auto, always or never, got %q\n", cmd.Name, *color)
		return 2
	}
	err = run(ctx, env, pos)
	var ee *ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &ee):
		if ee.Err != nil {
			fmt.Fprintf(stderr, "stream %s: %v\n", cmd.Name, ee.Err)
		}
		if ee.Code == 2 {
			fmt.Fprintf(stderr, "Run 'stream %s -h' for usage.\n", cmd.Name)
		}
		return ee.Code
	default:
		fmt.Fprintf(stderr, "stream %s: %v\n", cmd.Name, err)
		return 1
	}
}

// parseInterleaved parses flags that may come before, between or after the
// positional arguments, which it returns in order. "--" ends the flags.
func parseInterleaved(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return pos, nil
		}
		// flag stops at "--" (and drops it) or at the first non-flag.
		if i := len(args) - len(rest); i > 0 && args[i-1] == "--" {
			return append(pos, rest...), nil
		}
		pos = append(pos, rest[0])
		args = rest[1:]
	}
}

func printHelp(w io.Writer) {
	fmt.Fprintf(w, "stream runs declarative, incremental SQL pipelines.\n\nUsage:\n  stream <command> [arguments]\n\nCommands:\n")
	cs := slices.Clone(commands)
	slices.SortFunc(cs, func(a, b *Command) int { return strings.Compare(a.Name, b.Name) })
	width := 0
	for _, c := range cs {
		width = max(width, len(c.Name))
	}
	for _, c := range cs {
		fmt.Fprintf(w, "  %-*s  %s\n", width, c.Name, c.Summary)
	}
	fmt.Fprintf(w, "\nRun 'stream help <command>' or 'stream <command> -h' for details.\n")
}

// isTerminal reports whether w is a terminal: a character device other
// than the null device.
func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil || fi.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	if null, err := os.Stat(os.DevNull); err == nil && os.SameFile(fi, null) {
		return false
	}
	return true
}
