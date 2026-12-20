package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/server"
)

func init() {
	Register(&Command{
		Name:    "serve",
		Summary: "run the pipelines as a service with a dashboard, an HTTP API and metrics, until stopped",
		Usage:   "stream serve [DIR|stream.yaml] [--addr host:port] [--shutdown-grace duration] [flags]",
		Help: `Config
  DIR (default: the current folder) is a project folder. Its stream.yaml
  (or stream.yml, stream.json) sets storage, checkpoints, the server and
  each pipeline's trigger; without one, every folder with .sql files is a
  pipeline (see 'stream run -h') and every default applies. Start with an
  empty folder to build your first pipeline in the editor. A config file
  can be given instead of DIR. Relative paths in the SQL are relative to
  the folder of the config.

Server
  The default address is 127.0.0.1:8081: this machine only. If the port is
  taken, serve fails; it never picks another port. An address that other
  machines can reach needs an auth token (STREAM_TOKEN or server.auth_token)
  or server.allow_unauthenticated: true. The dashboard is at /, the API at
  /api/ and Prometheus metrics at /metrics.

Stopping
  SIGINT (Ctrl-C) or SIGTERM stops serve cleanly: each running update
  finishes the epoch it is in, saves it and starts no other, so the next
  start has nothing to do again. An epoch that is not done within the
  shutdown grace (--shutdown-grace or server.shutdown_grace, default 10s)
  is cut, and the next start does it again. A second Ctrl-C quits at once
  (that is safe too).

Exit status: 0 after a clean stop, 1 on errors.`,
		Flags: func(fs *flag.FlagSet) func(context.Context, *Env, []string) error {
			addr := fs.String("addr", "", "listen `address` (default: server.address of stream.yaml, else 127.0.0.1:8081)")
			verbose := fs.Bool("v", false, "verbose: log at debug level")
			capture := fs.Bool("lineage", false, lineageUsage)
			var grace graceFlag
			fs.Func("shutdown-grace", "on a stop, how long running updates may take to finish their epoch, such as 30s or 5m; "+
				"0 cuts at once (default: server.shutdown_grace of stream.yaml, else 10s)", grace.set)
			var memoryLimit memoryLimitFlag
			memoryLimit.register(fs)
			var target targetFlag
			target.register(fs)
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) > 1 {
					return usageError("want at most one folder or stream.yaml, got %d arguments", len(args))
				}
				arg := "."
				if len(args) == 1 {
					arg = args[0]
				}
				return serve(ctx, env, arg, serveFlags{addr: *addr, verbose: *verbose, capture: *capture, grace: grace,
					memoryLimit: memoryLimit, target: target})
			}
		},
	})
}

// serveFlags are the flags of stream serve.
type serveFlags struct {
	addr             string
	verbose, capture bool
	grace            graceFlag
	memoryLimit      memoryLimitFlag
	target           targetFlag
}

// graceFlag is --shutdown-grace. It wins over server.shutdown_grace.
type graceFlag struct {
	grace time.Duration
	given bool
}

func (option *graceFlag) set(value string) error {
	grace, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil {
		return fmt.Errorf("want a duration such as 30s or 5m: %w", err)
	}
	if grace < 0 {
		return fmt.Errorf("want 0 or more, not %s", value)
	}
	option.grace, option.given = grace, true
	return nil
}

func serve(ctx context.Context, env *Env, arg string, flags serveFlags) error {
	cfg, err := config.ForService(arg, flags.target.options()...)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	cfg.MemoryLimit = flags.memoryLimit.resolve(cfg.MemoryLimit)
	if flags.addr != "" {
		cfg.Server.Address = flags.addr
		if err := config.CheckServer(cfg.Server); err != nil {
			return usageError("--addr: %v", err)
		}
	}
	if flags.grace.given {
		cfg.Server.ShutdownGrace = flags.grace.grace
	}
	capture, verbose := flags.capture, flags.verbose
	if verbose {
		cfg.Log.Level = "debug"
	}
	// Relative paths in the SQL are relative to the project folder.
	if err := os.Chdir(cfg.Dir); err != nil {
		return err
	}

	// Listen first: a taken port fails here, before anything starts.
	ln, err := net.Listen("tcp", cfg.Server.Address)
	if err != nil {
		return &ExitError{Code: 1, Err: listenError(cfg.Server.Address, err)}
	}
	defer ln.Close()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	opts := []server.Option{server.Listener(ln), server.NoSignals(), server.Version(version())}
	if capture {
		opts = append(opts, server.EngineOptions(engine.CaptureLineage()))
	}
	srv, err := server.FromConfig(cfg, opts...)
	if err != nil {
		printErrors(env, env.Stderr, splitErrors(err))
		return failed
	}
	printBanner(env, cfg, ln.Addr())

	// After the first signal, a second one stops the process at once.
	runDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			stop()
			fmt.Fprintln(env.Stderr, "stream serve: stopping; running updates finish their epoch and save it (press Ctrl-C again to quit at once)")
		case <-runDone:
		}
	}()
	runErr := srv.Run(ctx)
	close(runDone)
	if runErr != nil {
		printErrors(env, env.Stderr, splitErrors(runErr))
		return failed
	}
	fmt.Fprintln(env.Stderr, "stream serve: stopped")
	return nil
}

// listenError explains why serve cannot listen on addr.
func listenError(addr string, err error) error {
	if addrInUse(err) {
		return fmt.Errorf("cannot listen on %s: the port is already in use (by another stream serve or another program). "+
			"Stop that program, or choose a free port with --addr or server.address in stream.yaml", addr)
	}
	return fmt.Errorf("cannot listen on %s: %v", addr, err)
}

// wsaeaddrinuse is the Windows sockets error for an address in use.
// Windows returns it, not syscall.EADDRINUSE, when a port is taken.
const wsaeaddrinuse = 10048

// addrInUse reports whether err says that the address is already in use.
func addrInUse(err error) bool {
	if errors.Is(err, syscall.EADDRINUSE) {
		return true
	}
	var errno syscall.Errno
	return runtime.GOOS == "windows" && errors.As(err, &errno) && errno == wsaeaddrinuse
}

// printBanner prints what serve runs and where to look.
func printBanner(env *Env, cfg *config.Config, ln net.Addr) {
	base := "http://" + browseAddr(ln) + "/"
	names := make([]string, len(cfg.Pipelines))
	for i, p := range cfg.Pipelines {
		names[i] = p.Name + " (" + p.Trigger.String() + ")"
	}
	fmt.Fprintf(env.Stdout, "%s %s: %s\n", env.style(ansiBold, "stream serve"), cfg.Name, strings.Join(names, ", "))
	g := &grid{}
	if cfg.Server.Dashboard {
		g.add("dashboard", base)
	} else {
		g.add("api", base+"api/")
	}
	if cfg.Server.Metrics {
		g.add("metrics", base+"metrics")
	}
	switch {
	case cfg.Server.AuthToken != "" || len(cfg.Server.Tokens) > 0:
		g.add("auth", "bearer token required (Authorization: Bearer <token>)")
	case config.IsLoopback(hostOf(cfg.Server.Address)):
		g.add("auth", "none (this machine only)")
	default:
		g.add("auth", "none: anyone who can reach the port can control the pipelines")
	}
	if cfg.Target != "" {
		g.add("target", cfg.Target)
	}
	if cfg.SavedSettings == config.SavedSettingsRefuse {
		g.add("settings", "stream.yaml only: saving settings is refused (saved_settings: refuse)")
	}
	g.add("storage", cfg.Storage)
	g.add("checkpoints", cfg.Checkpoints)
	g.write(env.Stdout, env, "  ")
	fmt.Fprintln(env.Stdout, "Ctrl-C to stop.")
}

// browseAddr is the host:port to open in a browser: a server that listens
// on every interface is reached at 127.0.0.1.
func browseAddr(a net.Addr) string {
	ta, ok := a.(*net.TCPAddr)
	if !ok {
		return a.String()
	}
	host := ta.IP.String()
	if ta.IP == nil || ta.IP.IsUnspecified() {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, strconv.Itoa(ta.Port))
}

func hostOf(addr string) string {
	h, _, _ := net.SplitHostPort(addr)
	return h
}
