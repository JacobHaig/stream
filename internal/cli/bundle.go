package cli

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/uhstray-io/stream/internal/secrets"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
)

func init() {
	Register(&Command{
		Name:    "support-bundle",
		Summary: "collect the state of a running server into one archive, with secrets redacted, for a bug report",
		Usage:   "stream support-bundle [DIR|stream.yaml] [--server URL] [--output FILE] [flags]",
		Help: `The bundle is a zip (or a tar.gz) with:

  manifest.json                 what the bundle holds, what it left out and why
  server/info.json              the version, address and start time of the server
  server/compute.json           the process, its CPUs and memory, and the compute pools
  server/pipelines.json         every pipeline with its state and last update
  server/workloads.json         the updates that run, wait and ran lately
  metrics/prometheus.txt        a snapshot of /metrics
  metrics/series.json           the metric series of the last hour (--metrics-since)
  logs/events.json              the newest 2000 lines of the event log
  logs/<file>                   each --log file, such as the captured output of serve
  pipelines/<p>/pipeline.json   the pipeline's sources, config and graph
  pipelines/<p>/updates.json    its recent updates (--updates)
  pipelines/<p>/settings.json   its settings and where each comes from
  pipelines/<p>/tables/<t>.json each table's schema, versions, stats and plan
  lineage.json                  the column lineage of every table
  config/stream.yaml            with DIR: the effective config
  sql/<pipeline>/<file>.sql     with DIR: the SQL files of each pipeline

Secrets are redacted everywhere: the value of every key whose name says it
is a secret (token, secret, password, key, credential, connection string),
the user and password of a URL, signatures and keys in a URL query or a
connection string, bearer tokens, AWS key ids, the token the command used,
and the secrets of stream.yaml. Look at the bundle before you share it.

--no-sql leaves out the SQL files and the SQL and plan text that the API
returns. --no-graph leaves out the pipeline graphs and the lineage.

The server is --server, else $STREAM_SERVER, else http://127.0.0.1:8081;
the token is $STREAM_TOKEN or --token. When the server cannot be reached
and DIR is given, the bundle holds what the files give.

Exit status: 0 when the bundle is written, 1 on errors.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			options := &bundleOptions{}
			options.server.register(flags, "`URL` of the running stream serve (default $"+ServerEnv+", else "+defaultServer+")")
			options.target.register(flags)
			flags.StringVar(&options.output, "output", "", "write the bundle to `FILE` (default stream-support-<time>.zip in the current folder)")
			flags.StringVar(&options.format, "format", "", "zip or tar.gz (default: from the --output name, else zip)")
			flags.BoolVar(&options.noSQL, "no-sql", false, "leave out the SQL files and the SQL and plan text")
			flags.BoolVar(&options.noGraph, "no-graph", false, "leave out the pipeline graphs and the lineage")
			flags.IntVar(&options.updates, "updates", 50, "recent updates per pipeline (at most 500)")
			flags.DurationVar(&options.metricsSince, "metrics-since", time.Hour, "how far back the metric series go")
			flags.Var((*listFlag)(&options.logs), "log", "add the log `FILE`, redacted; may repeat")
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) > 1 {
					return usageError("want at most one folder or stream.yaml, got %d arguments", len(args))
				}
				if len(args) == 1 {
					options.project = args[0]
				}
				if options.updates < 1 || options.updates > 500 {
					return usageError("--updates must be between 1 and 500, got %d", options.updates)
				}
				format, err := bundleFormat(options.format, options.output)
				if err != nil {
					return usageError("%v", err)
				}
				options.format = format
				return supportBundle(ctx, env, options)
			}
		},
	})
}

type bundleOptions struct {
	server       serverOptions
	project      string
	output       string
	format       string
	noSQL        bool
	noGraph      bool
	updates      int
	metricsSince time.Duration
	logs         []string
	target       targetFlag
}

// bundleFormat picks zip or tar.gz from --format or the output name.
func bundleFormat(format, output string) (string, error) {
	switch strings.ToLower(format) {
	case "zip":
		return "zip", nil
	case "tar.gz", "tgz":
		return "tar.gz", nil
	case "":
	default:
		return "", fmt.Errorf("--format must be zip or tar.gz, got %q", format)
	}
	lower := strings.ToLower(output)
	if strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz") {
		return "tar.gz", nil
	}
	return "zip", nil
}

// bundleManifest is manifest.json.
type bundleManifest struct {
	CreatedAt     time.Time     `json:"created_at"`
	StreamVersion string        `json:"stream_version"`
	Server        string        `json:"server,omitempty"`
	ServerVersion string        `json:"server_version,omitempty"`
	Project       string        `json:"project,omitempty"`
	SQL           bool          `json:"sql"`
	Graph         bool          `json:"graph"`
	Files         []bundleEntry `json:"files"`
	// LeftOut says what the bundle does not hold, and why.
	LeftOut   []string `json:"left_out"`
	Redaction string   `json:"redaction"`
}

type bundleEntry struct {
	Path  string `json:"path"`
	About string `json:"about"`
	Bytes int    `json:"bytes"`
}

// bundle collects the files of a support bundle in memory, redacted.
type bundle struct {
	manifest bundleManifest
	files    map[string][]byte
	redact   *redactor
	drop     func(key string, value any) bool
}

func (collected *bundle) add(name, about string, data []byte) {
	collected.files[name] = data
	collected.manifest.Files = append(collected.manifest.Files, bundleEntry{Path: name, About: about, Bytes: len(data)})
}

// addJSON adds an answer of the API, redacted, without the members that
// --no-sql and --no-graph leave out.
func (collected *bundle) addJSON(name, about string, data []byte) {
	collected.add(name, about, collected.redact.json(data, collected.drop))
}

func (collected *bundle) leaveOut(what string, why error) {
	collected.manifest.LeftOut = append(collected.manifest.LeftOut, what+": "+collected.redact.text(why.Error()))
}

func supportBundle(ctx context.Context, env *Env, options *bundleOptions) error {
	now := time.Now().UTC()
	collected := &bundle{files: map[string][]byte{}, redact: &redactor{}, manifest: bundleManifest{
		CreatedAt: now, StreamVersion: version(), SQL: !options.noSQL, Graph: !options.noGraph, Files: []bundleEntry{}, LeftOut: []string{},
		Redaction: "values of secret keys, URL user info, credentials in URL queries and connection strings, bearer tokens, " +
			"AWS key ids, the token used, and the secrets of stream.yaml are replaced with " + redacted +
			"; the values of {{secret:name}} references with <secret:name>"}}
	collected.redact.addLiteral(options.server.token)
	collected.redact.addLiteral(os.Getenv(config.AuthTokenEnv))
	collected.drop = func(key string, value any) bool {
		_, isText := value.(string)
		switch {
		case options.noSQL && isText && slices.Contains([]string{"sql", "plan", "step_sql", "definition"}, key):
			return true
		case options.noGraph && slices.Contains([]string{"graph", "links"}, key):
			return true
		}
		return false
	}
	if options.noSQL {
		collected.manifest.LeftOut = append(collected.manifest.LeftOut, "SQL files, SQL and plan text: --no-sql")
	}
	if options.noGraph {
		collected.manifest.LeftOut = append(collected.manifest.LeftOut, "pipeline graphs and lineage: --no-graph")
	}

	// The files first: they hold the secrets to redact from the rest.
	if options.project != "" {
		absolute, err := filepath.Abs(options.project)
		if err != nil {
			return err
		}
		collected.manifest.Project = absolute
		collectProject(collected, absolute, options)
	}
	for _, logFile := range options.logs {
		data, err := readCapped(logFile, maxResponse)
		if err != nil {
			collected.leaveOut("log "+logFile, err)
			continue
		}
		collected.add("logs/"+filepath.Base(logFile), "a log file given with --log", collected.redact.lines(data))
	}

	client, err := options.server.client(defaultServer)
	if err != nil {
		return usageError("%v", err)
	}
	collected.manifest.Server = collected.redact.text(client.String())
	if err := collectServer(ctx, collected, client, options, now); err != nil {
		if options.project == "" && len(options.logs) == 0 {
			return err
		}
		collected.leaveOut("everything from the server", err)
		fmt.Fprintf(env.Stderr, "stream support-bundle: %v; the bundle holds the files only\n", err)
	}

	output := options.output
	if output == "" {
		extension := ".zip"
		if options.format == "tar.gz" {
			extension = ".tar.gz"
		}
		output = "stream-support-" + now.Format("20060102-150405") + extension
	}
	folder := "stream-support-" + now.Format("20060102-150405")
	if err := writeBundle(output, folder, options.format, collected); err != nil {
		return err
	}
	size := 0
	for _, data := range collected.files {
		size += len(data)
	}
	fmt.Fprintf(env.Stdout, "wrote %s: %s, %s before compression\n", output,
		plural(int64(len(collected.files)+1), "file", "files"), plural(int64(size), "byte", "bytes"))
	for _, reason := range collected.manifest.LeftOut {
		fmt.Fprintf(env.Stdout, "  left out  %s\n", reason)
	}
	fmt.Fprintln(env.Stdout, "Secrets are redacted; look at the bundle before you share it.")
	return nil
}

// collectProject adds the effective config and the SQL files of a
// project, and learns the config's secrets.
func collectProject(collected *bundle, project string, options *bundleOptions) {
	cfg, err := config.ForService(project, options.target.options()...)
	if err != nil {
		collected.leaveOut("config/stream.yaml", err)
		return
	}
	for _, secret := range []config.Secret{cfg.Server.AuthToken, cfg.S3.SecretAccessKey, cfg.S3.SessionToken} {
		collected.redact.addLiteral(string(secret))
	}
	collected.redact.addLiteral(cfg.S3.AccessKeyID)
	for _, named := range cfg.Server.Tokens {
		collected.redact.addLiteral(string(named.Token))
	}
	if vault, err := secrets.FromEnvironment(cfg.Secrets.File); err == nil {
		collected.redact.vault = vault
	} else {
		collected.leaveOut("the values of {{secret:name}}", err)
	}
	for _, pipeline := range cfg.Pipelines {
		for name, value := range pipeline.Parameters {
			if isSecretKey(name) {
				collected.redact.addLiteral(value)
			}
		}
	}
	collected.add("config/stream.yaml", "the effective config, every default filled in", collected.redact.lines(cfg.YAML()))
	if options.noSQL {
		return
	}
	for _, pipeline := range cfg.Pipelines {
		for _, file := range pipeline.Files {
			name, err := filepath.Rel(cfg.Dir, file)
			if err != nil || strings.HasPrefix(name, "..") {
				name = filepath.Base(file)
			}
			data, err := readCapped(file, maxResponse)
			if err != nil {
				collected.leaveOut("sql "+name, err)
				continue
			}
			collected.add(path.Join("sql", pipeline.Name, filepath.ToSlash(name)), "a SQL file of pipeline "+pipeline.Name,
				[]byte(collected.redact.text(string(data))))
		}
	}
}

// collectServer adds what the server's API says. It fails only when the
// server cannot be reached at all.
func collectServer(ctx context.Context, collected *bundle, client *apiClient, options *bundleOptions, now time.Time) error {
	info, err := client.request(ctx, http.MethodGet, "/api/info", nil, nil)
	if err != nil {
		return err
	}
	collected.addJSON("server/info.json", "GET /api/info: the server's version, address and start time", info)
	var about struct {
		Version string `json:"version"`
	}
	if json.Unmarshal(info, &about) == nil {
		collected.manifest.ServerVersion = about.Version
	}
	fetch := func(name, about, apiPath string, query url.Values) []byte {
		data, err := client.request(ctx, http.MethodGet, apiPath, query, nil)
		if err != nil {
			collected.leaveOut(name, err)
			return nil
		}
		collected.addJSON(name, about, data)
		return data
	}
	fetch("server/compute.json", "GET /api/compute: the process and the compute pools", "/api/compute", nil)
	pipelines := fetch("server/pipelines.json", "GET /api/pipelines: every pipeline", "/api/pipelines", nil)
	fetch("server/workloads.json", "GET /api/workloads: running, queued, waiting and recent updates", "/api/workloads", nil)
	fetch("logs/events.json", "GET /api/log: the newest lines of the event log", "/api/log", url.Values{"limit": {"2000"}})
	fetch("metrics/series.json", "GET /api/metrics: the metric series since "+now.Add(-options.metricsSince).Format(time.RFC3339),
		"/api/metrics", url.Values{"since": {strconv.FormatInt(now.Add(-options.metricsSince).UnixMilli(), 10)}})
	if prometheus, err := client.request(ctx, http.MethodGet, "/metrics", nil, nil); err != nil {
		collected.leaveOut("metrics/prometheus.txt", err)
	} else {
		collected.add("metrics/prometheus.txt", "GET /metrics: a snapshot in the Prometheus text format", collected.redact.lines(prometheus))
	}
	if !options.noGraph {
		fetch("lineage.json", "GET /api/lineage: the column lineage of every table", "/api/lineage", nil)
	}

	var list struct {
		Pipelines []struct {
			Name string `json:"name"`
		} `json:"pipelines"`
	}
	if pipelines == nil || json.Unmarshal(pipelines, &list) != nil {
		return nil
	}
	for _, pipeline := range list.Pipelines {
		folder := "pipelines/" + safeName(pipeline.Name)
		detail := fetch(folder+"/pipeline.json", "GET /api/pipelines/"+pipeline.Name+": sources, config and graph",
			pipelinePath(pipeline.Name), nil)
		fetch(folder+"/updates.json", "the recent updates of "+pipeline.Name, pipelinePath(pipeline.Name, "updates"),
			url.Values{"limit": {strconv.Itoa(options.updates)}})
		fetch(folder+"/settings.json", "the settings of "+pipeline.Name+" and where each comes from",
			pipelinePath(pipeline.Name, "settings"), nil)
		var graph struct {
			Graph struct {
				Nodes []struct {
					Name     string `json:"name"`
					Kind     string `json:"kind"`
					Pipeline string `json:"pipeline"`
				} `json:"nodes"`
			} `json:"graph"`
		}
		if detail == nil || json.Unmarshal(detail, &graph) != nil {
			continue
		}
		for _, node := range graph.Graph.Nodes {
			if node.Kind == "source" || node.Kind == "external" || node.Pipeline != "" && node.Pipeline != pipeline.Name {
				continue
			}
			fetch(folder+"/tables/"+safeName(node.Name)+".json", "the table "+node.Name+": schema, versions, stats and plan",
				"/api/tables/"+url.PathEscape(pipeline.Name)+"/"+url.PathEscape(node.Name), nil)
		}
	}
	return nil
}

// safeName makes a pipeline or table name safe as one part of a path in
// the archive.
func safeName(name string) string {
	safe := strings.Map(func(char rune) rune {
		if char == '/' || char == '\\' || char < ' ' {
			return '_'
		}
		return char
	}, name)
	if safe == "" || safe == "." || safe == ".." {
		return "_"
	}
	return safe
}

// readCapped reads at most limit bytes of a file.
func readCapped(name string, limit int64) ([]byte, error) {
	file, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(io.LimitReader(file, limit))
}

// writeBundle writes the archive next to its final name and renames it
// into place, readable by its owner only.
func writeBundle(output, folder, format string, collected *bundle) (err error) {
	manifest, err := json.MarshalIndent(collected.manifest, "", "  ")
	if err != nil {
		return err
	}
	names := slices.Sorted(func(yield func(string) bool) {
		for name := range collected.files {
			if !yield(name) {
				return
			}
		}
	})
	temporary, err := os.CreateTemp(filepath.Dir(output), "."+filepath.Base(output)+".*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			temporary.Close()
			os.Remove(temporary.Name())
		}
	}()
	if err := temporary.Chmod(0o600); err != nil {
		return err
	}
	modified := collected.manifest.CreatedAt
	entries := append([]string{"manifest.json"}, names...)
	content := func(name string) []byte {
		if name == "manifest.json" {
			return append(manifest, '\n')
		}
		return collected.files[name]
	}
	switch format {
	case "tar.gz":
		compressed := gzip.NewWriter(temporary)
		archive := tar.NewWriter(compressed)
		for _, name := range entries {
			data := content(name)
			header := &tar.Header{Name: folder + "/" + name, Mode: 0o600, Size: int64(len(data)), ModTime: modified, Typeflag: tar.TypeReg}
			if err := archive.WriteHeader(header); err != nil {
				return err
			}
			if _, err := archive.Write(data); err != nil {
				return err
			}
		}
		if err := errors.Join(archive.Close(), compressed.Close()); err != nil {
			return err
		}
	default:
		archive := zip.NewWriter(temporary)
		for _, name := range entries {
			header := &zip.FileHeader{Name: folder + "/" + name, Method: zip.Deflate, Modified: modified}
			header.SetMode(0o600)
			writer, err := archive.CreateHeader(header)
			if err != nil {
				return err
			}
			if _, err := writer.Write(content(name)); err != nil {
				return err
			}
		}
		if err := archive.Close(); err != nil {
			return err
		}
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(temporary.Name(), output)
}
