package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
)

func init() {
	Register(&Command{
		Name:    "mcp",
		Summary: "serve the HTTP API of a running server as MCP tools over stdio, for AI agents",
		Usage:   "stream mcp [--server URL] [--allow-writes]",
		Help: `stream mcp speaks the Model Context Protocol (JSON-RPC 2.0, one message
per line) on stdin and stdout. An agent starts it as a subprocess; each
tool calls the HTTP API of a running 'stream serve' and returns its JSON.

Tools that read
  server_info        the server's version, address and start time
  list_pipelines     every pipeline with its state and last update
  get_pipeline       one pipeline: sources, graph and config
  recent_updates     the recent updates of a pipeline, newest first
  get_update         one update with its flows and events
  table_info         a table's schema, versions, stats and plan
  event_log          the newest lines of the event log
  get_settings       a pipeline's settings and where each comes from
  dry_run_settings   what a settings change would do to each table; saves nothing.
                     Give it the version get_settings showed: a dry run of
                     settings that changed since is reported as stale

Tools that change things, listed only with --allow-writes
  run_pipeline       queue an update now
  pause_pipeline     start no new updates; a running one finishes
  resume_pipeline    resume a paused pipeline

The tools also follow the role of the token (GET /api/info): a viewer
gets no tool that changes things, and dry_run_settings needs the editor
role, because the server takes it as a settings change. A tool the role
does not allow is not listed, and a call to it says which role it needs.

The server is --server, else $STREAM_SERVER, else http://127.0.0.1:8081;
the token is $STREAM_TOKEN or --token. Log lines go to stderr.

A client config, such as Claude Code's .mcp.json:

  {"mcpServers": {"stream": {"command": "stream", "args": ["mcp"],
    "env": {"STREAM_SERVER": "http://127.0.0.1:8081"}}}}

Exit status: 0 when stdin ends, 1 on errors.`,
		Flags: func(flags *flag.FlagSet) func(context.Context, *Env, []string) error {
			var server serverOptions
			server.register(flags, "`URL` of the running stream serve (default $"+ServerEnv+", else "+defaultServer+")")
			allowWrites := flags.Bool("allow-writes", false, "offer the tools that run, pause and resume pipelines")
			return func(ctx context.Context, env *Env, args []string) error {
				if len(args) > 0 {
					return usageError("takes no arguments, got %d", len(args))
				}
				client, err := server.client(defaultServer)
				if err != nil {
					return usageError("%v", err)
				}
				fmt.Fprintf(env.Stderr, "stream mcp: serving the API of %s over stdio (writes %s)\n", client, onOff(*allowWrites))
				return serveMCP(ctx, os.Stdin, env.Stdout, &mcpServer{client: client, allowWrites: *allowWrites})
			}
		},
	})
}

func onOff(enabled bool) string {
	if enabled {
		return "on"
	}
	return "off"
}

// mcpVersions are the MCP protocol versions this server speaks, newest
// first.
var mcpVersions = []string{"2025-06-18", "2025-03-26", "2024-11-05"}

// JSON-RPC 2.0 error codes.
const (
	rpcParseError     = -32700
	rpcInvalidRequest = -32600
	rpcMethodNotFound = -32601
	rpcInvalidParams  = -32602
)

type rpcRequest struct {
	JSONRPC    string          `json:"jsonrpc"`
	Identifier json.RawMessage `json:"id,omitempty"`
	Method     string          `json:"method"`
	Params     json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC    string          `json:"jsonrpc"`
	Identifier json.RawMessage `json:"id"`
	Result     any             `json:"result,omitempty"`
	Error      *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// mcpServer answers MCP requests with the HTTP API of a running server.
type mcpServer struct {
	client      *apiClient
	allowWrites bool
	// caller is who the token is on the server, read from GET /api/info;
	// the zero value until it is read. serveMCP handles one message at a
	// time, so it needs no lock.
	caller observe.Caller
}

// whoAmI reads the caller from the server. A server that does not answer
// leaves it unknown: the tools are then offered, and the server refuses
// what the token may not do.
func (server *mcpServer) whoAmI(ctx context.Context) {
	var info observe.ServerInfo
	if err := server.client.getJSON(ctx, "/api/info", nil, &info); err == nil {
		server.caller = info.Caller
	}
}

// refusal says why the caller may not use a tool, or "" when it may (or
// its role is not known).
func (server *mcpServer) refusal(tool *mcpTool) string {
	if tool.write && !server.allowWrites {
		return tool.name + " changes the running service, and this MCP server was started without --allow-writes"
	}
	role, err := config.ParseRole(server.caller.Role)
	if err != nil || role.Allows(tool.needs()) {
		return ""
	}
	return fmt.Sprintf("%s needs the %s role; the token %q has the %s role (ask an admin of the server for a token with the %s role)",
		tool.name, tool.needs(), server.caller.Name, role, tool.needs())
}

// serveMCP reads one JSON-RPC message per line from input and writes one
// answer per request to output, until input ends.
func serveMCP(ctx context.Context, input io.Reader, output io.Writer, server *mcpServer) error {
	reader := bufio.NewReaderSize(input, 1<<16)
	var writeLock sync.Mutex
	send := func(response rpcResponse) error {
		response.JSONRPC = "2.0"
		if response.Identifier == nil {
			response.Identifier = json.RawMessage("null")
		}
		data, err := json.Marshal(response)
		if err != nil {
			return err
		}
		writeLock.Lock()
		defer writeLock.Unlock()
		_, err = output.Write(append(data, '\n'))
		return err
	}
	for {
		line, readErr := reader.ReadBytes('\n')
		if text := strings.TrimSpace(string(line)); text != "" {
			if response, answer := server.handle(ctx, []byte(text)); answer {
				if err := send(response); err != nil {
					return err
				}
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// handle answers one message. It returns false for a notification, which
// gets no answer.
func (server *mcpServer) handle(ctx context.Context, message []byte) (rpcResponse, bool) {
	if strings.HasPrefix(string(message), "[") {
		return rpcResponse{Error: &rpcError{Code: rpcInvalidRequest, Message: "batches are not supported: send one message per line"}}, true
	}
	var request rpcRequest
	if err := json.Unmarshal(message, &request); err != nil {
		return rpcResponse{Error: &rpcError{Code: rpcParseError, Message: "not JSON: " + err.Error()}}, true
	}
	notification := len(request.Identifier) == 0 || string(request.Identifier) == "null"
	if request.JSONRPC != "2.0" || request.Method == "" {
		if notification {
			return rpcResponse{}, false
		}
		return rpcResponse{Identifier: request.Identifier, Error: &rpcError{Code: rpcInvalidRequest, Message: `want "jsonrpc": "2.0" and a method`}}, true
	}
	if notification {
		// notifications/initialized, notifications/cancelled and the like
		// need no answer.
		return rpcResponse{}, false
	}
	response := rpcResponse{Identifier: request.Identifier}
	switch request.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(request.Params, &params)
		agreed := mcpVersions[0]
		if slices.Contains(mcpVersions, params.ProtocolVersion) {
			agreed = params.ProtocolVersion
		}
		server.whoAmI(ctx)
		response.Result = map[string]any{
			"protocolVersion": agreed,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "stream", "title": "stream pipelines", "version": version()},
			"instructions": "These tools read the state of the stream pipelines of the server at " + server.client.String() +
				" through its HTTP API, and return its JSON. Start with list_pipelines. " + server.writeNote(),
		}
	case "ping":
		response.Result = map[string]any{}
	case "tools/list":
		server.whoAmI(ctx)
		var tools []map[string]any
		for index := range mcpTools {
			if server.refusal(&mcpTools[index]) != "" {
				continue
			}
			tools = append(tools, mcpTools[index].describe())
		}
		response.Result = map[string]any{"tools": tools}
	case "tools/call":
		var params struct {
			Name      string                     `json:"name"`
			Arguments map[string]json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(request.Params, &params); err != nil || params.Name == "" {
			response.Error = &rpcError{Code: rpcInvalidParams, Message: "tools/call needs a tool name and arguments"}
			break
		}
		tool := findTool(params.Name)
		if tool == nil {
			response.Error = &rpcError{Code: rpcInvalidParams, Message: "unknown tool " + strconv.Quote(params.Name)}
			break
		}
		response.Result = server.call(ctx, tool, params.Arguments)
	default:
		response.Error = &rpcError{Code: rpcMethodNotFound, Message: "method not found: " + request.Method}
	}
	return response, true
}

func (server *mcpServer) writeNote() string {
	note := "The tools only read; the server was started without --allow-writes."
	if server.allowWrites {
		note = "run_pipeline, pause_pipeline and resume_pipeline change the running service."
	}
	if server.caller.Role != "" {
		note += fmt.Sprintf(" The token %q has the %s role on the server", server.caller.Name, server.caller.Role)
		if len(server.caller.Pipelines) > 0 {
			note += " for the pipelines " + strings.Join(server.caller.Pipelines, ", ") + " (a viewer on the others)"
		}
		note += "; the tools it does not allow are not listed."
	}
	return note
}

// call runs a tool and returns its result: the API's JSON as text, or the
// error with isError set, so the agent sees what went wrong.
func (server *mcpServer) call(ctx context.Context, tool *mcpTool, arguments map[string]json.RawMessage) map[string]any {
	failure := func(err error) map[string]any {
		return map[string]any{"content": []map[string]any{{"type": "text", "text": err.Error()}}, "isError": true}
	}
	if server.caller.Role == "" {
		server.whoAmI(ctx)
	}
	if why := server.refusal(tool); why != "" {
		return failure(errors.New(why))
	}
	data, err := tool.run(ctx, server.client, toolArguments(arguments))
	if err != nil {
		return failure(err)
	}
	return map[string]any{"content": []map[string]any{{"type": "text", "text": string(data)}}, "isError": false}
}

// toolArguments are the arguments of one tools/call.
type toolArguments map[string]json.RawMessage

// text returns a string argument; a required one that is missing or
// empty is an error.
func (arguments toolArguments) text(name string, required bool) (string, error) {
	raw, found := arguments[name]
	if !found || string(raw) == "null" {
		if required {
			return "", fmt.Errorf("the argument %q is required", name)
		}
		return "", nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("the argument %q must be a string", name)
	}
	if required && strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("the argument %q must not be empty", name)
	}
	return value, nil
}

// identifier returns a required id given as a string or as a whole
// number, such as an update id ("18" or 18).
func (arguments toolArguments) identifier(name string) (string, error) {
	if value, err := arguments.text(name, true); err == nil {
		return value, nil
	}
	var number uint64
	if err := json.Unmarshal(arguments[name], &number); err != nil {
		return "", fmt.Errorf("the argument %q must be a string of digits, such as \"18\"", name)
	}
	return strconv.FormatUint(number, 10), nil
}

// whole returns an optional whole-number argument, or 0.
func (arguments toolArguments) whole(name string) (int, error) {
	raw, found := arguments[name]
	if !found || string(raw) == "null" {
		return 0, nil
	}
	var value int
	if err := json.Unmarshal(raw, &value); err != nil || value < 0 {
		return 0, fmt.Errorf("the argument %q must be a whole number, 0 or more", name)
	}
	return value, nil
}

// mcpTool is one tool: its description for tools/list, and how it calls
// the API.
type mcpTool struct {
	name        string
	title       string
	description string
	// properties are the JSON Schema properties of the arguments, and
	// required the names that must be given.
	properties map[string]any
	required   []string
	write      bool
	// role is the role the tool needs on the server, when it needs more
	// than a write tool (operator) or a read tool (viewer).
	role config.Role
	run  func(ctx context.Context, client *apiClient, arguments toolArguments) ([]byte, error)
}

// needs is the role the tool needs on the server.
func (tool *mcpTool) needs() config.Role {
	switch {
	case tool.role != "":
		return tool.role
	case tool.write:
		return config.RoleOperator
	}
	return config.RoleViewer
}

func (tool *mcpTool) describe() map[string]any {
	properties := tool.properties
	if properties == nil {
		properties = map[string]any{}
	}
	schema := map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
	if len(tool.required) > 0 {
		schema["required"] = tool.required
	}
	return map[string]any{
		"name": tool.name, "title": tool.title, "description": tool.description, "inputSchema": schema,
		"annotations": map[string]any{"title": tool.title, "readOnlyHint": !tool.write, "destructiveHint": false,
			"idempotentHint": !tool.write, "openWorldHint": false},
	}
}

func findTool(name string) *mcpTool {
	for index := range mcpTools {
		if mcpTools[index].name == name {
			return &mcpTools[index]
		}
	}
	return nil
}

// Schemas of the arguments the tools share.
var (
	pipelineArgument = map[string]any{"type": "string", "description": "the name of the pipeline, as list_pipelines gives it"}
	changesArgument  = map[string]any{"type": "object", "description": "the settings to change, as the body of PUT " +
		"/api/pipelines/{p}/settings writes them: trigger ({kind, every, settle, cron, timezone}), compute, parallelism, " +
		"refresh_policy, schema_evolution, on_violation, lineage_capture, ingestion ({mode, skip_mode, chunk_retries, " +
		"schema_policy, memory_bound}), parameters ({name: value}), timeout, retries, priority and run_as (the identity the " +
		"pipeline runs as; a change of it needs the admin role). They go on top of the saved settings."}
	versionArgument = map[string]any{"type": "string", "description": "the settings version (the version field of get_settings) " +
		"that the changes are for; when the settings changed since, the dry run is reported as stale"}
)

// toolGet returns a tool body that GETs a path built from the arguments.
func toolGet(build func(arguments toolArguments) (string, url.Values, error)) func(context.Context, *apiClient, toolArguments) ([]byte, error) {
	return func(ctx context.Context, client *apiClient, arguments toolArguments) ([]byte, error) {
		path, query, err := build(arguments)
		if err != nil {
			return nil, err
		}
		return client.request(ctx, http.MethodGet, path, query, nil)
	}
}

// toolControl returns a tool body that POSTs a control action of a pipeline.
func toolControl(action string) func(context.Context, *apiClient, toolArguments) ([]byte, error) {
	return func(ctx context.Context, client *apiClient, arguments toolArguments) ([]byte, error) {
		pipeline, err := arguments.text("pipeline", true)
		if err != nil {
			return nil, err
		}
		return client.request(ctx, http.MethodPost, pipelinePath(pipeline, action), nil, nil)
	}
}

var mcpTools = []mcpTool{
	{name: "server_info", title: "Server info", description: "The server's name, version, address, start time and checkpoint location.",
		run: toolGet(func(toolArguments) (string, url.Values, error) { return "/api/info", nil, nil })},
	{name: "list_pipelines", title: "List pipelines",
		description: "Every pipeline with its state (idle, running, waiting, paused, failed), trigger, last and current update, and the links between pipelines.",
		run:         toolGet(func(toolArguments) (string, url.Values, error) { return "/api/pipelines", nil, nil })},
	{name: "get_pipeline", title: "Get a pipeline", description: "One pipeline: its sources with their backlog, its graph of tables, and its config.",
		properties: map[string]any{"pipeline": pipelineArgument}, required: []string{"pipeline"},
		run: toolGet(func(arguments toolArguments) (string, url.Values, error) {
			pipeline, err := arguments.text("pipeline", true)
			return pipelinePath(pipeline), nil, err
		})},
	{name: "recent_updates", title: "Recent updates", description: "The recent updates of a pipeline, newest first, with their cause, state, duration, rows and errors.",
		properties: map[string]any{"pipeline": pipelineArgument,
			"limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 500, "description": "how many updates (default 20)"}},
		required: []string{"pipeline"},
		run: toolGet(func(arguments toolArguments) (string, url.Values, error) {
			pipeline, err := arguments.text("pipeline", true)
			if err != nil {
				return "", nil, err
			}
			limit, err := arguments.whole("limit")
			if limit == 0 {
				limit = 20
			}
			return pipelinePath(pipeline, "updates"), url.Values{"limit": {strconv.Itoa(limit)}}, err
		})},
	{name: "get_update", title: "Get an update", description: "One update of a pipeline with its flows, timings and events: what each table did and why it failed.",
		properties: map[string]any{"pipeline": pipelineArgument,
			"update_id": map[string]any{"type": "string", "description": "the update id, a string of digits such as \"18\""}},
		required: []string{"pipeline", "update_id"},
		run: toolGet(func(arguments toolArguments) (string, url.Values, error) {
			pipeline, err := arguments.text("pipeline", true)
			if err != nil {
				return "", nil, err
			}
			update, err := arguments.identifier("update_id")
			return pipelinePath(pipeline, "updates", url.PathEscape(update)), nil, err
		})},
	{name: "table_info", title: "Table info", description: "A table's schema and its history, versions, stats, compiled plan, SQL and the decisions of recent updates.",
		properties: map[string]any{"pipeline": pipelineArgument,
			"table": map[string]any{"type": "string", "description": "the table name, as get_pipeline's graph gives it"}},
		required: []string{"pipeline", "table"},
		run: toolGet(func(arguments toolArguments) (string, url.Values, error) {
			pipeline, err := arguments.text("pipeline", true)
			if err != nil {
				return "", nil, err
			}
			table, err := arguments.text("table", true)
			return "/api/tables/" + url.PathEscape(pipeline) + "/" + url.PathEscape(table), nil, err
		})},
	{name: "event_log", title: "Event log", description: "The newest lines of the event log, oldest first, optionally for one pipeline, update or level.",
		properties: map[string]any{
			"pipeline":  map[string]any{"type": "string", "description": "only this pipeline"},
			"level":     map[string]any{"type": "string", "enum": []string{"info", "warn", "error"}, "description": "only this level"},
			"update_id": map[string]any{"type": "string", "description": "only this update (with pipeline)"},
			"limit":     map[string]any{"type": "integer", "minimum": 1, "maximum": 2000, "description": "how many lines (default 200)"}},
		run: toolGet(func(arguments toolArguments) (string, url.Values, error) {
			query := url.Values{}
			for _, name := range []string{"pipeline", "level"} {
				value, err := arguments.text(name, false)
				if err != nil {
					return "", nil, err
				}
				if value != "" {
					query.Set(name, value)
				}
			}
			update, err := arguments.text("update_id", false)
			if err != nil {
				return "", nil, err
			}
			if update != "" {
				query.Set("update", update)
			}
			limit, err := arguments.whole("limit")
			if limit > 0 {
				query.Set("limit", strconv.Itoa(limit))
			}
			return "/api/log", query, err
		})},
	{name: "get_settings", title: "Get settings",
		description: "A pipeline's settings: what stream.yaml gives, what is saved, what is in effect and where each comes from, its parameters and the compute pools.",
		properties:  map[string]any{"pipeline": pipelineArgument}, required: []string{"pipeline"},
		run: toolGet(func(arguments toolArguments) (string, url.Values, error) {
			pipeline, err := arguments.text("pipeline", true)
			return pipelinePath(pipeline, "settings"), nil, err
		})},
	{name: "dry_run_settings", title: "Dry-run a settings change", role: config.RoleEditor,
		description: "What a change of a pipeline's saved settings would do, without saving it: whether the definition, trigger or compute changes, and each table's decision (recompute, new_data_only, breaking and so on). breaking means the change would need a full refresh. " +
			"Give the version that get_settings showed: when the settings changed since, the tool says the dry run is stale instead of answering for settings you did not read. The answer's version is the one the dry run planned against.",
		properties: map[string]any{"pipeline": pipelineArgument, "changes": changesArgument, "version": versionArgument},
		required:   []string{"pipeline", "changes"},
		run: func(ctx context.Context, client *apiClient, arguments toolArguments) ([]byte, error) {
			pipeline, err := arguments.text("pipeline", true)
			if err != nil {
				return nil, err
			}
			raw, found := arguments["changes"]
			if !found {
				return nil, errors.New(`the argument "changes" is required`)
			}
			var changes config.Overrides
			if err := strictJSON(raw, &changes); err != nil {
				return nil, fmt.Errorf("the argument \"changes\": %w", err)
			}
			read, err := arguments.text("version", false)
			if err != nil {
				return nil, err
			}
			path := pipelinePath(pipeline, "settings")
			var current struct {
				Saved   config.Overrides `json:"saved"`
				Version string           `json:"version"`
			}
			if err := client.getJSON(ctx, path, nil, &current); err != nil {
				return nil, err
			}
			if read != "" && read != current.Version {
				return nil, staleSettings(pipeline, read, current.Version)
			}
			body, err := json.Marshal(current.Saved.On(changes))
			if err != nil {
				return nil, err
			}
			// The changes go on top of the saved layer this tool read, so
			// the server must plan against that layer: If-Match makes a
			// change between the read and the dry run a 412, as for the
			// HTTP API.
			answer, err := client.requestWith(ctx, http.MethodPut, path, url.Values{"dry_run": {"true"}}, body,
				map[string]string{"If-Match": strconv.Quote(current.Version)})
			var failure *apiError
			if errors.As(err, &failure) && failure.Status == http.StatusPreconditionFailed {
				var now struct {
					Version string `json:"version"`
				}
				_ = json.Unmarshal(failure.Body, &now)
				return nil, staleSettings(pipeline, current.Version, now.Version)
			}
			if errors.As(err, &failure) && failure.Status == http.StatusConflict && json.Valid(failure.Body) {
				// A refused change still says what each table would do.
				return withVersion(failure.Body, current.Version), nil
			}
			if err != nil {
				return nil, err
			}
			return withVersion(answer, current.Version), nil
		}},
	{name: "run_pipeline", title: "Run a pipeline", write: true,
		description: "Queue an update of a pipeline now (cause manual). Returns the control result with the update id once it has opened.",
		properties:  map[string]any{"pipeline": pipelineArgument}, required: []string{"pipeline"}, run: toolControl("run")},
	{name: "pause_pipeline", title: "Pause a pipeline", write: true,
		description: "Pause a pipeline: no new updates start; a running one finishes.",
		properties:  map[string]any{"pipeline": pipelineArgument}, required: []string{"pipeline"}, run: toolControl("pause")},
	{name: "resume_pipeline", title: "Resume a pipeline", write: true, description: "Resume a paused pipeline.",
		properties: map[string]any{"pipeline": pipelineArgument}, required: []string{"pipeline"}, run: toolControl("resume")},
}

// staleSettings is the error of a dry run planned for settings that
// changed since the caller read them.
func staleSettings(pipeline, read, now string) error {
	return fmt.Errorf("stale: the settings of %s changed since version %s (now %s); read them again with get_settings, then dry-run the change on the new version",
		pipeline, read, now)
}

// withVersion adds the settings version a dry run planned against to its
// answer, as "version", when the answer is a JSON object.
func withVersion(answer []byte, version string) []byte {
	var fields map[string]json.RawMessage
	if json.Unmarshal(answer, &fields) != nil || fields == nil {
		return answer
	}
	encoded, err := json.Marshal(version)
	if err != nil {
		return answer
	}
	fields["version"] = encoded
	out, err := json.Marshal(fields)
	if err != nil {
		return answer
	}
	return out
}

// strictJSON decodes data into out and refuses members out does not have.
func strictJSON(data []byte, out any) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	return decoder.Decode(out)
}
