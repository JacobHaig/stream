package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/observe"
)

// mcpAnswer is one JSON-RPC answer as a client reads it.
type mcpAnswer struct {
	JSONRPC    string          `json:"jsonrpc"`
	Identifier json.RawMessage `json:"id"`
	Result     json.RawMessage `json:"result"`
	Error      *rpcError       `json:"error"`
}

// toolResult is the result of tools/call.
type toolResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	IsError bool `json:"isError"`
}

// mcpSession drives serveMCP over pipes, one request at a time, as an
// agent does.
type mcpSession struct {
	requests  *io.PipeWriter
	responses *bufio.Reader
	done      chan error
	nextID    int
}

func startMCP(t *testing.T, client *apiClient, allowWrites bool) *mcpSession {
	t.Helper()
	inputReader, inputWriter := io.Pipe()
	outputReader, outputWriter := io.Pipe()
	session := &mcpSession{requests: inputWriter, responses: bufio.NewReader(outputReader), done: make(chan error, 1)}
	go func() {
		err := serveMCP(context.Background(), inputReader, outputWriter, &mcpServer{client: client, allowWrites: allowWrites})
		outputWriter.Close()
		session.done <- err
	}()
	t.Cleanup(func() {
		inputWriter.Close()
		if err := <-session.done; err != nil {
			t.Errorf("serveMCP: %v", err)
		}
	})
	return session
}

func (session *mcpSession) send(t *testing.T, message string) mcpAnswer {
	t.Helper()
	if _, err := io.WriteString(session.requests, message+"\n"); err != nil {
		t.Fatal(err)
	}
	line, err := session.responses.ReadBytes('\n')
	if err != nil {
		t.Fatalf("no answer to %s: %v", message, err)
	}
	var answer mcpAnswer
	if err := json.Unmarshal(line, &answer); err != nil || answer.JSONRPC != "2.0" {
		t.Fatalf("the answer to %s is not JSON-RPC 2.0: %s", message, line)
	}
	return answer
}

func (session *mcpSession) request(t *testing.T, method string, params any) mcpAnswer {
	t.Helper()
	session.nextID++
	data, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": session.nextID, "method": method, "params": params})
	if err != nil {
		t.Fatal(err)
	}
	answer := session.send(t, string(data))
	if string(answer.Identifier) != itoa(int64(session.nextID)) {
		t.Fatalf("%s: the answer has id %s, want %d", method, answer.Identifier, session.nextID)
	}
	return answer
}

// callTool calls a tool and returns its text and whether it is an error.
func (session *mcpSession) callTool(t *testing.T, name string, arguments map[string]any) (string, bool) {
	t.Helper()
	answer := session.request(t, "tools/call", map[string]any{"name": name, "arguments": arguments})
	if answer.Error != nil {
		t.Fatalf("tools/call %s: %d %s", name, answer.Error.Code, answer.Error.Message)
	}
	var result toolResult
	if err := json.Unmarshal(answer.Result, &result); err != nil || len(result.Content) != 1 || result.Content[0].Type != "text" {
		t.Fatalf("tools/call %s: %s", name, answer.Result)
	}
	return result.Content[0].Text, result.IsError
}

// mcpServe runs `stream serve` on a free port of 127.0.0.1 until the test
// ends, and returns its URL once the pipeline has completed an update.
func mcpServe(t *testing.T, dir, pipeline string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stdout, stderr := &syncBuffer{}, &syncBuffer{}
	code := make(chan int, 1)
	exited := false
	go func() { code <- Main(ctx, []string{"serve", dir, "--addr", "127.0.0.1:0"}, stdout, stderr) }()
	t.Cleanup(func() {
		cancel()
		if exited {
			return
		}
		select {
		case <-code:
		case <-time.After(30 * time.Second):
			t.Errorf("serve did not stop\n%s", stderr)
		}
	})
	address := regexp.MustCompile(`dashboard\s+(http://127\.0\.0\.1:\d+)/`)
	var base string
	waitUntil(t, pipeline+" completes an update", 20*time.Second, func() bool {
		select {
		case exit := <-code:
			exited = true
			t.Fatalf("serve exited with %d\n%s\n%s", exit, stdout, stderr)
		default:
		}
		found := address.FindStringSubmatch(stdout.String())
		if found == nil {
			return false
		}
		base = found[1]
		pipelineState := mcpPipeline(t, base, pipeline)
		return pipelineState != nil && pipelineState.LastUpdate != nil && pipelineState.LastUpdate.State == "completed"
	})
	return base
}

// mcpPipeline reads a pipeline from the server, or nil.
func mcpPipeline(t *testing.T, base, pipeline string) *observe.PipelineDetail {
	t.Helper()
	response, err := http.Get(base + "/api/pipelines/" + pipeline)
	if err != nil {
		return nil
	}
	defer response.Body.Close()
	var detail observe.PipelineDetail
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&detail) != nil {
		return nil
	}
	return &detail
}

const mcpSQL = "CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('landing/', format => 'json') WHERE amount > {{min_amount}};\n"

// An agent's session against a real server: the handshake, the list of
// tools, and each read tool. The write tools are not offered and refuse
// to run without --allow-writes.
func TestMCPReadTools(t *testing.T) {
	t.Setenv(ServerEnv, "")
	t.Setenv(config.AuthTokenEnv, "")
	dir := settingsProject(t, "pipelines:\n  - { name: shop, sql: shop, trigger: { every: 50ms }, parameters: { min_amount: { type: int, default: 10 } } }\n",
		map[string]string{"shop": mcpSQL})
	land(t, dir, "1.json", `{"id":1,"amount":5}`, `{"id":2,"amount":50}`)
	base := mcpServe(t, dir, "shop")
	client, err := newAPIClient(base, "")
	if err != nil {
		t.Fatal(err)
	}
	session := startMCP(t, client, false)

	answer := session.request(t, "initialize", map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{},
		"clientInfo": map[string]any{"name": "test", "version": "1"}})
	var initialized struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools map[string]any `json:"tools"`
		} `json:"capabilities"`
		ServerInfo struct {
			Name string `json:"name"`
		} `json:"serverInfo"`
		Instructions string `json:"instructions"`
	}
	if err := json.Unmarshal(answer.Result, &initialized); err != nil || initialized.ProtocolVersion != "2025-03-26" ||
		initialized.Capabilities.Tools == nil || initialized.ServerInfo.Name != "stream" || !strings.Contains(initialized.Instructions, base) {
		t.Fatalf("initialize: %s", answer.Result)
	}
	// A notification gets no answer: the next answer is the ping's.
	if _, err := io.WriteString(session.requests, `{"jsonrpc":"2.0","method":"notifications/initialized"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	if answer := session.request(t, "ping", nil); answer.Error != nil || string(answer.Result) != "{}" {
		t.Errorf("ping: %s %v", answer.Result, answer.Error)
	}

	answer = session.request(t, "tools/list", map[string]any{})
	var list struct {
		Tools []struct {
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"inputSchema"`
			Annotations struct {
				ReadOnlyHint bool `json:"readOnlyHint"`
			} `json:"annotations"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(answer.Result, &list); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range list.Tools {
		names = append(names, tool.Name)
		if tool.Description == "" || tool.InputSchema["type"] != "object" || !tool.Annotations.ReadOnlyHint {
			t.Errorf("tool %s: %+v", tool.Name, tool)
		}
	}
	if want := "server_info list_pipelines get_pipeline recent_updates get_update table_info event_log get_settings dry_run_settings"; strings.Join(names, " ") != want {
		t.Errorf("tools without --allow-writes: %v, want %s", names, want)
	}

	text, failed := session.callTool(t, "list_pipelines", nil)
	if failed || !strings.Contains(text, `"name":"shop"`) {
		t.Errorf("list_pipelines: %s", text)
	}
	if text, failed := session.callTool(t, "server_info", map[string]any{}); failed || !strings.Contains(text, `"version"`) {
		t.Errorf("server_info: %s", text)
	}
	if text, failed := session.callTool(t, "get_pipeline", map[string]any{"pipeline": "shop"}); failed || !strings.Contains(text, `"graph"`) {
		t.Errorf("get_pipeline: %s", text)
	}
	text, failed = session.callTool(t, "recent_updates", map[string]any{"pipeline": "shop", "limit": 5})
	var updates observe.UpdateList
	if err := json.Unmarshal([]byte(text), &updates); failed || err != nil || len(updates.Updates) == 0 {
		t.Fatalf("recent_updates: %s", text)
	}
	if text, failed := session.callTool(t, "get_update", map[string]any{"pipeline": "shop", "update_id": updates.Updates[0].ID}); failed ||
		!strings.Contains(text, `"flows"`) {
		t.Errorf("get_update: %s", text)
	}
	if text, failed := session.callTool(t, "table_info", map[string]any{"pipeline": "shop", "table": "orders"}); failed ||
		!strings.Contains(text, `"schema"`) || !strings.Contains(text, "amount") {
		t.Errorf("table_info: %s", text)
	}
	if text, failed := session.callTool(t, "event_log", map[string]any{"pipeline": "shop", "limit": 10}); failed || !strings.Contains(text, `"events"`) {
		t.Errorf("event_log: %s", text)
	}
	if text, failed := session.callTool(t, "get_settings", map[string]any{"pipeline": "shop"}); failed || !strings.Contains(text, `"min_amount"`) {
		t.Errorf("get_settings: %s", text)
	}
	text, failed = session.callTool(t, "dry_run_settings", map[string]any{"pipeline": "shop", "changes": map[string]any{"parameters": map[string]string{"min_amount": "100"}}})
	if failed || !strings.Contains(text, `"dry_run":true`) || !strings.Contains(text, `"decision":"recompute"`) {
		t.Errorf("dry_run_settings: %s", text)
	}
	if detail := mcpPipeline(t, base, "shop"); detail == nil || detail.Config == nil {
		t.Fatal("the pipeline is gone")
	}
	mcpStaleDryRun(t, session, base)

	// Errors are tool results the agent can read, not protocol errors.
	if text, failed := session.callTool(t, "get_pipeline", map[string]any{"pipeline": "nope"}); !failed || !strings.Contains(text, "404") {
		t.Errorf("get_pipeline of an unknown pipeline: %v %s", failed, text)
	}
	if text, failed := session.callTool(t, "get_pipeline", map[string]any{}); !failed || !strings.Contains(text, `"pipeline" is required`) {
		t.Errorf("get_pipeline without a pipeline: %v %s", failed, text)
	}
	if text, failed := session.callTool(t, "dry_run_settings", map[string]any{"pipeline": "shop", "changes": map[string]any{"colour": "red"}}); !failed ||
		!strings.Contains(text, "colour") {
		t.Errorf("dry_run_settings with an unknown field: %v %s", failed, text)
	}
	if text, failed := session.callTool(t, "pause_pipeline", map[string]any{"pipeline": "shop"}); !failed || !strings.Contains(text, "--allow-writes") {
		t.Errorf("pause_pipeline without --allow-writes: %v %s", failed, text)
	}
	if detail := mcpPipeline(t, base, "shop"); detail == nil || detail.Paused {
		t.Error("the pipeline was paused without --allow-writes")
	}
	if answer := session.request(t, "tools/call", map[string]any{"name": "drop_tables"}); answer.Error == nil || answer.Error.Code != rpcInvalidParams {
		t.Errorf("an unknown tool: %+v", answer)
	}
	if answer := session.request(t, "resources/list", nil); answer.Error == nil || answer.Error.Code != rpcMethodNotFound {
		t.Errorf("an unknown method: %+v", answer)
	}
	if answer := session.send(t, "{not json"); answer.Error == nil || answer.Error.Code != rpcParseError || string(answer.Identifier) != "null" {
		t.Errorf("a line that is not JSON: %+v", answer)
	}
}

// With --allow-writes, the write tools are offered and act on the server.
func TestMCPWriteTools(t *testing.T) {
	t.Setenv(ServerEnv, "")
	t.Setenv(config.AuthTokenEnv, "")
	dir := settingsProject(t, "pipelines:\n  - { name: shop, sql: shop, trigger: { every: 1h }, parameters: { min_amount: { type: int, default: 10 } } }\n",
		map[string]string{"shop": mcpSQL})
	land(t, dir, "1.json", `{"id":1,"amount":50}`)
	base := mcpServe(t, dir, "shop")
	client, err := newAPIClient(base, "")
	if err != nil {
		t.Fatal(err)
	}
	session := startMCP(t, client, true)
	answer := session.request(t, "tools/list", nil)
	for _, name := range []string{"run_pipeline", "pause_pipeline", "resume_pipeline"} {
		if !strings.Contains(string(answer.Result), `"name":"`+name+`"`) {
			t.Errorf("tools/list with --allow-writes has no %s", name)
		}
	}
	if text, failed := session.callTool(t, "pause_pipeline", map[string]any{"pipeline": "shop"}); failed {
		t.Fatalf("pause_pipeline: %s", text)
	}
	waitUntil(t, "shop is paused", 10*time.Second, func() bool {
		detail := mcpPipeline(t, base, "shop")
		return detail != nil && detail.Paused
	})
	if text, failed := session.callTool(t, "resume_pipeline", map[string]any{"pipeline": "shop"}); failed {
		t.Fatalf("resume_pipeline: %s", text)
	}
	waitUntil(t, "shop is resumed", 10*time.Second, func() bool {
		detail := mcpPipeline(t, base, "shop")
		return detail != nil && !detail.Paused
	})
	before := mcpPipeline(t, base, "shop").LastUpdate.ID
	if text, failed := session.callTool(t, "run_pipeline", map[string]any{"pipeline": "shop"}); failed {
		t.Fatalf("run_pipeline: %s", text)
	}
	waitUntil(t, "a manual update of shop", 10*time.Second, func() bool {
		detail := mcpPipeline(t, base, "shop")
		return detail != nil && detail.LastUpdate != nil && detail.LastUpdate.ID != before && detail.LastUpdate.Cause == "manual"
	})
}

// A whole session written to stdin at once gets one answer per request,
// in order, and none for a notification; the command ends with stdin.
func TestMCPScriptedSession(t *testing.T) {
	client, err := newAPIClient("127.0.0.1:1", "")
	if err != nil {
		t.Fatal(err)
	}
	script := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":"two","method":"tools/list"}`,
		``,
		`[{"jsonrpc":"2.0","id":3,"method":"ping"}]`,
		`{"jsonrpc":"1.0","id":4,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"list_pipelines","arguments":{}}}`,
	}, "\n")
	var output strings.Builder
	if err := serveMCP(t.Context(), strings.NewReader(script), &output, &mcpServer{client: client}); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("want 5 answers, got %d:\n%s", len(lines), output.String())
	}
	var answers []mcpAnswer
	for _, line := range lines {
		var answer mcpAnswer
		if err := json.Unmarshal([]byte(line), &answer); err != nil {
			t.Fatal(err)
		}
		answers = append(answers, answer)
	}
	if string(answers[0].Identifier) != "1" || !strings.Contains(string(answers[0].Result), `"protocolVersion":"`+mcpVersions[0]+`"`) {
		t.Errorf("initialize with an unknown version: %s", lines[0])
	}
	if string(answers[1].Identifier) != `"two"` || strings.Contains(string(answers[1].Result), "run_pipeline") {
		t.Errorf("tools/list: %s", lines[1])
	}
	if answers[2].Error == nil || answers[2].Error.Code != rpcInvalidRequest || answers[3].Error == nil || answers[3].Error.Code != rpcInvalidRequest {
		t.Errorf("a batch and a wrong version: %s\n%s", lines[2], lines[3])
	}
	var result toolResult
	if err := json.Unmarshal(answers[4].Result, &result); err != nil || !result.IsError || !strings.Contains(result.Content[0].Text, "reach the server") {
		t.Errorf("a tool with the server down: %s", lines[4])
	}
}

// The tools follow the token's role: a viewer gets no tool that changes
// things even with --allow-writes, an operator gets the control tools but
// not dry_run_settings, and a refused call names the role it needs. A 403
// of the server says which role to ask for.
func TestMCPToolsFollowTheRole(t *testing.T) {
	role := "viewer"
	api := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/api/info":
			json.NewEncoder(writer).Encode(observe.ServerInfo{Name: "shop", Caller: observe.Caller{Name: "vera", Role: role}})
		case "/api/pipelines/shop/pause":
			writer.WriteHeader(http.StatusForbidden)
			io.WriteString(writer, `{"error":"POST /api/pipelines/shop/pause needs the operator role on pipeline shop; the token \"vera\" has the viewer role","role":"viewer","needs_role":"operator"}`)
		default:
			writer.WriteHeader(http.StatusNotFound)
			io.WriteString(writer, `{"error":"not here"}`)
		}
	}))
	defer api.Close()
	client, err := newAPIClient(api.URL, "viewer-token")
	if err != nil {
		t.Fatal(err)
	}
	session := startMCP(t, client, true)
	listed := func() string { return string(session.request(t, "tools/list", nil).Result) }
	tools := listed()
	for _, name := range []string{"run_pipeline", "pause_pipeline", "resume_pipeline", "dry_run_settings"} {
		if strings.Contains(tools, `"name":"`+name+`"`) {
			t.Errorf("a viewer is offered %s", name)
		}
	}
	if !strings.Contains(tools, `"name":"get_settings"`) {
		t.Errorf("a viewer is not offered get_settings: %s", tools)
	}
	text, failed := session.callTool(t, "pause_pipeline", map[string]any{"pipeline": "shop"})
	if !failed || !strings.Contains(text, `pause_pipeline needs the operator role; the token "vera" has the viewer role`) {
		t.Errorf("pause_pipeline as a viewer: %v %s", failed, text)
	}

	role = "operator"
	tools = listed()
	if !strings.Contains(tools, `"name":"pause_pipeline"`) || strings.Contains(tools, `"name":"dry_run_settings"`) {
		t.Errorf("an operator's tools: %s", tools)
	}

	// The server's own refusal names the role to ask for.
	_, err = client.request(t.Context(), http.MethodPost, pipelinePath("shop", "pause"), nil, nil)
	if err == nil || !strings.Contains(err.Error(), "needs the operator role") || !strings.Contains(err.Error(), "ask an admin of the server for a token with the operator role") {
		t.Errorf("a 403 for a role: %v", err)
	}
}

// mcpStaleDryRun checks that dry_run_settings takes the settings version
// that get_settings showed, answers with the version it planned against,
// and reports a dry run of a version that is no longer current as stale,
// as the HTTP API answers 412 to an If-Match that does not match.
func mcpStaleDryRun(t *testing.T, session *mcpSession, base string) {
	t.Helper()
	text, failed := session.callTool(t, "get_settings", map[string]any{"pipeline": "shop"})
	var read struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal([]byte(text), &read); failed || err != nil || read.Version == "" {
		t.Fatalf("get_settings: %s", text)
	}
	changes := map[string]any{"parameters": map[string]string{"min_amount": "100"}}
	text, failed = session.callTool(t, "dry_run_settings", map[string]any{"pipeline": "shop", "changes": changes, "version": read.Version})
	if failed || !strings.Contains(text, `"dry_run":true`) || !strings.Contains(text, `"version":"`+read.Version+`"`) {
		t.Fatalf("dry_run_settings on the current version: %s", text)
	}
	// Someone else saves a change: the version moves on.
	body := strings.NewReader(`{"trigger": {"kind": "every", "every": "1s"}}`)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, base+"/api/pipelines/shop/settings", body)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("If-Match", strconv.Quote(read.Version))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("save a change: %d", response.StatusCode)
	}
	text, failed = session.callTool(t, "dry_run_settings", map[string]any{"pipeline": "shop", "changes": changes, "version": read.Version})
	if !failed || !strings.Contains(text, "stale") || !strings.Contains(text, read.Version) {
		t.Errorf("dry_run_settings on a stale version: %v %s", failed, text)
	}
	// Without a version, it plans against the version it reads, and says
	// which.
	text, failed = session.callTool(t, "dry_run_settings", map[string]any{"pipeline": "shop", "changes": changes})
	if failed || strings.Contains(text, `"version":"`+read.Version+`"`) || !strings.Contains(text, `"version":"`) {
		t.Errorf("dry_run_settings without a version: %v %s", failed, text)
	}
}
