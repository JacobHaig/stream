package cdp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Browser is a Chromium started by this process, with one page open.
type Browser struct {
	command *exec.Cmd
	socket  *webSocket

	mutex    sync.Mutex
	nextID   int
	pending  map[int]chan json.RawMessage
	failures chan error
	closed   bool
	// complaints are the page's own errors: anything the page threw and
	// anything it logged at error level. A walkthrough that ignores
	// these photographs a broken page and calls it a success.
	complaints []string
}

// Options say how to start the browser.
type Options struct {
	// Binary is the browser to run. Empty means the first of Edge or
	// Chrome that is installed.
	Binary string
	// Profile is the user data folder. It must be the browser's own:
	// a run that shares a profile with another lands in one process, and
	// closing one closes both.
	Profile string
	// Port is the DevTools port on the loopback address.
	Port int
	// Width and Height are the window size.
	Width, Height int
	// Headful shows the window. The default is headless.
	Headful bool
}

// Start launches a browser and attaches to its first page.
func Start(ctx context.Context, options Options) (*Browser, error) {
	binary := options.Binary
	if binary == "" {
		found, err := findBrowser()
		if err != nil {
			return nil, err
		}
		binary = found
	}
	if options.Width == 0 {
		options.Width, options.Height = 1600, 1000
	}
	if err := os.MkdirAll(options.Profile, 0o755); err != nil {
		return nil, err
	}
	args := []string{
		fmt.Sprintf("--remote-debugging-port=%d", options.Port),
		"--user-data-dir=" + options.Profile,
		fmt.Sprintf("--window-size=%d,%d", options.Width, options.Height),
		"--no-first-run", "--no-default-browser-check", "--disable-extensions",
		"--disable-background-networking", "--disable-sync", "--disable-features=Translate,MediaRouter",
		"--hide-scrollbars", "--force-device-scale-factor=1",
		"about:blank",
	}
	if !options.Headful {
		args = append([]string{"--headless=new", "--disable-gpu"}, args...)
	}
	command := exec.Command(binary, args...)
	command.Stdout, command.Stderr = nil, nil
	if err := command.Start(); err != nil {
		return nil, err
	}
	browser := &Browser{command: command, pending: map[int]chan json.RawMessage{}, failures: make(chan error, 1)}
	target, err := waitForPage(ctx, options.Port)
	if err != nil {
		browser.Close()
		return nil, err
	}
	socket, err := dialWebSocket(target, 10*time.Second)
	if err != nil {
		browser.Close()
		return nil, err
	}
	browser.socket = socket
	go browser.read()
	for _, domain := range []string{"Page.enable", "Runtime.enable", "DOM.enable", "Log.enable"} {
		if _, err := browser.Call(domain, nil); err != nil {
			browser.Close()
			return nil, err
		}
	}
	return browser, nil
}

// findBrowser returns the first installed Edge or Chrome.
func findBrowser() (string, error) {
	var candidates []string
	switch runtime.GOOS {
	case "windows":
		for _, root := range []string{os.Getenv("ProgramFiles(x86)"), os.Getenv("ProgramFiles"), os.Getenv("LOCALAPPDATA")} {
			if root == "" {
				continue
			}
			candidates = append(candidates,
				filepath.Join(root, "Microsoft", "Edge", "Application", "msedge.exe"),
				filepath.Join(root, "Google", "Chrome", "Application", "chrome.exe"))
		}
	case "darwin":
		candidates = []string{
			"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
			"/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
		}
	default:
		for _, name := range []string{"google-chrome", "chromium", "chromium-browser", "microsoft-edge"} {
			if path, err := exec.LookPath(name); err == nil {
				return path, nil
			}
		}
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate, nil
		}
	}
	return "", errors.New("cdp: no Edge or Chrome found; pass -browser")
}

// waitForPage polls the DevTools HTTP endpoint until a page target is
// there, and returns its WebSocket address.
func waitForPage(ctx context.Context, port int) (string, error) {
	deadline := time.Now().Add(30 * time.Second)
	address := fmt.Sprintf("http://127.0.0.1:%d/json/list", port)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		response, err := http.Get(address)
		if err == nil {
			var targets []struct {
				Type string `json:"type"`
				URL  string `json:"url"`
				Sock string `json:"webSocketDebuggerUrl"`
			}
			decodeErr := json.NewDecoder(response.Body).Decode(&targets)
			response.Body.Close()
			if decodeErr == nil {
				for _, target := range targets {
					if target.Type == "page" && target.Sock != "" && !strings.HasPrefix(target.URL, "edge://") &&
						!strings.HasPrefix(target.URL, "chrome://") {
						return target.Sock, nil
					}
				}
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	return "", errors.New("cdp: the browser never opened a page")
}

type reply struct {
	ReplyID int             `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Message string `json:"message"`
	} `json:"error"`
	Method string `json:"method"`
}

func (browser *Browser) read() {
	for {
		raw, err := browser.socket.readMessage()
		if err != nil {
			browser.mutex.Lock()
			closed := browser.closed
			for _, channel := range browser.pending {
				close(channel)
			}
			browser.pending = map[int]chan json.RawMessage{}
			browser.mutex.Unlock()
			if !closed {
				select {
				case browser.failures <- err:
				default:
				}
			}
			return
		}
		var message reply
		if json.Unmarshal(raw, &message) != nil {
			continue
		}
		if message.ReplyID == 0 {
			browser.note(message.Method, raw)
			continue
		}
		browser.mutex.Lock()
		channel := browser.pending[message.ReplyID]
		delete(browser.pending, message.ReplyID)
		browser.mutex.Unlock()
		if channel == nil {
			continue
		}
		if message.Error != nil {
			channel <- json.RawMessage(`{"__error":` + quote(message.Error.Message) + `}`)
		} else {
			channel <- message.Result
		}
		close(channel)
	}
}

// note records the page's own errors, and drops every other event.
func (browser *Browser) note(method string, raw []byte) {
	var complaint string
	switch method {
	case "Runtime.exceptionThrown":
		var event struct {
			Params struct {
				Details struct {
					Text      string `json:"text"`
					Exception *struct {
						Description string `json:"description"`
					} `json:"exception"`
				} `json:"exceptionDetails"`
			} `json:"params"`
		}
		if json.Unmarshal(raw, &event) != nil {
			return
		}
		complaint = event.Params.Details.Text
		if event.Params.Details.Exception != nil && event.Params.Details.Exception.Description != "" {
			complaint = event.Params.Details.Exception.Description
		}
	case "Log.entryAdded":
		var event struct {
			Params struct {
				Entry struct {
					Level string `json:"level"`
					Text  string `json:"text"`
					URL   string `json:"url"`
				} `json:"entry"`
			} `json:"params"`
		}
		if json.Unmarshal(raw, &event) != nil || event.Params.Entry.Level != "error" {
			return
		}
		complaint = event.Params.Entry.Text
		if event.Params.Entry.URL != "" {
			complaint += " (" + event.Params.Entry.URL + ")"
		}
	default:
		return
	}
	if complaint == "" {
		return
	}
	browser.mutex.Lock()
	browser.complaints = append(browser.complaints, firstLine(complaint))
	browser.mutex.Unlock()
}

// Complaints returns what the page has thrown or logged as an error, and
// forgets it.
func (browser *Browser) Complaints() []string {
	browser.mutex.Lock()
	defer browser.mutex.Unlock()
	taken := browser.complaints
	browser.complaints = nil
	return taken
}

func quote(text string) string {
	encoded, _ := json.Marshal(text)
	return string(encoded)
}

// Call sends one command and waits for its answer.
func (browser *Browser) Call(method string, params map[string]any) (json.RawMessage, error) {
	browser.mutex.Lock()
	browser.nextID++
	requestID := browser.nextID
	channel := make(chan json.RawMessage, 1)
	browser.pending[requestID] = channel
	browser.mutex.Unlock()

	body := map[string]any{"id": requestID, "method": method}
	if params != nil {
		body["params"] = params
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	if err := browser.socket.writeText(encoded); err != nil {
		return nil, err
	}
	select {
	case result, open := <-channel:
		if !open {
			return nil, fmt.Errorf("cdp: the browser closed while %s was in flight", method)
		}
		var failed struct {
			Error string `json:"__error"`
		}
		if json.Unmarshal(result, &failed) == nil && failed.Error != "" {
			return nil, fmt.Errorf("cdp: %s: %s", method, failed.Error)
		}
		return result, nil
	case <-time.After(60 * time.Second):
		return nil, fmt.Errorf("cdp: %s did not answer", method)
	}
}

// Close shuts the browser down. Only the process this package started is
// killed, and only by its own handle.
func (browser *Browser) Close() {
	browser.mutex.Lock()
	browser.closed = true
	browser.mutex.Unlock()
	if browser.socket != nil {
		_, _ = browser.Call("Browser.close", nil)
		_ = browser.socket.close()
	}
	if browser.command != nil && browser.command.Process != nil {
		done := make(chan struct{})
		go func() { _, _ = browser.command.Process.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = browser.command.Process.Kill()
			<-done
		}
	}
}

// ---- the page ----

// Navigate opens a URL and waits for the document to be ready.
func (browser *Browser) Navigate(address string) error {
	if _, err := browser.Call("Page.navigate", map[string]any{"url": address}); err != nil {
		return err
	}
	return browser.WaitFor("document.readyState === 'complete'", 30*time.Second)
}

// Reload loads the page again from scratch. Navigating to the address
// the page is already on does nothing when only the fragment differs, so
// a walkthrough that wants to prove a page reads its state back from the
// server has to ask for this.
func (browser *Browser) Reload() error {
	if _, err := browser.Call("Page.reload", map[string]any{"ignoreCache": true}); err != nil {
		return err
	}
	return browser.WaitFor("document.readyState === 'complete'", 30*time.Second)
}

// Eval runs an expression in the page and decodes its value into out.
// The expression may be a promise: it is awaited.
func (browser *Browser) Eval(expression string, out any) error {
	result, err := browser.Call("Runtime.evaluate", map[string]any{
		"expression": expression, "returnByValue": true, "awaitPromise": true,
	})
	if err != nil {
		return err
	}
	var wrapper struct {
		Result struct {
			Value json.RawMessage `json:"value"`
		} `json:"result"`
		Exception *struct {
			Text string `json:"text"`
		} `json:"exceptionDetails"`
	}
	if err := json.Unmarshal(result, &wrapper); err != nil {
		return err
	}
	if wrapper.Exception != nil {
		return fmt.Errorf("cdp: the page raised %s while running %s", wrapper.Exception.Text, firstLine(expression))
	}
	if out == nil || len(wrapper.Result.Value) == 0 {
		return nil
	}
	return json.Unmarshal(wrapper.Result.Value, out)
}

func firstLine(text string) string {
	if cut := strings.IndexByte(text, '\n'); cut >= 0 {
		return text[:cut] + "…"
	}
	return text
}

// WaitFor polls an expression until it is true.
func (browser *Browser) WaitFor(expression string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		var truth bool
		if err := browser.Eval("!!("+expression+")", &truth); err != nil {
			last = err
		} else if truth {
			return nil
		}
		time.Sleep(60 * time.Millisecond)
	}
	if last != nil {
		return fmt.Errorf("cdp: waiting for %s: %w", firstLine(expression), last)
	}
	return fmt.Errorf("cdp: %s never became true", firstLine(expression))
}

// Center returns the middle of the first element matching a selector, in
// page coordinates.
func (browser *Browser) Center(selector string) (float64, float64, error) {
	var box struct {
		Left, Top, Width, Height float64
		Found                    bool
	}
	expression := fmt.Sprintf(`(() => {
      const el = document.querySelector(%s);
      if (!el) return {found: false};
      const r = el.getBoundingClientRect();
      return {left: r.x, top: r.y, width: r.width, height: r.height, found: true};
    })()`, quote(selector))
	if err := browser.Eval(expression, &box); err != nil {
		return 0, 0, err
	}
	if !box.Found {
		return 0, 0, fmt.Errorf("cdp: nothing matches %s", selector)
	}
	return box.Left + box.Width/2, box.Top + box.Height/2, nil
}

// MouseDown, MouseMove, MouseUp and Click drive the pointer.
func (browser *Browser) mouse(kind string, left, top float64, buttons int, button string) error {
	_, err := browser.Call("Input.dispatchMouseEvent", map[string]any{
		"type": kind, "x": left, "y": top, "button": button, "buttons": buttons, "clickCount": 1,
	})
	return err
}

func (browser *Browser) Click(left, top float64) error {
	if err := browser.mouse("mouseMoved", left, top, 0, "none"); err != nil {
		return err
	}
	if err := browser.mouse("mousePressed", left, top, 1, "left"); err != nil {
		return err
	}
	return browser.mouse("mouseReleased", left, top, 0, "left")
}

// ClickOn clicks the middle of an element.
func (browser *Browser) ClickOn(selector string) error {
	left, top, err := browser.Center(selector)
	if err != nil {
		return err
	}
	return browser.Click(left, top)
}

// Drag presses at one point, moves in steps, and releases at another. The
// steps matter: a canvas that only sees a press and a release never sees
// the drag.
func (browser *Browser) Drag(fromX, fromY, toX, toY float64, steps int) error {
	if steps < 2 {
		steps = 8
	}
	if err := browser.mouse("mouseMoved", fromX, fromY, 0, "none"); err != nil {
		return err
	}
	if err := browser.mouse("mousePressed", fromX, fromY, 1, "left"); err != nil {
		return err
	}
	for step := 1; step <= steps; step++ {
		share := float64(step) / float64(steps)
		if err := browser.mouse("mouseMoved", fromX+(toX-fromX)*share, fromY+(toY-fromY)*share, 1, "left"); err != nil {
			return err
		}
		time.Sleep(12 * time.Millisecond)
	}
	return browser.mouse("mouseReleased", toX, toY, 0, "left")
}

// DragFromTo drags between the middles of two elements.
func (browser *Browser) DragFromTo(fromSelector, toSelector string) error {
	fromX, fromY, err := browser.Center(fromSelector)
	if err != nil {
		return err
	}
	toX, toY, err := browser.Center(toSelector)
	if err != nil {
		return err
	}
	return browser.Drag(fromX, fromY, toX, toY, 10)
}

// Type sends text as a person types it, one character at a time, so that
// a field that reacts to each keystroke reacts to each one.
func (browser *Browser) Type(text string) error {
	for _, letter := range text {
		if _, err := browser.Call("Input.dispatchKeyEvent", map[string]any{
			"type": "keyDown", "text": string(letter), "key": string(letter),
		}); err != nil {
			return err
		}
		if _, err := browser.Call("Input.dispatchKeyEvent", map[string]any{
			"type": "keyUp", "key": string(letter),
		}); err != nil {
			return err
		}
		time.Sleep(12 * time.Millisecond)
	}
	return nil
}

var keyCodes = map[string]int{
	"Enter": 13, "Tab": 9, "Escape": 27, "Backspace": 8, "Delete": 46,
	"ArrowDown": 40, "ArrowUp": 38, "ArrowLeft": 37, "ArrowRight": 39,
	"z": 90, "y": 89, "a": 65,
}

// Key sends one key, with optional modifiers (1 alt, 2 control, 4 meta,
// 8 shift).
func (browser *Browser) Key(key string, modifiers int) error {
	params := map[string]any{
		"type": "keyDown", "key": key, "modifiers": modifiers,
		"windowsVirtualKeyCode": keyCodes[key], "nativeVirtualKeyCode": keyCodes[key],
	}
	if key == "Enter" {
		params["text"] = "\r"
	}
	if _, err := browser.Call("Input.dispatchKeyEvent", params); err != nil {
		return err
	}
	_, err := browser.Call("Input.dispatchKeyEvent", map[string]any{
		"type": "keyUp", "key": key, "modifiers": modifiers,
		"windowsVirtualKeyCode": keyCodes[key], "nativeVirtualKeyCode": keyCodes[key],
	})
	return err
}

// Screenshot writes a PNG of the page.
func (browser *Browser) Screenshot(path string) error {
	result, err := browser.Call("Page.captureScreenshot", map[string]any{"format": "png"})
	if err != nil {
		return err
	}
	var shot struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal(result, &shot); err != nil {
		return err
	}
	pixels, err := base64.StdEncoding.DecodeString(shot.Data)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, pixels, 0o644)
}

// Failure returns the error that closed the connection, if one did.
func (browser *Browser) Failure() error {
	select {
	case err := <-browser.failures:
		return err
	default:
		return nil
	}
}
