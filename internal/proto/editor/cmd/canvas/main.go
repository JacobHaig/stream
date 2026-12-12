// Command canvas serves the three throwaway editor-canvas prototypes and
// collects the numbers they measure in a real browser.
//
//	go run ./internal/proto/editor/cmd/canvas
//	open http://127.0.0.1:8093/
//
// Port 8093 is used on purpose: 8080 is the owner's and 8081 is the
// dashboard's.
//
// The page at / is a launcher. /svg.html, /dom.html and /canvas.html each
// mount one renderer against the same graph model, the same interactions
// and the same benchmark driver, so the only difference between them is how
// a node is drawn. Adding ?bench=1 makes the page run every scenario and
// POST its results to /results, which this program prints and, with -json,
// writes to a file.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8093", "address to listen on")
	jsonPath := flag.String("json", "", "write every posted result set to this file")
	expect := flag.Int("expect", 0, "exit after this many result sets arrive (0: serve until stopped)")
	flag.Parse()

	collector := &results{jsonPath: *jsonPath, want: *expect, done: make(chan struct{})}

	mux := http.NewServeMux()
	// No caching: these files change between runs and a browser that holds
	// an old module silently measures the wrong code.
	files := http.FileServer(http.Dir("internal/proto/editor/web"))
	mux.Handle("GET /", http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Cache-Control", "no-store")
		files.ServeHTTP(writer, request)
	}))
	mux.HandleFunc("POST /results", collector.handle)

	server := &http.Server{Addr: *address, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	listening := make(chan error, 1)
	go func() { listening <- server.ListenAndServe() }()
	fmt.Printf("canvas prototypes: http://%s/\n", *address)

	if *expect > 0 {
		select {
		case <-collector.done:
		case err := <-listening:
			log.Fatal(err)
		}
		collector.write()
		return
	}
	log.Fatal(<-listening)
}

type results struct {
	jsonPath string
	want     int
	mutex    sync.Mutex
	sets     []json.RawMessage
	done     chan struct{}
	closed   bool
}

func (collector *results) handle(writer http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, 1<<20))
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	var pretty any
	if err := json.Unmarshal(body, &pretty); err != nil {
		http.Error(writer, err.Error(), http.StatusBadRequest)
		return
	}
	formatted, _ := json.MarshalIndent(pretty, "", "  ")
	fmt.Println(string(formatted))

	collector.mutex.Lock()
	collector.sets = append(collector.sets, json.RawMessage(body))
	enough := collector.want > 0 && len(collector.sets) >= collector.want && !collector.closed
	if enough {
		collector.closed = true
	}
	collector.mutex.Unlock()

	writer.WriteHeader(http.StatusNoContent)
	if enough {
		close(collector.done)
	}
}

func (collector *results) write() {
	if collector.jsonPath == "" {
		return
	}
	collector.mutex.Lock()
	defer collector.mutex.Unlock()
	data, err := json.MarshalIndent(collector.sets, "", "  ")
	if err != nil {
		log.Print(err)
		return
	}
	if err := os.WriteFile(collector.jsonPath, data, 0o644); err != nil {
		log.Print(err)
	}
}
