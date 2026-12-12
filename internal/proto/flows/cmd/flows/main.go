// Command flows serves the throwaway workspace wireframes that walk the
// user journeys in plans/development/2026-12-11-workspace-user-flows.md.
//
//	go run ./internal/proto/flows/cmd/flows
//	open http://127.0.0.1:8095/
//
// Port 8095 is used on purpose: 8080 is the owner's, 8081 is the
// dashboard's and 8093 is the editor-canvas prototypes'.
//
// The page at / is a launcher listing the eight journeys. Each journey is a
// screen of /workspace.html?screen=<id>, which renders one scenario from
// web/scenarios.js through the one renderer in web/workspace.js. The
// screens are wireframes: they are clickable enough to walk a journey and
// they hold no real data.
package main

import (
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"
)

func main() {
	address := flag.String("addr", "127.0.0.1:8095", "address to listen on")
	root := flag.String("web", "internal/proto/flows/web", "folder of files to serve")
	flag.Parse()

	if _, err := os.Stat(*root); err != nil {
		log.Fatalf("flows: cannot serve %s: %v (run this from the repo root)", *root, err)
	}

	// No caching: these files change between runs and a browser that holds
	// an old module silently shows the wrong screen.
	files := http.FileServer(http.Dir(*root))
	mux := http.NewServeMux()
	mux.Handle("GET /", http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Cache-Control", "no-store")
		files.ServeHTTP(writer, request)
	}))

	server := &http.Server{Addr: *address, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	listening := make(chan error, 1)
	go func() { listening <- server.ListenAndServe() }()

	log.Printf("flows: wireframes on http://%s/", *address)

	interrupted := make(chan os.Signal, 1)
	signal.Notify(interrupted, os.Interrupt)
	select {
	case err := <-listening:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("flows: %v", err)
		}
	case <-interrupted:
		log.Print("flows: stopping")
		if err := server.Close(); err != nil {
			log.Printf("flows: close: %v", err)
		}
	}
}
