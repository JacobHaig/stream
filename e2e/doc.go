// Package e2e holds end-to-end tests: they run the example pipelines of
// package examples/sales through the engine, on a local folder and on a fake
// S3 server, and compare every table with results worked out by hand.
//
// Run them with:
//
//	go test -race ./e2e/...
package e2e
