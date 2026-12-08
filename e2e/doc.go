// Package e2e holds end-to-end tests. They run the example pipelines (package
// examples/sales and the medallion example of package examples/pageviews)
// through the engine, on a local folder and on a fake S3 server, and compare
// every table with rows worked out by hand.
//
// Run them with:
//
//	go test -race ./e2e/...
package e2e
