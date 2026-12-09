// Package e2e holds end-to-end tests. They run the test scenarios (the
// three shop pipelines of internal/scenario/sales and the medallion of
// internal/scenario/pageviews) through the engine, on a local folder and on
// a fake S3 server, and compare every table with rows worked out by hand.
//
// Run them with:
//
//	go test -race ./e2e/...
package e2e
