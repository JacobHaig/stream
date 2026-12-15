package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// ageTables rewrites every log entry of every table under storageURL
// without its protocol, which is how a build from before the protocol
// left them: tables this build must refuse rather than read.
func ageTables(t *testing.T, storageURL string) {
	t.Helper()
	ctx := t.Context()
	bucket, err := storage.Open(ctx, storageURL)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(info.Key, "_log/") && strings.HasSuffix(info.Key, ".json") {
			keys = append(keys, info.Key)
		}
	}
	if len(keys) == 0 {
		t.Fatalf("no table log under %s", storageURL)
	}
	for _, key := range keys {
		file, err := bucket.Open(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(file)
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
		var entry map[string]any
		if err := json.Unmarshal(data, &entry); err != nil {
			t.Fatal(err)
		}
		delete(entry, "minReaderVersion")
		delete(entry, "minWriterVersion")
		if data, err = json.Marshal(entry); err != nil {
			t.Fatal(err)
		}
		if err := bucket.Put(ctx, key, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
}

// A pipeline whose tables an older build wrote fails its run with an
// error that asks for a full refresh, and the full refresh it asks for
// rebuilds the tables from the sources.
func TestTablesInAnOlderFormatNeedAFullRefresh(t *testing.T) {
	storageURL, ckpt := memURL("sales"), memURL("ckpt")
	inputs := newSalesInputs()
	customers := customerBatch()
	inputs.customers.Insert(customers...)
	orders := orderBatch(0, 20)
	inputs.orders.Insert(orders...)
	run := func(opts ...PipelineOption) error {
		engine := New(testOpts(ckpt)...)
		if err := engine.Add(salesPipeline(storageURL, inputs, nil), Triggered(), opts...); err != nil {
			t.Fatal(err)
		}
		return engine.Run(t.Context())
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	ageTables(t, storageURL)

	more := orderBatch(20, 20)
	orders = append(orders, more...)
	inputs.orders.Insert(more...)
	err := run()
	if !errors.Is(err, table.ErrOldFormat) {
		t.Fatalf("a run over tables in an older format gave %v; want table.ErrOldFormat", err)
	}
	if !strings.Contains(err.Error(), "full refresh") {
		t.Fatalf("the error %q does not ask for a full refresh", err)
	}

	if err := run(FullRefresh()); err != nil {
		t.Fatalf("the full refresh the error asks for failed: %v", err)
	}
	checkSales(t, storageURL, orders, customers)
}
