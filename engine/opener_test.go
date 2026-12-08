package engine

import (
	"context"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/storage/s3/s3test"
	"github.com/uhstray-io/stream/table"
)

// TestOpeners runs two pipelines in one engine, each on its own S3 server
// with its own credentials (stream.Opener), and the checkpoints on a third
// (WithOpener). The URLs are plain s3:// URLs with the same bucket name:
// only the openers tell the servers apart.
func TestOpeners(t *testing.T) {
	srv := map[string]*s3test.Server{}
	for i, name := range []string{"a", "b", "ckpt"} {
		srv[name] = s3test.NewServer(t, s3test.WithCredentials(s3.Credentials{
			AccessKeyID: "AKID" + strings.ToUpper(name), SecretAccessKey: "secret-" + name + string(rune('0'+i))}))
		srv[name].CreateBucket("data")
	}
	pipe := func(name string) *dyn.Pipeline {
		p := dyn.NewPipeline(name, dyn.Storage("s3://data/"+name+"/lake"), dyn.Opener(srv[name].Opener()))
		p.StreamingTable("bronze", p.ReadFiles("raw", "s3://data/"+name+"/landing", dyn.JSON))
		return p
	}
	put := func(name, key, body string) {
		if err := srv[name].Bucket(t, "data").Put(t.Context(), name+"/landing/"+key, strings.NewReader(body)); err != nil {
			t.Fatal(err)
		}
	}
	rows := func(name string) int {
		ctx := storage.WithOpener(t.Context(), srv[name].Opener())
		_, b, err := table.RowSnapshot(ctx, "s3://data/"+name+"/lake/bronze")
		if err != nil {
			t.Fatalf("read %s's table: %v", name, err)
		}
		return len(b)
	}
	put("a", "1.json", `{"id":1}`+"\n"+`{"id":2}`+"\n")
	put("b", "1.json", `{"id":3}`+"\n")

	ckpt := "s3://data/checkpoints"
	e := New(testOpts(ckpt, WithOpener(srv["ckpt"].Opener()))...)
	for _, name := range []string{"a", "b"} {
		if err := e.Add(pipe(name), Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if rows("a") != 2 || rows("b") != 1 {
		t.Errorf("rows a %d, b %d; want 2 and 1", rows("a"), rows("b"))
	}

	// Updates of a long-lived engine use the same openers.
	put("a", "2.json", `{"id":4}`+"\n")
	e2 := New(testOpts(ckpt, WithOpener(srv["ckpt"].Opener()))...)
	for _, name := range []string{"a", "b"} {
		if err := e2.Add(pipe(name), Triggered()); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"a", "b"} {
		if _, err := e2.RunPipeline(t.Context(), name, RunOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := e2.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rows("a") != 3 || rows("b") != 1 {
		t.Errorf("after the update: rows a %d, b %d; want 3 and 1", rows("a"), rows("b"))
	}

	// No cross-talk: each server holds only its own keys.
	for name, s := range srv {
		keys := s.Keys("data")
		if len(keys) == 0 {
			t.Errorf("server %s holds nothing", name)
		}
		prefix := name + "/"
		if name == "ckpt" {
			prefix = "checkpoints/"
		}
		for _, k := range keys {
			if !strings.HasPrefix(k, prefix) {
				t.Errorf("server %s holds %s", name, k)
			}
		}
	}

	ctx := storage.WithOpener(t.Context(), srv["ckpt"].Opener())
	if cp, err := ReadCheckpoint(ctx, ckpt, "a"); err != nil || cp.Epoch != 2 {
		t.Errorf("checkpoint of a: %+v, %v", cp, err)
	}
	if evs, err := ReadEvents(ctx, ckpt, "b"); err != nil || len(evs) == 0 {
		t.Errorf("events of b: %d, %v", len(evs), err)
	}
}
