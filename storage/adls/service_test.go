//go:build integration

package adls

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/storagetest"
)

func TestServiceBlobContract(t *testing.T) {
	storagetest.Run(t, func(t *testing.T) storage.Bucket {
		ctx, location := AzuriteContainer(t)
		bucket, err := storage.Open(ctx, location)
		if err != nil {
			t.Fatal(err)
		}
		return bucket
	})
}

func TestServiceReads(t *testing.T) {
	ctx, cli := azurite(t)
	content := strings.Repeat("0123456789", 1000)
	name := container(t, cli, map[string]string{
		"orders/day 1/a.csv": "id\n1\n",
		"orders/big.bin":     content,
		"orders/empty":       "",
	})
	bucket, err := storage.Open(ctx, location(name, "orders"))
	if err != nil {
		t.Fatal(err)
	}

	info, err := bucket.Stat(ctx, "day 1/a.csv")
	if err != nil || info.Size != 5 || info.ETag == "" || info.ModTime.IsZero() {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	body, err := bucket.Open(ctx, "day 1/a.csv")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(data) != "id\n1\n" {
		t.Fatalf("Open = %q, %v", data, err)
	}
	if info, err := bucket.Stat(ctx, "empty"); err != nil || info.Size != 0 {
		t.Errorf("Stat of an empty file = %+v, %v", info, err)
	}

	for _, test := range []struct {
		offset, length int64
		want           string
	}{
		{0, 10, content[:10]},
		{9_995, 100, content[9_995:]},
		{int64(len(content)), 10, ""}, // at the end: no bytes, no error
		{50_000, 10, ""},              // past the end
	} {
		reader, err := storage.OpenRange(ctx, bucket, "big.bin", test.offset, test.length)
		if err != nil {
			t.Errorf("OpenRange(%d, %d): %v", test.offset, test.length, err)
			continue
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || string(got) != test.want {
			t.Errorf("OpenRange(%d, %d) = %q, %v; want %q", test.offset, test.length, got, err, test.want)
		}
	}
}

// TestServiceMissing: a missing file is storage.ErrNotExist, and a missing
// container is an error that is not, so a wrong setting is never taken for
// an empty folder.
func TestServiceMissing(t *testing.T) {
	ctx, cli := azurite(t)
	name := container(t, cli, map[string]string{"a.csv": "id\n1\n"})
	bucket, err := storage.Open(ctx, location(name, ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Stat(ctx, "nothing.csv"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Stat of a missing file: %v, want ErrNotExist", err)
	}
	if _, err := bucket.Open(ctx, "nothing.csv"); !errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open of a missing file: %v, want ErrNotExist", err)
	}
	gone, err := storage.Open(ctx, location("nosuchcontainer", ""))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gone.Open(ctx, "a.csv"); err == nil || errors.Is(err, storage.ErrNotExist) {
		t.Errorf("Open in a missing container: %v, want an error that is not ErrNotExist", err)
	}
}

// TestServiceWrongKey: a request signed with another key is refused with
// Azure's code, and the key is not in the error.
func TestServiceWrongKey(t *testing.T) {
	ctx, cli := azurite(t)
	name := container(t, cli, map[string]string{"a.csv": "id\n1\n"})
	wrong := "d3Jvbmcga2V5IHdyb25nIGtleSB3cm9uZyBrZXkgd3Jvbmcga2V5IHdyb25nIGtleQ=="
	t.Setenv("STREAM_ADLS_KEY_"+strings.ToUpper(azuriteAccount), wrong)
	bucket, err := storage.Open(ctx, location(name, ""))
	if err != nil {
		t.Fatal(err)
	}
	_, err = bucket.Stat(ctx, "a.csv")
	var failure *Error
	if !errors.As(err, &failure) || failure.StatusCode != http.StatusForbidden {
		t.Fatalf("Stat with a wrong key: %v, want 403", err)
	}
	if strings.Contains(err.Error(), wrong) {
		t.Error("the error repeats the key")
	}
}

// TestServiceListNeedsADataLake records what Azurite answers to List Paths.
// Azurite has no DFS endpoint, so a real account (or another emulator) is
// needed to test List; this test says so instead of passing quietly.
func TestServiceListNeedsADataLake(t *testing.T) {
	ctx, cli := azurite(t)
	name := container(t, cli, map[string]string{"a.csv": "id\n1\n"})
	bucket, err := storage.Open(ctx, location(name, ""))
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(ctx, "") {
		if err != nil {
			t.Skipf("Azurite cannot serve List Paths (a DFS operation): %v", err)
		}
		keys = append(keys, info.Key)
	}
	if len(keys) != 1 || keys[0] != "a.csv" {
		t.Errorf("List = %q, want [a.csv]", keys)
	}
}
