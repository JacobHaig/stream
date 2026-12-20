package server_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/observe"
)

// send makes a request with a JSON body and returns the status and body.
func send(t *testing.T, method, address string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(data)
	}
	request, err := http.NewRequest(method, address, reader)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(response.Body)
	return response.StatusCode, data
}

// A tag is created, listed, shown on the table and deleted through the
// API, and two versions are compared.
func TestTagsAndDiffAPI(t *testing.T) {
	bed, api, test := inspector(t)
	waitFor(t, "the first version", func() bool {
		var detail observe.Table
		api.get("/api/tables/ingest/views", &detail)
		return len(detail.Versions) > 0 && detail.Stats.Rows != nil && *detail.Stats.Rows > 0
	})
	bed.drop(t, 4)
	var detail observe.Table
	waitFor(t, "a second data version", func() bool {
		detail = observe.Table{}
		api.get("/api/tables/ingest/views", &detail)
		return detail.Stats.Rows != nil && *detail.Stats.Rows > 3
	})
	tags := test.URL + "/api/tables/ingest/views/tags"
	status, body := send(t, "POST", tags, map[string]any{"name": "first", "version": 1, "note": "the first load"})
	if status != http.StatusCreated {
		t.Fatalf("create = %d %s", status, body)
	}
	var created observe.TableTag
	if err := json.Unmarshal(body, &created); err != nil || created.Name != "first" || created.Version != 1 || created.CreatedBy != "anonymous" {
		t.Fatalf("created = %+v, %v", created, err)
	}
	for _, bad := range []struct {
		body any
		want int
	}{
		{map[string]any{"name": "first"}, http.StatusConflict},
		{map[string]any{"name": "a/b"}, http.StatusBadRequest},
		{map[string]any{"name": "x", "extra": true}, http.StatusBadRequest},
		{map[string]any{"name": "late", "version": 999}, http.StatusUnprocessableEntity},
	} {
		if status, body := send(t, "POST", tags, bad.body); status != bad.want {
			t.Errorf("POST %v = %d %s, want %d", bad.body, status, body, bad.want)
		}
	}
	var listed struct {
		Tags []observe.TableTag `json:"tags"`
	}
	api.get("/api/tables/ingest/views/tags", &listed)
	if len(listed.Tags) != 1 || listed.Tags[0].Note != "the first load" {
		t.Fatalf("tags = %+v", listed.Tags)
	}
	detail = observe.Table{}
	api.get("/api/tables/ingest/views", &detail)
	if len(detail.Tags) != 1 || detail.KeySource != "" {
		t.Fatalf("table tags = %+v, key %v from %q", detail.Tags, detail.Key, detail.KeySource)
	}
	first := slices.IndexFunc(detail.Versions, func(version observe.TableVersion) bool { return version.Version == 1 })
	if first < 0 || !slices.Equal(detail.Versions[first].Tags, []string{"first"}) {
		t.Fatalf("version 1 does not show its tag: %+v", detail.Versions)
	}

	var diff struct {
		Table     string           `json:"table"`
		Older     int64            `json:"from"`
		Newer     int64            `json:"to"`
		KeySource string           `json:"key_source"`
		Counts    map[string]int64 `json:"counts"`
		FromRows  int64            `json:"from_rows"`
		ToRows    int64            `json:"to_rows"`
	}
	api.get("/api/tables/ingest/views/diff?from=1&sample=3", &diff)
	if diff.Table != "views" || diff.Older != 1 || diff.Newer < 2 || diff.KeySource != "whole row" {
		t.Fatalf("diff = %+v", diff)
	}
	// The second file repeats rows of the first, which share a whole-row
	// key with them.
	if diff.Counts["missing"] != 0 || diff.Counts["duplicate"] == 0 || diff.ToRows <= diff.FromRows {
		t.Fatalf("an append-only table lost rows between versions: %+v", diff)
	}
	api.get("/api/tables/ingest/views/diff?from=1&to=1&key=user_id", &diff)
	if diff.KeySource != "given" || diff.Counts["changed"]+diff.Counts["missing"]+diff.Counts["extra"] != 0 {
		t.Fatalf("a version compared with itself = %+v", diff)
	}
	for _, path := range []string{"/diff", "/diff?from=0", "/diff?from=1&to=x", "/diff?from=1&sample=500"} {
		if status, body := api.do("GET", "/api/tables/ingest/views"+path, nil); status != http.StatusBadRequest {
			t.Errorf("GET %s = %d %s, want 400", path, status, body)
		}
	}
	if status, body := api.do("GET", "/api/tables/ingest/views/diff?from=1&key=nope", nil); status != http.StatusUnprocessableEntity {
		t.Errorf("an unknown key column = %d %s, want 422", status, body)
	}

	if status, body := send(t, "DELETE", tags+"/first", nil); status != http.StatusOK {
		t.Fatalf("delete = %d %s", status, body)
	}
	if status, body := send(t, "DELETE", tags+"/first", nil); status != http.StatusNotFound {
		t.Fatalf("delete twice = %d %s", status, body)
	}
}
