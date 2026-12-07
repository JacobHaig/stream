package sales

import "testing"

func TestLocationsUnder(t *testing.T) {
	tests := []struct {
		root      string
		wantTable string
	}{
		{"/tmp/demo", "/tmp/demo/lake/ingest/orders"},
		{"/tmp/demo/", "/tmp/demo/lake/ingest/orders"},
		{"s3://b/p?region=eu-west-1", "s3://b/p/lake/ingest/orders?region=eu-west-1"},
	}
	for _, tt := range tests {
		if got := LocationsUnder(tt.root).Table("ingest", "orders"); got != tt.wantTable {
			t.Errorf("LocationsUnder(%q).Table = %q, want %q", tt.root, got, tt.wantTable)
		}
	}
}
