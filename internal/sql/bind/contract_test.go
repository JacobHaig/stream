package bind_test

import (
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
)

// bindContract binds one CREATE statement and returns its table.
func bindContract(t *testing.T, src string) (*plan.Table, error) {
	t.Helper()
	file, err := parser.ParseFile("test.sql", src)
	if err != nil {
		return nil, err
	}
	conf := cfg()
	conf.Tables = []string{"a2"}
	tables, err := bind.Files(conf, file)
	if err != nil {
		return nil, err
	}
	return tables[0], nil
}

// TestContractFreshnessBindsToTheFreshnessPackage: the FRESHNESS item of a
// CONTRACT writes the freshness keys bare, and binds to the same
// freshness.Declaration the freshness.* table properties produce. One
// vocabulary, one parser, two spellings.
func TestContractFreshnessBindsToTheFreshnessPackage(t *testing.T) {
	table, err := bindContract(t, "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, "+
		"FRESHNESS (warn_after = '2m', error_after = '5m')) AS SELECT * FROM a2;")
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	got := table.Contract.ServiceLevel.Freshness
	want := freshness.Declaration{WarnAfter: 2 * time.Minute, ErrorAfter: 5 * time.Minute}
	if got != want {
		t.Errorf("the contract's freshness is %+v, want %+v", got, want)
	}
	if !table.Contract.ServiceLevel.Declared() {
		t.Error("the service level says it declares nothing")
	}
}

// TestContractFreshnessAcceptsTheDurationUnitsFreshnessDoes checks the
// clause goes through freshness.ParseDuration, so 7d and 2w work here as
// they do in a table property.
func TestContractFreshnessAcceptsTheDurationUnitsFreshnessDoes(t *testing.T) {
	table, err := bindContract(t, "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, "+
		"FRESHNESS (error_after = '7d')) AS SELECT * FROM a2;")
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	if got := table.Contract.ServiceLevel.Freshness.ErrorAfter; got != 7*24*time.Hour {
		t.Errorf("error_after = 7d bound to %s, want 168h", got)
	}
}

// TestContractFreshnessErrorsSpeakTheClauseVocabulary: a user who wrote
// bare keys must not be told about prefixed ones they never typed.
func TestContractFreshnessErrorsSpeakTheClauseVocabulary(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want []string
	}{
		{
			name: "an unknown key",
			src:  "FRESHNESS (warn_afer = '5m')",
			want: []string{"unknown freshness key", "warn_afer", "warn_after"},
		},
		{
			name: "a warning after the breach",
			src:  "FRESHNESS (warn_after = '9m', error_after = '5m')",
			want: []string{"warn_after", "error_after"},
		},
		{
			name: "a measure that needs watermarks",
			src:  "FRESHNESS (measure = 'event_time', error_after = '5m')",
			want: []string{"event_time"},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := bindContract(t, "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, "+
				testCase.src+") AS SELECT * FROM a2;")
			if err == nil {
				t.Fatal("want an error, got none")
			}
			text := err.Error()
			for _, phrase := range testCase.want {
				if !strings.Contains(text, phrase) {
					t.Errorf("%q does not contain %q", text, phrase)
				}
			}
			if strings.Contains(text, freshness.Prefix) {
				t.Errorf("%q names a prefixed key, which the clause never writes", text)
			}
		})
	}
}

// TestContractFreshnessErrorKeepsAValueIntact: the clause's errors are
// rewritten from the prefixed vocabulary to the bare one, and that rewrite
// must touch only key names. A value that happens to contain the prefix is
// the user's own text and is reported back as they wrote it.
func TestContractFreshnessErrorKeepsAValueIntact(t *testing.T) {
	_, err := bindContract(t, "CREATE STREAMING TABLE t CONTRACT (id BIGINT NOT NULL, "+
		"FRESHNESS (measure = 'freshness.warn_after')) AS SELECT * FROM a2;")
	if err == nil {
		t.Fatal("want an error for a measure that is not a measure, got none")
	}
	if !strings.Contains(err.Error(), "freshness.warn_after") {
		t.Errorf("%q does not quote the value the user wrote", err)
	}
}
