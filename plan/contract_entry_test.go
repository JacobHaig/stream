package plan

import (
	"context"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// TestOnlyContractsThatActOnEntryAreRecomputed compares with what the
// version before ON ENTRY recorded for the same tables. The fingerprints of
// a contract that drops or quarantines rows have to differ from it, and so
// do those of the tables below, because their rows may be wrong. Any other
// table must keep the one it has, or an upgrade would recompute it for
// nothing.
func TestOnlyContractsThatActOnEntryAreRecomputed(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		contract     *Contract
		table, below string // recorded before ON ENTRY
		recomputed   bool
	}{
		{"no contract", nil, "d77ef9e063d22e2b496f2d08c534e85e02f92594ef677f4c2dcd21a1865f15dc", "f2ac12d5f8416647511d3c4e6264080d49566ec587997382471caaefe07f5fc1", false},
		{"fail", &Contract{Mode: ContractFail}, "78ebca8e0cebd9ad804b2408abb8f4afb4c99f67d222f7d9e5c1912072277a0d", "dd54f5b2058197bb497f17f6ef0134cd8635fc446b66f21949bb18522b531119", false},
		{"drop", &Contract{Mode: ContractDrop}, "e4b07bc49300372f71eeef7a00b9eac6129b718c9cc5bfc60240dc4141a659b8", "ab6abbc68ce68f07fc16fd006357dab7f0c68c89d4d925d6fa443287dd2ad2fd", true},
		{"quarantine", &Contract{Mode: ContractQuarantine}, "c8cf1583046aa5f41861af51f267d3f4fbec22b3c6ade06cb37da0777f0035a3", "f763236ac6f077a90d75c58645609f318f07a3439419d7b22c21c8eea125dcd5", true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.contract != nil {
				testCase.contract.Columns = []ContractColumn{{Name: "id", Kind: row.KindInt}}
			}
			program, err := Compile(context.Background(), contractPipeline("id int", testCase.contract, nil))
			if err != nil {
				t.Fatal(err)
			}
			for name, before := range map[string]string{"raw": testCase.table, "daily": testCase.below} {
				now := program.Table(name).Fingerprint
				if (now != before) != testCase.recomputed {
					t.Errorf("%s has the fingerprint %s, and had %s: recomputed %v, want %v", name, now, before, now != before, testCase.recomputed)
				}
			}
		})
	}
}
