package engine

import (
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/table"
)

// tracked is one table with a contract, whose definition and contract a
// test changes one at a time.
func tracked(testLake *lake, filter string, opts ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
	rows := pipeline.ReadFiles("raw", testLake.landing, dyn.JSON)
	if filter != "" {
		rows = rows.Where(filter)
	}
	pipeline.StreamingTable("bronze", rows, opts...)
	return pipeline
}

// runTracked runs the pipeline once with lineage capture on and returns the
// table's newest version.
func runTracked(t *testing.T, testLake *lake, pipeline *dyn.Pipeline, opts ...PipelineOption) int64 {
	t.Helper()
	runner := New(testOpts(testLake.ckpt, CaptureLineage())...)
	if err := runner.Add(pipeline, Triggered(), opts...); err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	version, err := table.LatestVersion(t.Context(), plan.TableLocation(testLake.storage, "bronze"))
	if err != nil {
		t.Fatal(err)
	}
	return version
}

// joinedVersion returns the lineage of one version of bronze, with the
// contract it was written under.
func joinedVersion(t *testing.T, testLake *lake, number int64) lineage.Version {
	t.Helper()
	versions, err := lineage.Versions(t.Context(), plan.TableLocation(testLake.storage, "bronze"),
		lineage.VersionOptions{Version: number})
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 1 {
		t.Fatalf("bronze has %d versions numbered %d, want 1", len(versions), number)
	}
	if err := catalog.Open(testLake.storage).JoinContracts(t.Context(), lineage.TableRef("shop", "bronze"), versions); err != nil {
		t.Fatal(err)
	}
	return versions[0]
}

// wantContract fails the test unless the version was written under the
// contract version want; an empty want means under none.
func wantContract(t *testing.T, version lineage.Version, want string) {
	t.Helper()
	got := ""
	if version.Contract != nil {
		got = version.Contract.Version
	}
	if got != want {
		t.Errorf("table version %d is under contract %q, want %q", version.Version, got, want)
	}
}

// The contract changes while the definition does not: declared keys are in
// the contract and not in the table's definition. Each version still maps
// to the contract it was written under.
func TestContractChangesWhileTheDefinitionDoesNot(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	first := joinedVersion(t, testLake, runTracked(t, testLake, tracked(testLake, "", orderContract()...)))
	testLake.drop(`{"id":2,"amount":20}`)
	keyed := append(orderContract(), dyn.ContractKeys("id"))
	number := runTracked(t, testLake, tracked(testLake, "", keyed...))
	second := joinedVersion(t, testLake, number)
	first = joinedVersion(t, testLake, first.Version) // read again, now that there are two contracts

	if first.Version == second.Version {
		t.Fatal("the second run committed no version; the test would prove nothing")
	}
	if first.DefinitionFingerprint == "" || first.DefinitionFingerprint != second.DefinitionFingerprint {
		t.Errorf("the definition changed from %q to %q, want the same one", first.DefinitionFingerprint, second.DefinitionFingerprint)
	}
	wantContract(t, first, "1.0")
	wantContract(t, second, "1.1")
	if first.Contract.ContractFingerprint == second.Contract.ContractFingerprint {
		t.Error("the two contracts have one fingerprint")
	}
	if second.Contract.AfterTableVersion != first.Version {
		t.Errorf("contract 1.1 took effect after version %d, want %d", second.Contract.AfterTableVersion, first.Version)
	}
}

// The definition changes while the contract does not: an edited filter
// writes new versions, and they all map to the one contract.
func TestDefinitionChangesWhileTheContractDoesNot(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	number := runTracked(t, testLake, tracked(testLake, "", orderContract()...))
	testLake.drop(`{"id":2,"amount":20}`)
	latest := runTracked(t, testLake, tracked(testLake, "amount > 5", orderContract()...))
	first, second := joinedVersion(t, testLake, number), joinedVersion(t, testLake, latest)

	if first.Version == second.Version {
		t.Fatal("the second run committed no version; the test would prove nothing")
	}
	if first.DefinitionFingerprint == second.DefinitionFingerprint {
		t.Errorf("both versions have definition %q, want two definitions", first.DefinitionFingerprint)
	}
	wantContract(t, first, "1.0")
	wantContract(t, second, "1.0")
	if history := contractHistory(t, testLake, "shop", "bronze"); len(history.Versions) != 1 {
		t.Errorf("the catalog holds %d contract versions, want 1", len(history.Versions))
	}
}

// A version written after the table stopped declaring a contract is under
// none, and the versions before it keep theirs.
func TestWithdrawnContractIsNotInForce(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	under := runTracked(t, testLake, tracked(testLake, "", orderContract()...))
	testLake.drop(`{"id":2,"amount":20}`)
	bare := runTracked(t, testLake, tracked(testLake, ""))
	if under == bare {
		t.Fatal("the second run committed no version; the test would prove nothing")
	}
	wantContract(t, joinedVersion(t, testLake, under), "1.0")
	wantContract(t, joinedVersion(t, testLake, bare), "")
}

// A full refresh starts the table's versions again from 1. The version
// numbers it writes were used before, under an older contract; they map to
// the contract of the refresh.
func TestContractInForceAfterFullRefresh(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	runTracked(t, testLake, tracked(testLake, "", orderContract()...))
	keyed := append(orderContract(), dyn.ContractKeys("id"))
	testLake.drop(`{"id":2,"amount":20}`)
	runTracked(t, testLake, tracked(testLake, "", keyed...))
	wantContract(t, joinedVersion(t, testLake, 1), "1.0")

	runTracked(t, testLake, tracked(testLake, "", keyed...), FullRefresh())
	wantContract(t, joinedVersion(t, testLake, 1), "1.1")
}
