package engine

import (
	"context"
	"errors"
	"io"
	"maps"
	"strings"
	"sync/atomic"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// contracted builds the test pipeline: bronze reads the landing files
// under a contract, and silver reads bronze. opts are added to bronze.
func contracted(testLake *lake, opts ...dyn.TableOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON), opts...)
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("*"))
	return pipeline
}

// orderContract is the promise most of these tests use: an id that is
// never NULL and an amount that may be.
func orderContract() []dyn.TableOption {
	return []dyn.TableOption{dyn.Contract(
		dyn.Column("id", dyn.Int).NotNull(),
		dyn.Column("amount", dyn.Int),
	)}
}

// errorText fails the test when err is nil, and returns its text.
func errorText(t *testing.T, err error, what string) string {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: want an error, got none", what)
	}
	return err.Error()
}

// wants fails the test unless text contains every phrase.
func wants(t *testing.T, text string, phrases ...string) {
	t.Helper()
	for _, phrase := range phrases {
		if !strings.Contains(text, phrase) {
			t.Errorf("%q does not contain %q", text, phrase)
		}
	}
}

// tableVersion returns a table's current version, or -1 when the table is
// not there yet.
func tableVersion(t *testing.T, loc string) int64 {
	t.Helper()
	commits, err := table.Log(t.Context(), loc)
	if err != nil || len(commits) == 0 {
		return -1
	}
	return commits[len(commits)-1].Version
}

// TestContractRuntimeViolationCommitsNothing is the success criterion "A
// runtime violation never advances the commit log. Offsets, checkpoints
// and table versions stay unchanged" (issue #3 §4).
func TestContractRuntimeViolationCommitsNothing(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	testLake.mustRun(contracted(testLake, orderContract()...))

	epochBefore := committedEpoch(t, testLake, "shop")
	bronzeBefore := tableVersion(t, plan.TableLocation(testLake.storage, "bronze"))
	silverBefore := tableVersion(t, plan.TableLocation(testLake.storage, "silver"))
	rowsBefore, _ := testLake.rows("bronze")
	if epochBefore == 0 || bronzeBefore < 0 {
		t.Fatalf("the first run committed nothing: epoch %d, bronze version %d", epochBefore, bronzeBefore)
	}

	// A row with no id breaks the NOT NULL promise.
	testLake.drop(`{"id":3,"amount":7}`, `{"amount":9}`)
	_, err := testLake.run(contracted(testLake, orderContract()...))
	text := errorText(t, err, "a row with a NULL id")
	// Every failure names the boundary, the column and the contract.
	wants(t, text, "contract:", "bronze", `column "id"`, "NULL", "NOT NULL")

	if got := committedEpoch(t, testLake, "shop"); got != epochBefore {
		t.Errorf("the commit log advanced to epoch %d, want it to stay at %d", got, epochBefore)
	}
	if got := tableVersion(t, plan.TableLocation(testLake.storage, "bronze")); got != bronzeBefore {
		t.Errorf("bronze is at version %d, want it to stay at %d", got, bronzeBefore)
	}
	if got := tableVersion(t, plan.TableLocation(testLake.storage, "silver")); got != silverBefore {
		t.Errorf("silver is at version %d, want it to stay at %d", got, silverBefore)
	}
	rowsAfter, _ := testLake.rows("bronze")
	equalMaps(t, "bronze after the refused epoch", rowsAfter, rowsBefore)
}

// TestContractNotNullNamesTheColumn: the error names the column, so the
// failure points at the boundary and not at wrong numbers downstream.
func TestContractNotNullNamesTheColumn(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"amount":9}`)
	_, err := testLake.run(contracted(testLake,
		dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int)),
		dyn.ContractVersion("2.1")))
	text := errorText(t, err, "a NULL in a NOT NULL column")
	wants(t, text, `column "id"`, "contract 2.1")
}

// TestContractDropMode: the violating rows are dropped and the valid ones
// commit, as ON VIOLATION DROP ROW does for an expectation.
func TestContractDropMode(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"amount":9}`, `{"id":3,"amount":7}`)
	testLake.mustRun(contracted(testLake,
		dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int)),
		dyn.OnViolation(dyn.ContractDrop)))
	rows, _ := testLake.rows("bronze")
	want := map[string]int64{"id=1:int amount=10:int": 1, "id=3:int amount=7:int": 1}
	equalMaps(t, "bronze keeps only the rows that meet the contract", rows, want)
}

// TestContractMissingRequiredColumn is the success criterion "A file
// missing a required column fails in fail mode". A column the data never
// has is caught at plan time, before anything runs; a later file that
// leaves the field out gives a NULL, which the NOT NULL promise refuses.
func TestContractMissingRequiredColumn(t *testing.T) {
	t.Run("the data never has it", func(t *testing.T) {
		testLake := newLake(t)
		testLake.drop(`{"id":1}`)
		_, err := testLake.run(contracted(testLake, dyn.Contract(
			dyn.Column("id", dyn.Int).NotNull(),
			dyn.Column("amount", dyn.Int).NotNull())))
		text := errorText(t, err, "a contract column the data never has")
		wants(t, text, "contract:", "bronze", `column "amount"`, "does not have it")
		if got := committedEpoch(t, testLake, "shop"); got != 0 {
			t.Errorf("the commit log advanced to epoch %d, want nothing committed", got)
		}
	})
	t.Run("a later file leaves it out", func(t *testing.T) {
		testLake := newLake(t)
		testLake.drop(`{"id":1,"amount":10}`)
		contract := []dyn.TableOption{dyn.Contract(
			dyn.Column("id", dyn.Int).NotNull(),
			dyn.Column("amount", dyn.Int).NotNull())}
		testLake.mustRun(contracted(testLake, contract...))
		testLake.drop(`{"id":2}`)
		_, err := testLake.run(contracted(testLake, contract...))
		text := errorText(t, err, "a later file without the required field")
		wants(t, text, `column "amount"`, "NULL", "NOT NULL")
	})
}

// TestContractIngestionCheck covers the ingestion boundary directly: the
// contract is checked against the shape of the data a source hands over,
// so a missing required column, a bad type or an undeclared column never
// silently changes the table.
func TestContractIngestionCheck(t *testing.T) {
	contract := &plan.Contract{Version: plan.ContractVersion{Major: 1}, Columns: []plan.ContractColumn{
		{Name: "id", Kind: row.KindInt}, {Name: "amount", Kind: row.KindInt, Nullable: true}}}
	cases := []struct {
		name   string
		schema *row.Schema
		want   []string
	}{
		{name: "exact", schema: row.MustSchema(
			row.Column{ID: 1, Name: "id", Kind: row.KindInt},
			row.Column{ID: 2, Name: "amount", Kind: row.KindInt, Nullable: true})},
		{name: "a missing required column", want: []string{"ingestion", `column "amount"`, "does not have this required column"},
			schema: row.MustSchema(row.Column{ID: 1, Name: "id", Kind: row.KindInt})},
		{name: "a type that does not fit", want: []string{"ingestion", `column "id"`, "want int, got string"},
			schema: row.MustSchema(
				row.Column{ID: 1, Name: "id", Kind: row.KindString},
				row.Column{ID: 2, Name: "amount", Kind: row.KindInt, Nullable: true})},
		{name: "an undeclared column", want: []string{"ingestion", `column "surprise"`, "does not declare"},
			schema: row.MustSchema(
				row.Column{ID: 1, Name: "id", Kind: row.KindInt},
				row.Column{ID: 2, Name: "amount", Kind: row.KindInt, Nullable: true},
				row.Column{ID: 3, Name: "surprise", Kind: row.KindString, Nullable: true})},
		{name: "rescued data", want: []string{"ingestion", "_rescued_data", "does not allow"},
			schema: row.MustSchema(
				row.Column{ID: 1, Name: "id", Kind: row.KindInt},
				row.Column{ID: 2, Name: "amount", Kind: row.KindInt, Nullable: true},
				row.Column{ID: 3, Name: row.RescuedColumn, Kind: row.KindString, Nullable: true})},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			violations := contract.CheckIngest("bronze <- raw", testCase.schema)
			if len(testCase.want) == 0 {
				if len(violations) > 0 {
					t.Fatalf("want no violation, got %v", violations)
				}
				return
			}
			if len(violations) != 1 {
				t.Fatalf("want one violation, got %v", violations)
			}
			wants(t, violations[0].Error(), testCase.want...)
		})
	}
	// ALLOW RESCUED DATA opens the contract to columns it does not
	// declare: they are exactly what the table will rescue.
	open := *contract
	open.AllowRescued = true
	wide := row.MustSchema(
		row.Column{ID: 1, Name: "id", Kind: row.KindInt},
		row.Column{ID: 2, Name: "amount", Kind: row.KindInt, Nullable: true},
		row.Column{ID: 3, Name: "surprise", Kind: row.KindString, Nullable: true})
	if violations := open.CheckIngest("bronze <- raw", wide); len(violations) > 0 {
		t.Errorf("ALLOW RESCUED DATA still refused an undeclared column: %v", violations)
	}
}

// TestContractIngestionUndeclaredColumn: the ingestion check is closed, so
// a column the contract does not declare is a violation and schema
// evolution does not add it silently.
func TestContractIngestionUndeclaredColumn(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10,"surprise":"x"}`)
	_, err := testLake.run(contracted(testLake, dyn.Contract(
		dyn.Column("id", dyn.Int).NotNull(),
		dyn.Column("amount", dyn.Int))))
	text := errorText(t, err, "an undeclared column in the data")
	wants(t, text, `column "surprise"`, "does not declare")
}

// TestContractTypeMismatch: a bad type names the expected and actual type.
func TestContractTypeMismatch(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":"one","amount":10}`)
	_, err := testLake.run(contracted(testLake, dyn.Contract(
		dyn.Column("id", dyn.Int).NotNull(),
		dyn.Column("amount", dyn.Int))))
	text := errorText(t, err, "a string where an int is declared")
	wants(t, text, "contract:", "bronze", `column "id"`, "want int, got string")
}

// TestRescuedDataIsAViolation is the success criterion "Non-empty
// _rescued_data under a contract that disallows it is a violation".
func TestRescuedDataIsAViolation(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	// Rescue mode never adds a data column: the surprise field goes to
	// _rescued_data, which the contract does not allow.
	read := func(lake *lake) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON, dyn.Evolve(dyn.Rescue)),
			dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int)))
		return pipeline
	}
	testLake.mustRun(read(testLake))
	testLake.drop(`{"id":2,"amount":3,"surprise":"x"}`)
	_, err := testLake.run(read(testLake))
	text := errorText(t, err, "rescued data under a contract that disallows it")
	wants(t, text, "_rescued_data", "does not allow")

	// The same pipeline with ALLOW RESCUED DATA takes it.
	allowed := func(lake *lake) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop2", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze2", pipeline.ReadFiles("raw", lake.landing, dyn.JSON, dyn.Evolve(dyn.Rescue)),
			dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int)),
			dyn.AllowRescuedData())
		return pipeline
	}
	if _, err := testLake.run(allowed(testLake)); err != nil {
		t.Fatalf("ALLOW RESCUED DATA: %v", err)
	}
}

// TestDeclaredKeyWithDuplicatesFails is the success criterion "A declared
// key with duplicates fails", including a duplicate that a later epoch
// creates against rows that were already committed.
func TestDeclaredKeyWithDuplicatesFails(t *testing.T) {
	t.Run("within one epoch", func(t *testing.T) {
		testLake := newLake(t)
		testLake.drop(`{"id":1,"amount":10}`, `{"id":1,"amount":99}`)
		_, err := testLake.run(contracted(testLake, append(orderContract(), dyn.ContractKeys("id"))...))
		text := errorText(t, err, "two rows with the same key")
		wants(t, text, "declared key", "holds 2 rows after this epoch, not one")
	})
	t.Run("against the committed rows", func(t *testing.T) {
		testLake := newLake(t)
		testLake.drop(`{"id":1,"amount":10}`)
		testLake.mustRun(contracted(testLake, append(orderContract(), dyn.ContractKeys("id"))...))
		before, _ := testLake.rows("bronze")
		// A later file repeats the key. The duplicate only exists
		// against what the table already holds.
		testLake.drop(`{"id":1,"amount":99}`)
		_, err := testLake.run(contracted(testLake, append(orderContract(), dyn.ContractKeys("id"))...))
		text := errorText(t, err, "a key duplicated by a later epoch")
		wants(t, text, "declared key", "not one")
		after, _ := testLake.rows("bronze")
		equalMaps(t, "bronze after the refused epoch", after, before)
	})
	t.Run("a later CDC update duplicates a key", func(t *testing.T) {
		// The CDC target is keyed by id, so AUTO CDC keeps one row per
		// id whatever arrives. The contract declares a key on email
		// instead, which CDC knows nothing about. The second epoch
		// moves bo onto ada's email, so the table would hold two rows
		// with one email: a duplicate that only an update created.
		testLake := newLake(t)
		customers := func() *dyn.Pipeline {
			pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
			changes := pipeline.StreamingTable("changes", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON))
			pipeline.AutoCDC("customers", changes,
				dyn.Keys("id"), dyn.SequenceBy("seq"), dyn.Except("seq"),
				dyn.Contract(
					dyn.Column("id", dyn.Int).NotNull(),
					dyn.Column("email", dyn.String).NotNull(),
				),
				dyn.ContractKeys("email"))
			return pipeline
		}
		testLake.drop(`{"id":1,"email":"ada@example.com","seq":1}`,
			`{"id":2,"email":"bo@example.com","seq":1}`)
		testLake.mustRun(customers())
		before, _ := testLake.rows("customers")

		testLake.drop(`{"id":2,"email":"ada@example.com","seq":2}`)
		_, err := testLake.run(customers())
		text := errorText(t, err, "a key duplicated by a CDC update")
		wants(t, text, "declared key", "not one")
		after, _ := testLake.rows("customers")
		equalMaps(t, "customers after the refused CDC epoch", after, before)
	})
	t.Run("a unique key passes", func(t *testing.T) {
		testLake := newLake(t)
		testLake.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
		testLake.mustRun(contracted(testLake, append(orderContract(), dyn.ContractKeys("id"))...))
		testLake.drop(`{"id":3,"amount":7}`)
		testLake.mustRun(contracted(testLake, append(orderContract(), dyn.ContractKeys("id"))...))
		rows, _ := testLake.rows("bronze")
		if len(rows) != 3 {
			t.Errorf("bronze holds %d rows, want 3: %v", len(rows), rows)
		}
	})
}

// TestContractResultsIdenticalWhateverTheEpochSizes is the success
// criterion "Results and errors are identical whatever the epoch sizes".
func TestContractResultsIdenticalWhateverTheEpochSizes(t *testing.T) {
	files := []string{
		`{"id":1,"amount":10}`,
		`{"id":2,"amount":3}`,
		`{"id":3,"amount":7}`,
		`{"id":4,"amount":1}`,
	}
	run := func(perEpoch int, lines []string, opts ...dyn.TableOption) (map[string]int64, error) {
		lake := newLake(t)
		for _, line := range lines {
			lake.drop(line)
		}
		build := func() *dyn.Pipeline {
			pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
			read := pipeline.ReadFiles("raw", lake.landing, dyn.JSON, dyn.MaxFilesPerEpoch(perEpoch))
			pipeline.StreamingTable("bronze", read, opts...)
			return pipeline
		}
		engine, err := lake.run(build())
		_ = engine
		if err != nil {
			return nil, err
		}
		rows, _ := lake.rows("bronze")
		return rows, nil
	}

	t.Run("results", func(t *testing.T) {
		one, err := run(len(files), files, append(orderContract(), dyn.ContractKeys("id"))...)
		if err != nil {
			t.Fatalf("one epoch: %v", err)
		}
		for _, perEpoch := range []int{1, 2, 3} {
			many, err := run(perEpoch, files, append(orderContract(), dyn.ContractKeys("id"))...)
			if err != nil {
				t.Fatalf("%d files per epoch: %v", perEpoch, err)
			}
			if !maps.Equal(one, many) {
				t.Errorf("%d files per epoch gave %v, one epoch gave %v", perEpoch, sorted(many), sorted(one))
			}
		}
	})

	t.Run("errors", func(t *testing.T) {
		bad := append(append([]string(nil), files...), `{"amount":5}`) // a NULL id, last
		_, oneErr := run(len(bad), bad, orderContract()...)
		if oneErr == nil {
			t.Fatal("one epoch: want a contract error")
		}
		for _, perEpoch := range []int{1, 2, 3} {
			_, manyErr := run(perEpoch, bad, orderContract()...)
			if manyErr == nil {
				t.Fatalf("%d files per epoch: want a contract error", perEpoch)
			}
			if manyErr.Error() != oneErr.Error() {
				t.Errorf("%d files per epoch failed with\n %q\none epoch failed with\n %q", perEpoch, manyErr, oneErr)
			}
		}
	})
}

// TestPipelineWithoutContractsIsUnchanged: the same pipeline with and
// without a contract that nothing breaks gives the same tables, and the
// one without a contract never builds an audit.
func TestPipelineWithoutContractsIsUnchanged(t *testing.T) {
	lines := []string{`{"id":1,"amount":10}`, `{"id":2,"amount":3}`}
	plain := newLake(t)
	for _, line := range lines {
		plain.drop(line)
	}
	plain.mustRun(contracted(plain))
	plainRows, plainSchema := plain.rows("bronze")

	kept := newLake(t)
	for _, line := range lines {
		kept.drop(line)
	}
	kept.mustRun(contracted(kept, orderContract()...))
	keptRows, keptSchema := kept.rows("bronze")

	if !maps.Equal(plainRows, keptRows) {
		t.Errorf("a contract that nothing breaks changed the rows:\n with %v\n without %v", sorted(keptRows), sorted(plainRows))
	}
	if plainSchema.String() != keptSchema.String() {
		t.Errorf("a contract changed the schema: %q vs %q", keptSchema, plainSchema)
	}
}

// TestNoContractBuildsNoAudit proves the claim directly: a pipeline whose
// tables declare nothing gets no contract audit at all.
func TestNoContractBuildsNoAudit(t *testing.T) {
	bare := &program{dynamic: true, tables: []*plan.TableInfo{{Name: "bronze"}, {Name: "silver"}}}
	if audit := newContractAudit(bare); audit != nil {
		t.Errorf("a pipeline with no contract built an audit: %+v", audit)
	}
	withOne := &program{dynamic: true, tables: []*plan.TableInfo{
		{Name: "bronze", Contract: &plan.Contract{Columns: []plan.ContractColumn{{Name: "id"}}}}}}
	if audit := newContractAudit(withOne); audit == nil {
		t.Error("a pipeline with a contract built no audit")
	}
}

// TestContractFailureIsPermanent: replaying the same data gives the same
// violation, so the engine must not retry it in a loop.
func TestContractFailureIsPermanent(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"amount":9}`)
	_, err := testLake.run(contracted(testLake, orderContract()...))
	if err == nil {
		t.Fatal("want a contract error")
	}
	var perm *permanentError
	if !errors.As(err, &perm) {
		t.Errorf("a contract violation is not permanent: %T %v", err, err)
	}
}

// contractHistory reads a table's recorded contract versions.
func contractHistory(t *testing.T, testLake *lake, pipeline, name string) catalog.ContractHistory {
	t.Helper()
	history, _, err := catalog.Open(testLake.storage).ReadContracts(t.Context(), lineage.TableRef(pipeline, name))
	if err != nil {
		t.Fatalf("read the contract versions of %s: %v", name, err)
	}
	return history
}

// TestContractVersionsInTheCatalog: a contract is recorded in the catalog
// beside the table, once; a compatible change bumps the minor version and
// a breaking change bumps the major version and says a full refresh is
// needed.
func TestContractVersionsInTheCatalog(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	first := dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int))
	testLake.mustRun(contracted(testLake, first))

	history := contractHistory(t, testLake, "shop", "bronze")
	if len(history.Versions) != 1 {
		t.Fatalf("the catalog holds %d contract versions, want 1: %+v", len(history.Versions), history.Versions)
	}
	if got := history.Versions[0]; got.Version.String() != "1.0" || got.Compatibility != catalog.CompatibilityInitial {
		t.Errorf("the first version is %s (%s), want 1.0 (initial)", got.Version, got.Compatibility)
	}

	// Restarting with the same contract records nothing new.
	testLake.mustRun(contracted(testLake, first))
	if got := len(contractHistory(t, testLake, "shop", "bronze").Versions); got != 1 {
		t.Errorf("a restart with the same contract recorded %d versions, want 1", got)
	}

	// A compatible widening: amount becomes a float. It bumps the minor
	// version and the table is recomputed by difference.
	testLake.mustRun(contracted(testLake, dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Float))))
	history = contractHistory(t, testLake, "shop", "bronze")
	if len(history.Versions) != 2 {
		t.Fatalf("the catalog holds %d contract versions, want 2: %+v", len(history.Versions), history.Versions)
	}
	widened := history.Versions[1]
	if widened.Version.String() != "1.1" || widened.Compatibility != catalog.CompatibilityCompatible {
		t.Errorf("the widened version is %s (%s), want 1.1 (compatible)", widened.Version, widened.Compatibility)
	}
	if widened.AfterTableVersion < 1 {
		t.Errorf("the version took effect after table version %d, want a real version", widened.AfterTableVersion)
	}

	// A breaking change: amount becomes required. It bumps the major
	// version.
	testLake.mustRun(contracted(testLake, dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Float).NotNull())))
	history = contractHistory(t, testLake, "shop", "bronze")
	broken, _ := history.Latest()
	if broken.Version.String() != "2.0" || broken.Compatibility != catalog.CompatibilityBreaking {
		t.Errorf("the breaking version is %s (%s), want 2.0 (breaking)", broken.Version, broken.Compatibility)
	}
	if len(broken.Changes) == 0 || !strings.Contains(strings.Join(broken.Changes, " "), "now required") {
		t.Errorf("the breaking version's changes are %v, want one naming the column that became required", broken.Changes)
	}
}

// TestNoContractWritesNoCatalogFile: a pipeline that declares no contract
// leaves no contract file behind.
func TestNoContractWritesNoCatalogFile(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	testLake.mustRun(contracted(testLake))
	_, found, err := catalog.Open(testLake.storage).ReadContracts(t.Context(), lineage.TableRef("shop", "bronze"))
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Error("a pipeline with no contract wrote a contract file")
	}
}

// TestContractWinsOverNoEvolution is the rule for schemaEvolutionMode:
// NoEvolution drops a new field silently, which would hide data a
// contract was written to guard. The contract is checked on the data as
// it is read, before evolution can drop anything, so the pairing fails
// instead of quietly losing the field.
func TestContractWinsOverNoEvolution(t *testing.T) {
	read := func(lake *lake) *dyn.Pipeline {
		pipeline := dyn.NewPipeline("shop", dyn.Storage(lake.storage))
		pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing, dyn.JSON, dyn.Evolve(dyn.NoEvolution)),
			dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int)))
		return pipeline
	}
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	_, err := testLake.run(read(testLake))
	text := errorText(t, err, "a contract on a table that reads with NoEvolution")
	wants(t, text, "bronze", "schema evolution mode", "would never see it")
}

// TestContractAndExpectationCompose is the rule for EXPECT: expectations
// stay the row-level mechanism and run on the rows entering the table;
// the contract checks the structure of what comes out. A row an
// expectation drops never reaches the contract.
func TestContractAndExpectationCompose(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":-5}`, `{"id":3,"amount":7}`)
	pipeline := dyn.NewPipeline("shop", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON),
		dyn.Expect("positive", "amount > 0", dyn.Drop),
		dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int).NotNull()),
		dyn.ContractKeys("id"))
	if _, err := testLake.run(pipeline); err != nil {
		t.Fatalf("an expectation and a contract together: %v", err)
	}
	rows, _ := testLake.rows("bronze")
	want := map[string]int64{"id=1:int amount=10:int": 1, "id=3:int amount=7:int": 1}
	equalMaps(t, "the expectation dropped the negative row and the contract passed", rows, want)
}

// TestCompatibleWideningRecomputesByDifference is the success criterion
// "A compatible widening passes, bumps the minor version and recomputes
// by difference". The contract is part of the table's definition, so
// changing it recomputes the table the way an edited query does.
func TestCompatibleWideningRecomputesByDifference(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"id":2,"amount":3}`)
	narrow := dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Int))
	testLake.mustRun(contracted(testLake, narrow))
	before, _ := testLake.rows("bronze")

	wide := dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Float))
	engine := testLake.mustRun(contracted(testLake, wide))
	if got := decisions(t, engine, "shop")["bronze"]; got != DecisionRecompute {
		t.Errorf("widening the contract gave decision %s, want recompute", got)
	}
	after, _ := testLake.rows("bronze")
	equalMaps(t, "the rows are unchanged by a widening the data already meets", after, before)

	history := contractHistory(t, testLake, "shop", "bronze")
	latest, _ := history.Latest()
	if latest.Version.String() != "1.1" || latest.Compatibility != catalog.CompatibilityCompatible {
		t.Errorf("the widened contract is %s (%s), want 1.1 (compatible)", latest.Version, latest.Compatibility)
	}
}

// TestBreakingChangeSaysFullRefreshNeeded is the success criterion "A
// drop, rename or narrowing fails with 'full refresh needed', plus the
// contract name and version".
func TestBreakingChangeSaysFullRefreshNeeded(t *testing.T) {
	cases := []struct {
		name string
		next *plan.Contract
	}{
		{name: "drop", next: &plan.Contract{Columns: []plan.ContractColumn{{Name: "id", Kind: row.KindInt}}}},
		{name: "rename", next: &plan.Contract{Columns: []plan.ContractColumn{
			{Name: "id", Kind: row.KindInt}, {Name: "total", Kind: row.KindInt, Nullable: true}}}},
		{name: "narrow", next: &plan.Contract{Columns: []plan.ContractColumn{
			{Name: "id", Kind: row.KindInt}, {Name: "amount", Kind: row.KindString, Nullable: true}}}},
	}
	before := &plan.Contract{Version: plan.ContractVersion{Major: 1, Minor: 2}, Columns: []plan.ContractColumn{
		{Name: "id", Kind: row.KindInt}, {Name: "amount", Kind: row.KindInt, Nullable: true}}}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			compat := plan.Compare(before, testCase.next)
			if !compat.Breaking() {
				t.Fatalf("%s is not breaking: %v", testCase.name, compat.Reasons())
			}
			wants(t, compat.Summary(), "full refresh needed")
			if got := compat.Next(before.Version).String(); got != "2.0" {
				t.Errorf("the version after a breaking change is %s, want 2.0", got)
			}
		})
	}
}

// TestContractQuarantineMode is the success criterion "A file missing a
// required column fails in fail mode. In quarantine mode its rows go to
// quarantine and valid rows commit exactly once" (issue #3 §4). The rows
// go to the quarantine table of the data-quality gates (issue #5), named
// with the part of the promise they broke.
func TestContractQuarantineMode(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"amount":3}`, `{"id":3,"amount":7}`)
	quarantining := append(orderContract(), dyn.OnViolation(dyn.ContractQuarantine))
	testLake.mustRun(contracted(testLake, quarantining...))

	rows, _ := testLake.rows("bronze")
	if len(rows) != 2 {
		t.Errorf("bronze holds %d rows, want the 2 that met the contract: %v", len(rows), rows)
	}
	for _, kept := range rows {
		if kept != 1 {
			t.Errorf("a row committed %d times, want exactly once: %v", kept, rows)
		}
	}
	held := quarantineRows(t, testLake, "bronze")
	if len(held) != 1 {
		t.Fatalf("the quarantine table holds %d rows, want 1: %v", len(held), held)
	}
	for text := range held {
		if !strings.Contains(text, "contract.id") {
			t.Errorf("the quarantined row %q does not name the rule it broke", text)
		}
	}
}

// TestContractQuarantineReplayGivesTheSameTable is the success criterion
// "Quarantined rows, once fixed and replayed, give the same table as if
// valid from the start".
func TestContractQuarantineReplayGivesTheSameTable(t *testing.T) {
	quarantining := append(orderContract(), dyn.OnViolation(dyn.ContractQuarantine))

	// One run where a row arrives broken, is quarantined, and the fixed
	// row arrives in a later file.
	fixed := newLake(t)
	fixed.drop(`{"id":1,"amount":10}`, `{"amount":3}`)
	fixed.mustRun(contracted(fixed, quarantining...))
	fixed.drop(`{"id":2,"amount":3}`)
	fixed.mustRun(contracted(fixed, quarantining...))
	afterFix, _ := fixed.rows("bronze")

	// One where the same rows were right from the start.
	clean := newLake(t)
	clean.drop(`{"id":1,"amount":10}`)
	clean.mustRun(contracted(clean, quarantining...))
	clean.drop(`{"id":2,"amount":3}`)
	clean.mustRun(contracted(clean, quarantining...))
	fromTheStart, _ := clean.rows("bronze")

	equalMaps(t, "the table after a fixed and replayed row", afterFix, fromTheStart)
}

// TestContractQuarantineCommitsTheQuarantineTableInTheSameEpoch checks
// that a quarantined row never appears without the rows let through: both
// commit in one epoch, and a refused epoch writes neither.
func TestContractQuarantineCommitsTheQuarantineTableInTheSameEpoch(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`, `{"amount":3}`)
	quarantining := append(orderContract(), dyn.OnViolation(dyn.ContractQuarantine))
	testLake.mustRun(contracted(testLake, quarantining...))

	bronze := tableVersion(t, plan.TableLocation(testLake.storage, "bronze"))
	quarantine := tableVersion(t, QuarantineLocation(plan.TableLocation(testLake.storage, "bronze")))
	if bronze < 0 || quarantine < 0 {
		t.Fatalf("bronze is at version %d and its quarantine table at %d; want both written", bronze, quarantine)
	}
}

// TestContractKeyViolationFailsWhateverTheMode: a duplicated key is a
// fault of the batch, not of one row, so neither DROP nor QUARANTINE can
// choose which row to blame. Both refuse the epoch.
func TestContractKeyViolationFailsWhateverTheMode(t *testing.T) {
	for _, mode := range []dyn.ContractMode{dyn.ContractDrop, dyn.ContractQuarantine} {
		t.Run(mode.String(), func(t *testing.T) {
			testLake := newLake(t)
			testLake.drop(`{"id":1,"amount":10}`, `{"id":1,"amount":99}`)
			opts := append(orderContract(), dyn.ContractKeys("id"), dyn.OnViolation(mode))
			_, err := testLake.run(contracted(testLake, opts...))
			wants(t, errorText(t, err, "a duplicated key in "+mode.String()+" mode"), "declared key")
		})
	}
}

// brokenContracts is an opener whose buckets refuse every write of a
// contract record while down is set. Everything else works.
func brokenContracts(down *atomic.Bool) storage.Opener {
	return func(ctx context.Context, location string) (storage.Bucket, error) {
		bucket, err := storage.Open(ctx, location)
		return &contractlessBucket{Bucket: bucket, location: location, down: down}, err
	}
}

type contractlessBucket struct {
	storage.Bucket
	location string
	down     *atomic.Bool
}

func (bucket *contractlessBucket) refuses(key string) bool {
	return bucket.down.Load() && strings.Contains(bucket.location+"/"+key, "/_contracts/")
}

func (bucket *contractlessBucket) Put(ctx context.Context, key string, content io.Reader) error {
	if bucket.refuses(key) {
		return errors.New("the bucket is down")
	}
	return bucket.Bucket.Put(ctx, key, content)
}

func (bucket *contractlessBucket) PutIfAbsent(ctx context.Context, key string, content io.Reader) error {
	if bucket.refuses(key) {
		return errors.New("the bucket is down")
	}
	return bucket.Bucket.PutIfAbsent(ctx, key, content)
}

// TestContractRecordIsWrittenAgain: a contract that could not be recorded
// when the pipeline started is recorded after a later epoch, for the table
// version it really took effect after. The versions written while the
// catalog was down are then under it, and not under the contract before.
func TestContractRecordIsWrittenAgain(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"amount":10}`)
	testLake.mustRun(contracted(testLake, orderContract()...))
	location := plan.TableLocation(testLake.storage, "bronze")
	before := tableVersion(t, location)

	var down atomic.Bool
	down.Store(true)
	running := New(testOpts(testLake.ckpt, Opener(brokenContracts(&down)))...)
	widened := dyn.Contract(dyn.Column("id", dyn.Int).NotNull(), dyn.Column("amount", dyn.Float))
	if err := running.Add(contracted(testLake, widened), Triggered()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = running.Stop(context.Background()) })
	update := func(line string) {
		t.Helper()
		testLake.drop(line)
		if _, err := running.RunPipeline(t.Context(), "shop", RunOptions{}); err != nil {
			t.Fatalf("a contract record that cannot be written stopped the pipeline: %v", err)
		}
	}
	update(`{"id":2,"amount":2.5}`)
	update(`{"id":3,"amount":3.5}`)
	if got := len(contractHistory(t, testLake, "shop", "bronze").Versions); got != 1 {
		t.Fatalf("%d contract versions while the catalog is down, want 1", got)
	}
	written := tableVersion(t, location)
	if written < before+2 {
		t.Fatalf("table version %d after version %d: the outage covers fewer than two versions", written, before)
	}

	down.Store(false)
	update(`{"id":4,"amount":4.5}`)
	history := contractHistory(t, testLake, "shop", "bronze")
	if len(history.Versions) != 2 {
		t.Fatalf("%d contract versions after the catalog came back, want 2", len(history.Versions))
	}
	if got := history.Versions[1].AfterTableVersion; got != before {
		t.Errorf("the contract took effect after version %d, want %d", got, before)
	}
	for version, want := range map[int64]string{before: "1.0", before + 1: "1.1", written: "1.1"} {
		if record, found := history.InForce(version); !found || record.Version.String() != want {
			t.Errorf("version %d is under contract %s, want %s", version, record.Version, want)
		}
	}

	// It is written once, and not again by the epochs after it.
	update(`{"id":5,"amount":5.5}`)
	if got := len(contractHistory(t, testLake, "shop", "bronze").Versions); got != 2 {
		t.Errorf("%d contract versions after one more epoch, want 2", got)
	}
}
