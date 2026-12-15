package plan

import (
	"time"

	"context"
	"github.com/uhstray-io/stream/freshness"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// column is a nullable contract column, for the tests.
func column(name string, kind row.Kind) ContractColumn {
	return ContractColumn{Name: name, Kind: kind, Nullable: true}
}

// required is a NOT NULL contract column.
func required(name string, kind row.Kind) ContractColumn {
	return ContractColumn{Name: name, Kind: kind}
}

func TestContractVersionRoundTrip(t *testing.T) {
	for _, text := range []string{"1.0", "2.5", "10.11", "3"} {
		version, err := ParseContractVersion(text)
		if err != nil {
			t.Fatalf("ParseContractVersion(%q): %v", text, err)
		}
		want := text
		if !strings.Contains(text, ".") {
			want = text + ".0"
		}
		if got := version.String(); got != want {
			t.Errorf("ParseContractVersion(%q).String() = %q, want %q", text, got, want)
		}
	}
	for _, text := range []string{"", "x", "1.x", "-1.0", "1.-1"} {
		if _, err := ParseContractVersion(text); err == nil {
			t.Errorf("ParseContractVersion(%q): want an error", text)
		}
	}
}

// TestCompatibilityClassification covers the table in issue #3 §2: which
// changes are compatible and which are breaking. It is the unit test of
// the compatibility checker, which reuses row.Diff for structure.
func TestCompatibilityClassification(t *testing.T) {
	base := &Contract{Columns: []ContractColumn{required("id", row.KindInt), column("amount", row.KindInt)}}
	cases := []struct {
		name     string
		next     *Contract
		breaking bool
		changed  bool
		impact   row.Impact
		version  string // the version after the change, starting from 1.0
	}{
		{
			name:    "unchanged",
			next:    &Contract{Columns: []ContractColumn{required("id", row.KindInt), column("amount", row.KindInt)}},
			version: "1.0",
		},
		{
			name: "add an optional column",
			next: &Contract{Columns: []ContractColumn{
				required("id", row.KindInt), column("amount", row.KindInt), column("note", row.KindString)}},
			changed: true, impact: row.ImpactAppend, version: "1.1",
		},
		{
			name: "widen int to float",
			next: &Contract{Columns: []ContractColumn{
				required("id", row.KindInt), column("amount", row.KindFloat)}},
			changed: true, impact: row.ImpactWiden, version: "1.1",
		},
		{
			name:    "drop a column",
			next:    &Contract{Columns: []ContractColumn{required("id", row.KindInt)}},
			changed: true, breaking: true, impact: row.ImpactBreaking, version: "2.0",
		},
		{
			name: "rename a column",
			next: &Contract{Columns: []ContractColumn{
				required("id", row.KindInt), column("total", row.KindInt)}},
			changed: true, breaking: true, impact: row.ImpactBreaking, version: "2.0",
		},
		{
			name: "narrow float to int",
			next: &Contract{Columns: []ContractColumn{
				required("id", row.KindInt), column("amount", row.KindString)}},
			changed: true, breaking: true, impact: row.ImpactBreaking, version: "2.0",
		},
		{
			name: "nullable becomes required",
			next: &Contract{Columns: []ContractColumn{
				required("id", row.KindInt), required("amount", row.KindInt)}},
			changed: true, breaking: true, version: "2.0",
		},
		{
			name: "required becomes nullable",
			next: &Contract{Columns: []ContractColumn{
				column("id", row.KindInt), column("amount", row.KindInt)}},
			changed: true, breaking: true, version: "2.0",
		},
		{
			name: "declare keys where there were none",
			next: &Contract{Columns: []ContractColumn{
				required("id", row.KindInt), column("amount", row.KindInt)}, Keys: []string{"id"}},
			changed: true, version: "1.1",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			compat := Compare(base, testCase.next)
			if compat.Changed() != testCase.changed {
				t.Errorf("Changed() = %v, want %v (%v)", compat.Changed(), testCase.changed, compat.Reasons())
			}
			if compat.Breaking() != testCase.breaking {
				t.Errorf("Breaking() = %v, want %v (%v)", compat.Breaking(), testCase.breaking, compat.Reasons())
			}
			if compat.Impact != testCase.impact {
				t.Errorf("Impact = %v, want %v", compat.Impact, testCase.impact)
			}
			if got := compat.Next(ContractVersion{Major: 1}).String(); got != testCase.version {
				t.Errorf("Next(1.0) = %s, want %s", got, testCase.version)
			}
			if testCase.breaking && !strings.Contains(compat.Summary(), "full refresh needed") {
				t.Errorf("Summary() = %q, want it to say a full refresh is needed", compat.Summary())
			}
		})
	}
}

// TestKeysDroppedIsBreaking: changing a declared key is breaking, because
// consumers that rely on it no longer get what they were promised.
func TestKeysDroppedIsBreaking(t *testing.T) {
	keyed := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}, Keys: []string{"id"}}
	unkeyed := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}}
	if compat := Compare(keyed, unkeyed); !compat.Breaking() {
		t.Errorf("dropping a key: Breaking() = false, want true")
	}
}

func TestFirstContractIsNeverBreaking(t *testing.T) {
	first := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}}
	compat := Compare(nil, first)
	if compat.Breaking() || compat.Changed() {
		t.Errorf("the first contract: Breaking=%v Changed=%v, want both false", compat.Breaking(), compat.Changed())
	}
	if got := compat.Next(ContractVersion{}).String(); got != "1.0" {
		t.Errorf("the first version is %s, want 1.0", got)
	}
}

func TestSatisfies(t *testing.T) {
	promise := Promise{Node: "orders", Declared: true, Version: ContractVersion{Major: 1},
		Columns: []ContractColumn{required("order_id", row.KindInt), column("amount", row.KindInt)},
		Keys:    []string{"order_id"}}
	cases := []struct {
		name string
		want string // a phrase the one error contains; empty means it must pass
		req  Requirement
	}{
		{name: "exact", req: Requirement{Input: "orders", Columns: []ContractColumn{required("order_id", row.KindInt)}}},
		{name: "int promise meets a float requirement",
			req: Requirement{Input: "orders", Columns: []ContractColumn{column("amount", row.KindFloat)}}},
		{name: "a nullable requirement accepts a NOT NULL promise",
			req: Requirement{Input: "orders", Columns: []ContractColumn{column("order_id", row.KindInt)}}},
		{name: "missing column", want: "does not promise it",
			req: Requirement{Input: "orders", Columns: []ContractColumn{column("customer", row.KindString)}}},
		{name: "a float promise does not meet an int requirement", want: "does not fit",
			req: Requirement{Input: "orders", Columns: []ContractColumn{column("order_id", row.KindString)}}},
		{name: "a nullable promise does not meet a NOT NULL requirement", want: "promises it nullable",
			req: Requirement{Input: "orders", Columns: []ContractColumn{required("amount", row.KindInt)}}},
		{name: "key present", req: Requirement{Input: "orders",
			Columns: []ContractColumn{required("order_id", row.KindInt)}, Keys: []string{"order_id"}}},
		{name: "key missing", want: "does not declare it as one", req: Requirement{Input: "orders",
			Columns: []ContractColumn{column("amount", row.KindInt)}, Keys: []string{"amount"}}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			errs := Satisfies("daily", promise, testCase.req)
			if testCase.want == "" {
				if len(errs) > 0 {
					t.Fatalf("want no error, got %v", errs)
				}
				return
			}
			if len(errs) != 1 {
				t.Fatalf("want one error containing %q, got %v", testCase.want, errs)
			}
			if !strings.Contains(errs[0].Error(), testCase.want) {
				t.Errorf("error = %q, want it to contain %q", errs[0], testCase.want)
			}
			// Every failure names the boundary, the column and the
			// producer's contract version (issue #3 §4).
			for _, phrase := range []string{"orders -> daily", "contract orders 1.0"} {
				if !strings.Contains(errs[0].Error(), phrase) {
					t.Errorf("error = %q, want it to contain %q", errs[0], phrase)
				}
			}
		})
	}
}

// TestUndeclaredProducerPromise: an input with no contract promises the
// schema it compiled to, with every column nullable, because an inferred
// column says nothing about NULLs.
func TestUndeclaredProducerPromise(t *testing.T) {
	promise := PromiseOf("raw", nil, schema("id int, amount float"))
	if promise.Declared {
		t.Error("a promise from an inferred schema says it is declared")
	}
	errs := Satisfies("daily", promise, Requirement{Input: "raw",
		Columns: []ContractColumn{required("id", row.KindInt)}})
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "promises it nullable") {
		t.Fatalf("want one nullability error, got %v", errs)
	}
}

func TestContractValidate(t *testing.T) {
	cases := []struct {
		name     string
		contract *Contract
		want     string
	}{
		{name: "key is not a column", want: `key column "missing" is not declared`,
			contract: &Contract{Columns: []ContractColumn{column("id", row.KindInt)}, Keys: []string{"missing"}}},
		{name: "duplicate column", want: "duplicate column",
			contract: &Contract{Columns: []ContractColumn{column("id", row.KindInt), column("id", row.KindString)}}},
		{name: "empty", want: "declares no columns and no requirements", contract: &Contract{}},
		{name: "requirement with no input", want: "names no input",
			contract: &Contract{Columns: []ContractColumn{column("id", row.KindInt)},
				Requires: []Requirement{{Columns: []ContractColumn{column("x", row.KindInt)}}}}},
		{name: "requirement key is not required", want: "which it does not require",
			contract: &Contract{Columns: []ContractColumn{column("id", row.KindInt)},
				Requires: []Requirement{{Input: "up", Columns: []ContractColumn{column("x", row.KindInt)}, Keys: []string{"y"}}}}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			errs := testCase.contract.Validate()
			if len(errs) == 0 {
				t.Fatalf("want an error containing %q, got none", testCase.want)
			}
			joined := ""
			for _, err := range errs {
				joined += err.Error() + "\n"
			}
			if !strings.Contains(joined, testCase.want) {
				t.Errorf("errors = %q, want one containing %q", joined, testCase.want)
			}
		})
	}
	sound := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}, Keys: []string{"id"}}
	if errs := sound.Validate(); len(errs) > 0 {
		t.Errorf("a sound contract: want no errors, got %v", errs)
	}
}

func TestFingerprintChangesWithThePromise(t *testing.T) {
	base := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}}
	same := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}, Version: ContractVersion{Major: 9}}
	if base.Fingerprint() != same.Fingerprint() {
		t.Error("the version changes the fingerprint; it should not, because the promise is the same")
	}
	for _, other := range []*Contract{
		{Columns: []ContractColumn{column("id", row.KindInt)}},
		{Columns: []ContractColumn{required("id", row.KindFloat)}},
		{Columns: []ContractColumn{required("id", row.KindInt)}, Keys: []string{"id"}},
		{Columns: []ContractColumn{required("id", row.KindInt)}, Mode: ContractDrop},
		{Columns: []ContractColumn{required("id", row.KindInt)}, AllowRescued: true},
	} {
		if base.Fingerprint() == other.Fingerprint() {
			t.Errorf("%s has the same fingerprint as %s", other, base)
		}
	}
}

// ---------------------------------------------------------------------------
// Plan-time edge checks

// contractPipeline builds a two-table pipeline: raw reads a source, daily
// reads raw.
func contractPipeline(sourceSchema string, rawContract, dailyContract *Contract) *Pipeline {
	src := &memSource{name: "events", schema: schema(sourceSchema)}
	raw := &Table{Name: "raw", Kind: StreamingTable,
		Query: Project{Input: Scan{Source: src}, Items: []Item{{Star: true}}}, Contract: rawContract}
	daily := &Table{Name: "daily", Kind: MaterializedView,
		Query: Project{Input: Scan{Table: "raw"}, Items: []Item{{Star: true}}}, Contract: dailyContract}
	return &Pipeline{Name: "shop", Storage: "mem://lake", Tables: []*Table{raw, daily}}
}

func TestPlanTimeEdgeCheckFailsBeforeAnythingIsWritten(t *testing.T) {
	// raw promises amount as a string; daily needs it as an int.
	rawContract := &Contract{Version: ContractVersion{Major: 1},
		Columns: []ContractColumn{required("id", row.KindInt), column("amount", row.KindString)}}
	dailyContract := &Contract{Version: ContractVersion{Major: 1},
		Columns:  []ContractColumn{required("id", row.KindInt)},
		Requires: []Requirement{{Input: "raw", Columns: []ContractColumn{column("amount", row.KindInt)}}}}
	_, err := Compile(context.Background(), contractPipeline("id int, amount string", rawContract, dailyContract))
	if err == nil {
		t.Fatal("Compile: want a contract error, got none")
	}
	for _, phrase := range []string{"raw -> daily", `column "amount"`, "does not fit", "want int, got string"} {
		if !strings.Contains(err.Error(), phrase) {
			t.Errorf("error = %q, want it to contain %q", err, phrase)
		}
	}
}

func TestPlanTimeEdgeCheckPasses(t *testing.T) {
	rawContract := &Contract{Columns: []ContractColumn{required("id", row.KindInt), column("amount", row.KindInt)}}
	dailyContract := &Contract{
		Columns:  []ContractColumn{required("id", row.KindInt)},
		Requires: []Requirement{{Input: "raw", Columns: []ContractColumn{column("amount", row.KindFloat)}}}}
	prog, err := Compile(context.Background(), contractPipeline("id int, amount int", rawContract, dailyContract))
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if got := len(prog.Contracts()); got != 2 {
		t.Errorf("Contracts() returned %d tables, want 2", got)
	}
	if ingest := prog.IngestContracts(); len(ingest["raw"]) != 1 || ingest["raw"][0] != "events" {
		t.Errorf("IngestContracts() = %v, want raw to ingest events", ingest)
	}
}

// TestUnmetConsumerRequirementFailsEvenWhenTheProducerPasses is the
// success criterion "An unmet consumer requirement fails even when the
// producer's own contract passes" (issue #3 §4).
func TestUnmetConsumerRequirementFailsEvenWhenTheProducerPasses(t *testing.T) {
	rawContract := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}}
	dailyContract := &Contract{
		Columns:  []ContractColumn{required("id", row.KindInt)},
		Requires: []Requirement{{Input: "raw", Columns: []ContractColumn{column("customer", row.KindString)}}}}
	pipeline := contractPipeline("id int, customer string", rawContract, dailyContract)
	// The producer's own contract is met: id is in its output.
	if _, err := Compile(context.Background(), contractPipeline("id int, customer string", rawContract, nil)); err != nil {
		t.Fatalf("the producer alone should compile: %v", err)
	}
	_, err := Compile(context.Background(), pipeline)
	if err == nil || !strings.Contains(err.Error(), "does not promise it") {
		t.Fatalf("want the consumer's unmet requirement to fail, got %v", err)
	}
}

func TestOutputPromiseCheckedAgainstTheCompiledSchema(t *testing.T) {
	// The contract promises a column the query does not produce.
	rawContract := &Contract{Columns: []ContractColumn{required("id", row.KindInt), column("missing", row.KindString)}}
	_, err := Compile(context.Background(), contractPipeline("id int", rawContract, nil))
	if err == nil || !strings.Contains(err.Error(), "the node's output does not have it") {
		t.Fatalf("want the unmet output promise to fail, got %v", err)
	}
}

func TestRequirementOnAnInputTheTableDoesNotRead(t *testing.T) {
	dailyContract := &Contract{Columns: []ContractColumn{required("id", row.KindInt)},
		Requires: []Requirement{{Input: "elsewhere", Columns: []ContractColumn{column("x", row.KindInt)}}}}
	_, err := Compile(context.Background(), contractPipeline("id int", nil, dailyContract))
	if err == nil || !strings.Contains(err.Error(), "which it does not read") {
		t.Fatalf("want a clear error about the unread input, got %v", err)
	}
}

// TestQuarantineCompilesOnATableThatStoresWhatItChecks: QUARANTINE needs
// the rows the contract checks to have the shape the quarantine table
// stores, which is true of every table that stores its query's rows.
func TestQuarantineCompilesOnATableThatStoresWhatItChecks(t *testing.T) {
	rawContract := &Contract{Columns: []ContractColumn{required("id", row.KindInt)}, Mode: ContractQuarantine}
	if _, err := Compile(context.Background(), contractPipeline("id int", rawContract, nil)); err != nil {
		t.Fatalf("QUARANTINE on a streaming table should compile: %v", err)
	}
}

// TestQuarantineIsRejectedOnAnAutoCDCTable: an AUTO CDC table's quarantine
// table holds the change events it reads, not the rows it stores, so a row
// the contract rejected has nowhere right to go.
func TestQuarantineIsRejectedOnAnAutoCDCTable(t *testing.T) {
	pipeline := contractPipeline("id int, seq int", nil, nil)
	pipeline.Tables = append(pipeline.Tables, &Table{
		Name:  "target",
		Kind:  AutoCDC,
		Query: Scan{Table: "raw"},
		CDC:   &CDC{Keys: []string{"id"}, Sequence: C("seq")},
		Contract: &Contract{
			Columns: []ContractColumn{required("id", row.KindInt)},
			Mode:    ContractQuarantine},
	})
	_, err := Compile(context.Background(), pipeline)
	if err == nil || !strings.Contains(err.Error(), "QUARANTINE cannot be used on an") {
		t.Fatalf("want QUARANTINE refused on an AUTO CDC table, got %v", err)
	}
}

// TestNoContractCompilesExactlyAsBefore: a pipeline that declares no
// contract must behave exactly as it did, so the contract checks add
// nothing to its plan.
func TestNoContractCompilesExactlyAsBefore(t *testing.T) {
	prog, err := Compile(context.Background(), contractPipeline("id int, amount float", nil, nil))
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if got := len(prog.Contracts()); got != 0 {
		t.Errorf("Contracts() returned %d tables, want 0", got)
	}
	for _, info := range prog.Tables() {
		if info.Contract != nil {
			t.Errorf("table %s has a contract it never declared", info.Name)
		}
	}
}

// TestContractIsPartOfTheDefinition: a contract change is a definition
// change, so the table is recomputed by difference the way an edited query
// is (issue #3 open question 5).
func TestContractIsPartOfTheDefinition(t *testing.T) {
	without, err := Compile(context.Background(), contractPipeline("id int", nil, nil))
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	with, err := Compile(context.Background(),
		contractPipeline("id int", &Contract{Columns: []ContractColumn{required("id", row.KindInt)}}, nil))
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if without.Table("raw").Fingerprint == with.Table("raw").Fingerprint {
		t.Error("adding a contract left the table's fingerprint unchanged")
	}
	wider, err := Compile(context.Background(),
		contractPipeline("id int", &Contract{Columns: []ContractColumn{column("id", row.KindInt)}}, nil))
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if with.Table("raw").Fingerprint == wider.Table("raw").Fingerprint {
		t.Error("changing a column's nullability left the table's fingerprint unchanged")
	}
}

// TestEveryFailureNamesTheBoundaryColumnTypesAndVersions is the success
// criterion "Every failure names the boundary, column, expected and
// actual type, and both contract versions" (issue #3 §4). An edge failure
// has two contracts and names both; a runtime failure has one, the
// table's own, and names the boundary it was checked at instead.
func TestEveryFailureNamesTheBoundaryColumnTypesAndVersions(t *testing.T) {
	producer := &Contract{
		Version: ContractVersion{Major: 1},
		Columns: []ContractColumn{required("id", row.KindInt), column("amount", row.KindString)}}
	consumer := &Contract{
		Version:  ContractVersion{Major: 2, Minor: 1},
		Columns:  []ContractColumn{required("id", row.KindInt)},
		Requires: []Requirement{{Input: "raw", Columns: []ContractColumn{column("amount", row.KindInt)}}}}
	promise := PromiseOf("raw", producer, producer.Schema())
	unmet := Satisfies("daily", promise, consumer.Requires[0])
	if len(unmet) != 1 {
		t.Fatalf("want one unmet requirement, got %v", unmet)
	}
	contractErr, isContractError := unmet[0].(*ContractError)
	if !isContractError {
		t.Fatalf("want a *ContractError, got %T", unmet[0])
	}
	contractErr.ConsumerVersion = consumer.Version
	for _, phrase := range []string{
		"raw -> daily", // the boundary: producer and consumer
		`column "amount"`,
		"want int, got string", // expected and actual type
		"contract raw 1.0, daily 2.1",
	} {
		if !strings.Contains(contractErr.Error(), phrase) {
			t.Errorf("the edge failure %q does not name %q", contractErr, phrase)
		}
	}

	// A runtime failure: one contract, so one version, and the boundary
	// is where the rows were checked.
	schema, err := row.NewSchema(row.Column{ID: 1, Name: "id", Kind: row.KindString})
	if err != nil {
		t.Fatal(err)
	}
	violations := producer.CheckIngest("raw", schema)
	if len(violations) == 0 {
		t.Fatal("want an ingestion violation for a string id")
	}
	for _, phrase := range []string{
		"raw (ingestion)", // the boundary
		`column "id"`,
		"want int, got string",
		"contract 1.0",
	} {
		if !strings.Contains(violations[0].Error(), phrase) {
			t.Errorf("the runtime failure %q does not name %q", violations[0], phrase)
		}
	}
}

// TestFingerprintFollowsOnlyTheContractPartsThatChangeContents pins which
// half of a contract is part of the table's definition.
//
// A table is recomputed when its fingerprint moves, so anything in the
// fingerprint costs a recompute to edit. The rule is what can change the
// rows the table holds: the promised columns and the failure mode can,
// because a row that breaks the promise is dropped or quarantined. The
// version, the declared keys and the input requirements cannot - they
// refuse an epoch or fail a plan, they never remove a row - so editing one
// of them is free.
//
// The freshness declaration of issue #7 will sit on the same side as the
// version when it lands: a bound on how late data may be changes no row,
// so moving it must not rewrite the table. The cases below are the shape
// that check has to take, mirroring TestFingerprintIgnoresProperties.
func TestFingerprintFollowsOnlyTheContractPartsThatChangeContents(t *testing.T) {
	base := func() *Contract {
		return &Contract{
			Version: ContractVersion{Major: 1},
			Columns: []ContractColumn{required("id", row.KindInt), column("amount", row.KindInt)},
		}
	}
	fingerprint := func(t *testing.T, contract *Contract) string {
		t.Helper()
		prog, err := Compile(context.Background(), contractPipeline("id int, amount int, customer string", contract, nil))
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		return prog.Table("raw").Fingerprint
	}
	start := fingerprint(t, base())

	t.Run("free to edit", func(t *testing.T) {
		cases := []struct {
			name   string
			change func(*Contract)
		}{
			{"a new version", func(contract *Contract) { contract.Version = ContractVersion{Major: 4, Minor: 2} }},
			{"declared keys", func(contract *Contract) { contract.Keys = []string{"id"} }},
			{"an input requirement", func(contract *Contract) {
				contract.Requires = []Requirement{{Input: "events", Columns: []ContractColumn{column("id", row.KindInt)}}}
			}},
			// The service level is the case this test was written for.
			// A freshness bound says how late data may be; it moves no
			// row, so tightening one must not rewrite the table.
			{"a freshness bound", func(contract *Contract) {
				contract.ServiceLevel.Freshness = freshness.Declaration{
					WarnAfter: 2 * time.Minute, ErrorAfter: 5 * time.Minute}
			}},
			// mode is the one that looks like it should recompute,
			// because it changes when updates run. It still moves no row.
			{"a freshness mode", func(contract *Contract) {
				contract.ServiceLevel.Freshness = freshness.Declaration{
					ErrorAfter: 5 * time.Minute, Mode: freshness.ModeDeferred, Every: time.Hour}
			}},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				contract := base()
				testCase.change(contract)
				if got := fingerprint(t, contract); got != start {
					t.Errorf("%s moved the fingerprint, so the table would be recomputed for a change that moves no row", testCase.name)
				}
			})
		}
	})

	t.Run("costs a recompute", func(t *testing.T) {
		cases := []struct {
			name   string
			change func(*Contract)
		}{
			{"a new column", func(contract *Contract) {
				contract.Columns = append(contract.Columns, column("customer", row.KindString))
			}},
			{"a widened type", func(contract *Contract) { contract.Columns[1].Kind = row.KindFloat }},
			{"a column made NOT NULL", func(contract *Contract) { contract.Columns[1].Nullable = false }},
			{"a different failure mode", func(contract *Contract) { contract.Mode = ContractDrop }},
			{"allowing rescued data", func(contract *Contract) { contract.AllowRescued = true }},
		}
		for _, testCase := range cases {
			t.Run(testCase.name, func(t *testing.T) {
				contract := base()
				testCase.change(contract)
				if got := fingerprint(t, contract); got == start {
					t.Errorf("%s left the fingerprint where it was, so the table would keep rows the contract no longer allows", testCase.name)
				}
			})
		}
	})
}
