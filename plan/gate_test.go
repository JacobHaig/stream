package plan

import (
	"context"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// gatedPipeline is one streaming table over a source of (id, user), with
// the gates given.
func gatedPipeline(gates ...Gate) *Pipeline {
	orders := &memSource{name: "orders", schema: schema("id int, user string")}
	return &Pipeline{Name: "shop", Storage: "mem://lake", Tables: []*Table{{
		Name:  "bronze",
		Kind:  StreamingTable,
		Query: Scan{Source: orders},
		Gates: gates,
	}}}
}

func infoOf(t testing.TB, prog *Program, name string) *TableInfo {
	t.Helper()
	for _, info := range prog.Tables() {
		if info.Name == name {
			return info
		}
	}
	t.Fatalf("no table %s", name)
	return nil
}

func TestGateBinds(t *testing.T) {
	prog := compileT(t, gatedPipeline(
		Gate{Name: "one_per_id", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()},
		Gate{Name: "not_empty", Cond: Ge(Fn("row_count"), V(1)), Grading: dataflow.WarnOnly()},
		Gate{Name: "small", Cond: Between{X: Fn("row_count"), Lo: V(0), Hi: V(10)}, Grading: dataflow.WarnOnly()},
	))
	detail := infoOf(t, prog, "bronze").Explain.Detail
	for _, want := range []string{
		"GATE one_per_id: unique(id) ERROR AT 1 THEN FAIL UPDATE",
		"not_empty: row_count() >= 1 WARN AT 1 THEN LOG",
		"small: row_count() BETWEEN 0 AND 10 WARN AT 1 THEN LOG",
	} {
		if !strings.Contains(detail, want) {
			t.Errorf("explain detail %q does not contain %q", detail, want)
		}
	}
}

func TestGateBindErrors(t *testing.T) {
	cases := []struct {
		name string
		gate Gate
		want string
	}{
		{"no name", Gate{Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()}, "has no name"},
		{"quarantine a key", Gate{Name: "g", Cond: Fn("unique", C("id")),
			Grading: Grading{Levels: []Level{{Severity: SeverityError, Count: 1, Action: ActionQuarantine}}}}, "cannot QUARANTINE"},
		{"a fraction of a row count", Gate{Name: "g", Cond: Ge(Fn("row_count"), V(1)),
			Grading: Grading{Levels: []Level{{Severity: SeverityWarn, Fraction: 0.5, Action: ActionLog}}}}, "only threshold is AT 1"},
		{"unknown column", Gate{Name: "g", Cond: Fn("unique", C("nope")), Grading: dataflow.FailOnly()}, "nope"},
		{"unknown rule", Gate{Name: "g", Cond: Fn("median", C("id")), Grading: dataflow.FailOnly()}, "unknown table-level rule median"},
		{"no columns", Gate{Name: "g", Cond: Fn("unique"), Grading: dataflow.FailOnly()}, "needs at least one column"},
		{"row_count with an argument", Gate{Name: "g", Cond: Ge(Fn("row_count", C("id")), V(1)), Grading: dataflow.FailOnly()}, "takes no arguments"},
		{"bound is not a number", Gate{Name: "g", Cond: Ge(Fn("row_count"), V("x")), Grading: dataflow.FailOnly()}, "not a whole number"},
		{"negative bound", Gate{Name: "g", Cond: Ge(Fn("row_count"), V(-1)), Grading: dataflow.FailOnly()}, "is negative"},
		{"empty range", Gate{Name: "g", Cond: Between{X: Fn("row_count"), Lo: V(5), Hi: V(1)}, Grading: dataflow.FailOnly()}, "can never hold"},
		{"not a rule", Gate{Name: "g", Cond: C("id"), Grading: dataflow.FailOnly()}, "is not a table-level rule"},
		{"bad operator", Gate{Name: "g", Cond: Add(Fn("row_count"), V(1)), Grading: dataflow.FailOnly()}, "row_count() takes =, <, <=, > or >="},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := Compile(context.Background(), gatedPipeline(testCase.gate))
			if err == nil {
				t.Fatalf("compiled, want an error containing %q", testCase.want)
			}
			if !strings.Contains(err.Error(), testCase.want) {
				t.Errorf("error %q, want it to contain %q", err, testCase.want)
			}
		})
	}
}

// TestGateNameIsUniqueAcrossRules proves a gate cannot take the name of an
// expectation: a rule name identifies one rule in the metrics.
func TestGateNameIsUniqueAcrossRules(t *testing.T) {
	pipeline := gatedPipeline(Gate{Name: "same", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()})
	pipeline.Tables[0].Expectations = []Expectation{{Name: "same", Cond: IsNotNull(C("user")), Policy: Warn}}
	_, err := Compile(context.Background(), pipeline)
	if err == nil || !strings.Contains(err.Error(), "defined twice") {
		t.Fatalf("error %v, want it to say the name is defined twice", err)
	}
}

// TestGateChangesTheFingerprint covers success criterion 7: a gate is part
// of the definition, so adding one, changing its rule or changing its
// policy changes the fingerprint and so triggers a recompute.
func TestGateChangesTheFingerprint(t *testing.T) {
	fingerprint := func(gates ...Gate) string {
		return infoOf(t, compileT(t, gatedPipeline(gates...)), "bronze").Fingerprint
	}
	none := fingerprint()
	unique := fingerprint(Gate{Name: "g", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()})
	otherColumn := fingerprint(Gate{Name: "g", Cond: Fn("unique", C("user")), Grading: dataflow.FailOnly()})
	otherPolicy := fingerprint(Gate{Name: "g", Cond: Fn("unique", C("id")), Grading: dataflow.WarnOnly()})
	otherName := fingerprint(Gate{Name: "h", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()})
	all := map[string]string{"none": none, "unique": unique, "other column": otherColumn,
		"other policy": otherPolicy, "other name": otherName}
	seen := map[string]string{}
	for what, value := range all {
		if before, repeated := seen[value]; repeated {
			t.Errorf("%s and %s have the same fingerprint", before, what)
		}
		seen[value] = what
	}
	if again := fingerprint(Gate{Name: "g", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()}); again != unique {
		t.Errorf("the same definition gave two fingerprints: %s and %s", unique, again)
	}
}

// TestQuarantinePolicyChangesTheFingerprint proves the same for the new
// row-level policy.
func TestQuarantinePolicyChangesTheFingerprint(t *testing.T) {
	fingerprint := func(policy Policy) string {
		pipeline := gatedPipeline()
		pipeline.Tables[0].Expectations = []Expectation{{Name: "has_user", Cond: IsNotNull(C("user")), Policy: policy}}
		return infoOf(t, compileT(t, pipeline), "bronze").Fingerprint
	}
	if fingerprint(Drop) == fingerprint(Quarantine) {
		t.Error("drop and quarantine give the same fingerprint")
	}
}

// TestGateMeasuresTheTable runs the graph and checks what the gates
// measured after each epoch.
func TestGateMeasuresTheTable(t *testing.T) {
	prog := compileT(t, gatedPipeline(
		Gate{Name: "one_per_id", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()},
		Gate{Name: "size", Cond: Between{X: Fn("row_count"), Lo: V(1), Hi: V(2)}, Grading: dataflow.WarnOnly()},
	))
	run := newRunner(t, prog)
	source := schema("id int, user string")
	gatesOf := func() map[string]dataflow.GateResult {
		out := map[string]dataflow.GateResult{}
		for _, node := range run.g.Nodes() {
			table, ok := node.(dataflow.Table)
			if !ok {
				continue
			}
			for _, measured := range table.Gates() {
				out[measured.Name] = measured
			}
		}
		return out
	}

	run.mustStep(map[string]Batch{"orders": ins(source, row.Make(row.Int(1), row.String("a")))})
	measured := gatesOf()
	if !measured["one_per_id"].Passed || measured["one_per_id"].Value != 0 {
		t.Errorf("after one row: %+v", measured["one_per_id"])
	}
	if !measured["size"].Passed || measured["size"].Value != 1 {
		t.Errorf("after one row: %+v", measured["size"])
	}

	// A second row with the same id, in a later epoch, is a duplicate in
	// the table even though the epoch holds one row.
	run.mustStep(map[string]Batch{"orders": ins(source, row.Make(row.Int(1), row.String("b")))})
	measured = gatesOf()
	if measured["one_per_id"].Passed || measured["one_per_id"].Value != 1 {
		t.Errorf("after the duplicate: %+v", measured["one_per_id"])
	}
	if !strings.Contains(measured["one_per_id"].Detail, "1") {
		t.Errorf("detail %q, want the duplicate key in it", measured["one_per_id"].Detail)
	}
	if !measured["size"].Passed || measured["size"].Value != 2 {
		t.Errorf("after the duplicate: %+v", measured["size"])
	}

	// A third row leaves the row count outside its bounds.
	run.mustStep(map[string]Batch{"orders": ins(source, row.Make(row.Int(2), row.String("c")))})
	if measured = gatesOf(); measured["size"].Passed || measured["size"].Value != 3 {
		t.Errorf("after the third row: %+v", measured["size"])
	}
}

// TestUniqueGateIgnoresNullKeys follows SQL: a null key is not a
// duplicate of another null key.
func TestUniqueGateIgnoresNullKeys(t *testing.T) {
	prog := compileT(t, gatedPipeline(Gate{Name: "one_per_id", Cond: Fn("unique", C("id")), Grading: dataflow.FailOnly()}))
	run := newRunner(t, prog)
	source := schema("id int, user string")
	run.mustStep(map[string]Batch{"orders": ins(source,
		row.Make(row.Null(), row.String("a")), row.Make(row.Null(), row.String("b")))})
	for _, node := range run.g.Nodes() {
		table, ok := node.(dataflow.Table)
		if !ok {
			continue
		}
		for _, measured := range table.Gates() {
			if !measured.Passed {
				t.Errorf("null keys counted as duplicates: %+v", measured)
			}
		}
	}
}
