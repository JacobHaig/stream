package editor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestConcurrentEditors(t *testing.T) {
	project := Project{Root: t.TempDir()}
	initial, err := project.Save(demo(landing(t)), "")
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	results := make(chan error, 2)
	first, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	for index, document := range []*Document{first, second} {
		document.Nodes[0].Position.Left = 501 + float64(index)
		workers.Go(func() { _, err := project.Save(document, initial.Revision); results <- err })
	}
	workers.Wait()
	left, right := <-results, <-results
	if left != nil {
		left, right = right, left
	}
	if left != nil || !errors.Is(right, ErrChanged) {
		t.Fatalf("concurrent saves: %v and %v", left, right)
	}
}

// A query the canvas cannot draw as steps is kept as written in one SQL
// query step, rather than refused or drawn as something else.
func TestImportKeepsALossyQueryAsSQL(t *testing.T) {
	for _, statement := range []string{
		"CREATE STREAMING TABLE orders AS SELECT amount FROM read_files('orders', format => 'json') ORDER BY amount",
		"CREATE STREAMING TABLE orders AS SELECT * FROM read_files('orders') LIMIT 3",
		"CREATE STREAMING TABLE orders AS SELECT * FROM read_files('orders', skipMode => 'file')",
		"CREATE STREAMING TABLE orders (CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION QUARANTINE) AS SELECT * FROM read_files('orders')",
	} {
		document := roundTrips(t, statement)
		if got := kindsOf(document); got != "sql streaming_table" {
			t.Errorf("%s: steps %s", statement, got)
		}
	}
}

func TestLoadIgnoresMismatchedCanvas(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	saved, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	sql, err := os.ReadFile(saved.Path)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range document.Nodes {
		if node.Kind == "filter" {
			node.Fields["condition"] = "amount > 909090"
		}
	}
	canvas, err := json.Marshal(layout{SQLHash: hashOf(string(sql)), Document: document})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(project.Root, "_editor", "shop.json"), canvas, 0644); err != nil {
		t.Fatal(err)
	}
	loaded, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range loaded.Nodes {
		if node.Kind == "filter" && node.Fields["condition"] == "amount > 909090" {
			t.Fatal("layout changed the SQL filter")
		}
	}
}

func TestDeployRestoresFilesOnRefusal(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	initial, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("swap refused")
	install := func(_ *Document, persist func() (Saved, error)) error {
		if _, err := persist(); err != nil {
			return err
		}
		return refused
	}
	if _, err := project.Deploy(document, "stale", install); !errors.Is(err, ErrChanged) {
		t.Fatalf("identical stale deploy: %v", err)
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 800"
	for _, canvas := range []bool{true, false} {
		path := filepath.Join(project.Root, "_editor", "shop.json")
		if !canvas {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}
		_, base, err := project.Load("shop")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := project.Deploy(document, base, install); !errors.Is(err, refused) {
			t.Fatal(err)
		}
		_, after, err := project.Load("shop")
		if err != nil || after != base {
			t.Fatalf("after refusal: %s, want %s, %v", after, base, err)
		}
		if !canvas {
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("layout left: %v", err)
			}
		}
	}
	_, base, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	_, err = project.Deploy(document, base, func(_ *Document, persist func() (Saved, error)) error {
		if err := os.WriteFile(initial.Path, []byte("-- external"), 0644); err != nil {
			return err
		}
		_, err := persist()
		return err
	})
	if !errors.Is(err, ErrChanged) {
		t.Fatalf("external edit: %v", err)
	}
	if body, err := os.ReadFile(initial.Path); err != nil || string(body) != "-- external" {
		t.Fatalf("external edit overwritten: %q %v", body, err)
	}
}

func TestProjectRejectsAliasedLayout(t *testing.T) {
	project := Project{Root: t.TempDir()}
	if err := os.Symlink("shop", filepath.Join(project.Root, "_editor")); err != nil {
		t.Fatal(err)
	}
	if _, err := project.Save(demo(landing(t)), ""); err == nil {
		t.Fatal("saved through symlink")
	}
}

func TestDeployRefusesUnsupportedBase(t *testing.T) {
	project := Project{Root: t.TempDir()}
	const original = "CREATE MATERIALIZED VIEW orders AS SELECT 1 AS one; CREATE MATERIALIZED VIEW orders AS SELECT 2 AS two"
	if err := os.Mkdir(filepath.Join(project.Root, "shop"), 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(project.Root, "shop", "shop.sql")
	if err := os.WriteFile(path, []byte(original), 0644); err != nil {
		t.Fatal(err)
	}
	_, err := project.Deploy(demo(landing(t)), revision([]byte(original), nil), func(*Document, func() (Saved, error)) error {
		t.Fatal("installer called for SQL the canvas cannot open")
		return nil
	})
	if !errors.Is(err, errUnsupportedShape) {
		t.Fatalf("unsupported SQL: %v", err)
	}
}

func TestEditorRevisionAfterRevert(t *testing.T) {
	project := Project{Root: t.TempDir()}
	document := demo(landing(t))
	first, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 300"
	second, err := project.Save(document, first.Revision)
	if err != nil {
		t.Fatal(err)
	}
	document.Lookup("n_filt").Fields["condition"] = "amount > 500"
	restored, err := project.Save(document, second.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if restored.SQL != first.SQL || restored.Revision == first.Revision {
		t.Fatal("restoring the SQL reused the original revision")
	}
	for _, base := range []string{second.Revision, restored.Revision} {
		retry, err := project.Save(document, base)
		if err != nil || retry != restored {
			t.Fatalf("retry changed the revision: %+v %v", retry, err)
		}
	}
	_, err = project.Deploy(document, first.Revision, func(*Document, func() (Saved, error)) error {
		t.Fatal("installed an obsolete review")
		return nil
	})
	if !errors.Is(err, ErrChanged) {
		t.Fatal(err)
	}
}

// A pipeline that runs from pipelines/<name>/<name>.sql is listed, opened
// and saved there. The editor must not write a second copy of it in a new
// folder under the project.
func TestProjectOpensARunningPipelineWhereItRuns(t *testing.T) {
	root := t.TempDir()
	folder := filepath.Join(root, "pipelines", "shop")
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	first, err := Project{Root: t.TempDir()}.Save(demo(landing(t)), "")
	if err != nil {
		t.Fatal(err)
	}
	sql := filepath.Join(folder, "shop.sql")
	if err := os.WriteFile(sql, []byte(first.SQL), 0o644); err != nil {
		t.Fatal(err)
	}
	project := Project{Root: root, Running: map[string]Running{"shop": {Files: []string{sql}, Text: first.SQL}}}

	listed, err := project.Pipelines()
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Name != "shop" || !listed[0].Editable || listed[0].Path != "pipelines/shop/shop.sql" ||
		!listed[0].Deployed || listed[0].Changed || listed[0].Saved == nil {
		t.Fatalf("listed: %+v", listed)
	}
	document, revision, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	if path, err := project.File("shop"); err != nil || path != "pipelines/shop/shop.sql" {
		t.Fatalf("File = %q, %v", path, err)
	}
	for _, node := range document.Nodes {
		if node.Kind == "filter" {
			node.Fields["condition"] = "amount > 600"
		}
	}
	saved, err := project.Save(document, revision)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Path != sql {
		t.Fatalf("saved to %s, want %s", saved.Path, sql)
	}
	if _, err := os.Stat(filepath.Join(root, "shop")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the save made a second folder: %v", err)
	}
	listed, err = project.Pipelines()
	if err != nil {
		t.Fatal(err)
	}
	if !listed[0].Changed {
		t.Fatalf("a saved change that is not deployed: %+v", listed[0])
	}
}

// A running pipeline the editor cannot open is listed with the reason, and
// neither Load nor Save treats it as a new, empty pipeline.
func TestProjectRefusesPipelinesItCannotOpen(t *testing.T) {
	root := t.TempDir()
	write := func(path, text string) string {
		t.Helper()
		full := filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return full
	}
	table := "CREATE MATERIALIZED VIEW %s AS SELECT 1 AS one;\n"
	project := Project{Root: root, Running: map[string]Running{
		"golang": {},
		"split":  {Files: []string{write("split/one.sql", fmt.Sprintf(table, "one")), write("split/two.sql", fmt.Sprintf(table, "two"))}},
		"other":  {Files: []string{write("sql/main.sql", fmt.Sprintf(table, "three"))}},
		"sales":  {Files: []string{write("shop/shop.sql", fmt.Sprintf(table, "four"))}},
	}}
	listed, err := project.Pipelines()
	if err != nil {
		t.Fatal(err)
	}
	reasons := map[string]string{}
	for _, item := range listed {
		if item.Editable && item.Name != "sales" {
			t.Errorf("%s is editable: %+v", item.Name, item)
		}
		reasons[item.Name] = item.Reason
	}
	for name, want := range map[string]string{"golang": "built in Go", "split": "2 SQL files", "other": "sql/main.sql"} {
		if !strings.Contains(reasons[name], want) {
			t.Errorf("%s: reason %q does not say %q", name, reasons[name], want)
		}
	}
	if _, found := reasons["shop"]; found {
		t.Errorf("the folder shop is listed although pipeline sales runs it: %+v", listed)
	}
	for _, name := range []string{"golang", "split", "other", "shop"} {
		if _, _, err := project.Load(name); !isNotEditable(err) {
			t.Errorf("Load(%s) = %v, want a reason", name, err)
		}
		document := demo(landing(t))
		document.Pipeline = name
		if _, err := project.Save(document, ""); !isNotEditable(err) {
			t.Errorf("Save(%s) = %v, want a refusal", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "golang")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused save wrote a folder: %v", err)
	}
}

func isNotEditable(err error) bool {
	_, refused := errors.AsType[*NotEditableError](err)
	return refused
}
