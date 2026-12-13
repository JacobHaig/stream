package editor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Project is a folder of SQL pipelines the editor reads and writes. It is
// the folder `sqlproject.LoadDir` loads, so what the editor saves is what
// the engine runs: there is no editor-only file format in the way.
type Project struct {
	Root string
}

// SQLPath is where a pipeline's SQL file lives: one folder per pipeline,
// as `stream run` and sqlproject.LoadDir expect.
func (project Project) SQLPath(pipeline string) string {
	return filepath.Join(project.Root, pipeline, pipeline+".sql")
}

// layoutPath is where the canvas layout lives: beside the lake, not in it,
// because the SQL describes the pipeline and this describes the picture.
func (project Project) layoutPath(pipeline string) string {
	return filepath.Join(project.Root, "_editor", pipeline+".json")
}

// layout is the canvas state that the SQL cannot hold: where each node
// sits. It is keyed to the bytes it was saved with, so an SQL file edited
// in another editor is read again rather than drawn from a stale picture.
type layout struct {
	SQLHash   string              `json:"sql_hash"`
	Positions map[string]Position `json:"positions"`
}

// Save writes the document as SQL and remembers the layout. It returns
// the path written.
func (project Project) Save(document *Document) (string, error) {
	generated, err := document.Generate(Compact, nil)
	if err != nil {
		return "", err
	}
	text := generated.Text()
	path := project.SQLPath(document.Pipeline)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		return "", err
	}
	positions := map[string]Position{}
	for _, node := range document.Nodes {
		positions[node.NodeID] = node.Position
	}
	saved, err := json.MarshalIndent(layout{SQLHash: hashOf(text), Positions: positions}, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(project.layoutPath(document.Pipeline)), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(project.layoutPath(document.Pipeline), saved, 0o644); err != nil {
		return "", err
	}
	return path, nil
}

// Load reads a pipeline's SQL back into a document. The SQL is the truth;
// the layout file only says where the nodes sat, and is ignored when the
// SQL has changed since it was written.
func (project Project) Load(pipeline string) (*Document, error) {
	text, err := os.ReadFile(project.SQLPath(pipeline))
	if err != nil {
		return nil, err
	}
	document, err := FromSQL(pipeline, string(text))
	if err != nil {
		return nil, err
	}
	saved, err := os.ReadFile(project.layoutPath(pipeline))
	if err == nil {
		var remembered layout
		if json.Unmarshal(saved, &remembered) == nil && remembered.SQLHash == hashOf(string(text)) {
			for _, node := range document.Nodes {
				if saved, known := remembered.Positions[node.NodeID]; known {
					node.Position = saved
				}
			}
			return document, nil
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	Autolayout(document)
	return document, nil
}

// Pipelines lists the pipelines of the project: one folder of .sql files
// each, as sqlproject.LoadDir sees them.
func (project Project) Pipelines() ([]string, error) {
	entries, err := os.ReadDir(project.Root)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") {
			continue
		}
		files, err := os.ReadDir(filepath.Join(project.Root, name))
		if err != nil {
			continue
		}
		for _, file := range files {
			if strings.HasSuffix(file.Name(), ".sql") {
				names = append(names, name)
				break
			}
		}
	}
	return names, nil
}

func hashOf(text string) string {
	sum := sha256.Sum256([]byte(text))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// Autolayout places the nodes in columns, each node one column right of
// the steps it reads. A document read back from SQL has no positions, and
// a row of boxes that reads left to right is what a person expects.
func Autolayout(document *Document) {
	order, err := document.Order()
	if err != nil {
		return
	}
	wired := document.inputsOf()
	depth := map[string]int{}
	for _, nodeID := range order {
		for _, upstream := range wired[nodeID] {
			if upstream != "" && depth[upstream]+1 > depth[nodeID] {
				depth[nodeID] = depth[upstream] + 1
			}
		}
	}
	taken := map[int]int{}
	for _, nodeID := range order {
		node := document.Lookup(nodeID)
		column := depth[nodeID]
		node.Position = Position{Left: float64(60 + column*260), Top: float64(60 + taken[column]*120)}
		taken[column]++
	}
}

func fieldsOf(pairs ...string) map[string]string {
	fields := map[string]string{}
	for index := 0; index+1 < len(pairs); index += 2 {
		fields[pairs[index]] = pairs[index+1]
	}
	return fields
}

var errUnsupportedShape = fmt.Errorf("the editor cannot draw this SQL yet")
