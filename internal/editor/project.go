package editor

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Project is a folder of SQL pipelines the editor reads and writes. It is
// the folder `sqlproject.LoadDir` loads, so what the editor saves is what
// the engine runs: there is no editor-only file format in the way.
type Project struct {
	Root string
}

// ErrChanged means the SQL or the canvas changed after the caller loaded it.
var ErrChanged = errors.New("the pipeline changed on disk. Reload it or save a copy")

// Serialize the comparison and publication across tabs and server instances
// in this process. Validation and query execution run outside this lock.
var projectFiles sync.RWMutex

type layout struct {
	SQLHash  string    `json:"sql_hash"`
	Document *Document `json:"document"`
}

type Saved struct {
	Path     string
	Revision string
}

type projectFileset struct {
	sqlPath, layoutPath string
	sql, canvas         []byte
	revision            string
}

func readProject(root *os.Root, name string) (projectFileset, error) {
	var files projectFileset
	if !filepath.IsLocal(name) || strings.ContainsAny(name, "/\\") || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || strings.TrimSpace(name) == "" {
		return files, fmt.Errorf("invalid pipeline name %q", name)
	}
	files.sqlPath = filepath.Join(name, name+".sql")
	files.layoutPath = filepath.Join("_editor", name+".json")
	entries, err := fs.ReadDir(root.FS(), name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return files, err
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.EqualFold(filepath.Ext(entry.Name()), ".sql") && entry.Name() != name+".sql" {
			return files, fmt.Errorf("open %s in a text editor. The canvas supports one SQL file named %s.sql", name, name)
		}
	}
	files.sql, err = root.ReadFile(files.sqlPath)
	if errors.Is(err, os.ErrNotExist) {
		return files, nil
	}
	if err != nil {
		return files, err
	}
	files.canvas, err = root.ReadFile(files.layoutPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return files, err
	}
	files.revision = revision(files.sql, files.canvas)
	return files, nil
}

func revision(sql, canvas []byte) string {
	return hashOf(hashOf(string(sql)) + hashOf(string(canvas)))
}

// Save compares the version the editor opened with both files on disk.
// An empty base creates a pipeline. Retrying an identical save is safe.
func (project Project) Save(document *Document, base string) (Saved, error) {
	generated, err := document.Generate(Compact, nil)
	if err != nil {
		return Saved{}, err
	}
	sql := []byte(generated.Text())
	canvas, err := json.MarshalIndent(layout{SQLHash: hashOf(string(sql)), Document: document}, "", "  ")
	if err != nil {
		return Saved{}, err
	}
	root, err := os.OpenRoot(project.Root)
	if err != nil {
		return Saved{}, err
	}
	defer root.Close()
	projectFiles.Lock()
	defer projectFiles.Unlock()
	files, err := readProject(root, document.Pipeline)
	if err != nil {
		return Saved{}, err
	}
	saved := Saved{Path: filepath.Join(project.Root, files.sqlPath), Revision: revision(sql, canvas)}
	if files.revision == saved.Revision {
		return saved, nil
	}
	if base != files.revision {
		return Saved{}, ErrChanged
	}
	if err := replaceFile(root, files.layoutPath, canvas); err != nil {
		return Saved{}, err
	}
	if err := replaceFile(root, files.sqlPath, sql); err != nil {
		return Saved{}, err
	}
	return saved, nil
}

// Publish a complete file. An interrupted save can leave a newer layout,
// which Load ignores unless its SQL hash matches.
func replaceFile(root *os.Root, path string, body []byte) error {
	folder := filepath.Dir(path)
	if err := root.MkdirAll(folder, 0755); err != nil {
		return err
	}
	temp := filepath.Join(folder, ".stream-"+rand.Text())
	mode := os.FileMode(0644)
	if info, err := root.Stat(path); err == nil {
		mode = info.Mode().Perm()
	}
	file, err := root.OpenFile(temp, os.O_CREATE|os.O_WRONLY|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	defer root.Remove(temp)
	_, err = file.Write(body)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return root.Rename(temp, path)
}

// Load restores stable node IDs and positions only for the SQL that
// produced this layout. External edits are parsed from the SQL file.
func (project Project) Load(pipeline string) (*Document, string, error) {
	root, err := os.OpenRoot(project.Root)
	if err != nil {
		return nil, "", err
	}
	defer root.Close()
	projectFiles.RLock()
	files, err := readProject(root, pipeline)
	projectFiles.RUnlock()
	if err != nil {
		return nil, "", err
	}
	if files.revision == "" {
		return nil, "", os.ErrNotExist
	}
	var saved layout
	if json.Unmarshal(files.canvas, &saved) == nil && saved.matches(pipeline, files.sql) {
		return saved.Document, files.revision, nil
	}
	document, err := FromSQL(pipeline, string(files.sql))
	return document, files.revision, err
}

// The SQL remains authoritative even if someone edits the layout file.
func (saved layout) matches(pipeline string, sql []byte) bool {
	document := saved.Document
	if document == nil || document.Pipeline != pipeline || document.SchemaVersion != DocumentVersion || saved.SQLHash != hashOf(string(sql)) {
		return false
	}
	seen := make(map[string]bool)
	for _, node := range document.Nodes {
		if node == nil || node.NodeID == "" || seen[node.NodeID] || Kinds[node.Kind] == nil {
			return false
		}
		seen[node.NodeID] = true
	}
	for _, edge := range document.Edges {
		if !seen[edge.FromNode] || !seen[edge.ToNode] {
			return false
		}
	}
	generated, err := document.Generate(Compact, nil)
	return err == nil && generated.Text() == string(sql)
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
