package editor

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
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

// ErrChanged means the SQL or the canvas changed after the caller loaded it.
var ErrChanged = errors.New("the pipeline changed on disk. Reload it or save a copy")

type layout struct {
	// Include the previous revision in the hash so restoring old SQL
	// cannot make a deployment reviewed before intervening saves current.
	Parent   string    `json:"parent,omitempty"`
	SQLHash  string    `json:"sql_hash"`
	Document *Document `json:"document"`
}

type Saved struct {
	SQL      string
	Path     string
	Revision string
}

type projectFileset struct {
	sqlPath, layoutPath string
	sql, canvas         []byte
	revision            string
	prior               layout // decoded by document
}

// ValidPipelineName reports whether the project can store this pipeline as a folder.
func ValidPipelineName(name string) bool {
	return filepath.IsLocal(name) && !strings.ContainsAny(name, "/\\\r\n") &&
		!strings.HasPrefix(name, ".") && !strings.HasPrefix(name, "_") && strings.TrimSpace(name) != ""
}

func readProject(root *os.Root, name string) (projectFileset, error) {
	var files projectFileset
	if !ValidPipelineName(name) {
		return files, fmt.Errorf("invalid pipeline name %q", name)
	}
	files.sqlPath = filepath.Join(name, name+".sql")
	files.layoutPath = filepath.Join("_editor", name+".json")
	// Even a link within the project can alias a different pipeline.
	for _, path := range []string{name, "_editor", files.sqlPath, files.layoutPath} {
		info, err := root.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return files, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() && !info.Mode().IsRegular() {
			return files, fmt.Errorf("unsafe project path %q", path)
		}
	}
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
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return files, err
	}
	files.canvas, err = root.ReadFile(files.layoutPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return files, err
	}
	if files.sql != nil {
		files.revision = revision(files.sql, files.canvas)
	}
	return files, nil
}

func revision(sql, canvas []byte) string {
	return hashOf(hashOf(string(sql)) + hashOf(string(canvas)))
}

// Save compares the version the editor opened with both files on disk.
// An empty base creates a pipeline. Retrying an identical save is safe.
func (project Project) Save(document *Document, base string) (Saved, error) {
	return project.write(document, base, nil)
}

// Deploy holds the revision across preparation and installation. The installer
// checks the draft against the locked source and calls persist once. On
// refusal the live definition did not change, so restore both files.
func (project Project) Deploy(document *Document, base string, install func(draft *Document, persist func() (Saved, error)) error) (Saved, error) {
	if base == "" {
		return Saved{}, ErrChanged
	}
	return project.write(document, base, install)
}

func (project Project) write(document *Document, base string, install func(*Document, func() (Saved, error)) error) (Saved, error) {
	if err := document.checkGraph(); err != nil {
		return Saved{}, err
	}
	root, err := os.OpenRoot(project.Root)
	if err != nil {
		return Saved{}, err
	}
	defer root.Close()
	lock, err := lockProject(root, true)
	if err != nil {
		return Saved{}, err
	}
	defer lock.Close()
	files, err := readProject(root, document.Pipeline)
	if err != nil {
		return Saved{}, err
	}
	if install != nil && files.revision != base {
		return Saved{}, ErrChanged
	}
	draft := *document
	if files.revision != "" {
		loaded, err := files.document(document.Pipeline)
		if err != nil {
			if base != files.revision {
				return Saved{}, ErrChanged
			}
			return Saved{}, err
		}
		draft.original = loaded.original
	}
	if len(draft.Sinks()) == 0 {
		return Saved{}, errors.New("add an output before saving")
	}
	generated, err := draft.Generate(Compact, nil)
	if err != nil {
		return Saved{}, err
	}
	sql := []byte(generated.Text())
	next := layout{Parent: base, SQLHash: hashOf(string(sql)), Document: document}
	// A no-op keeps its revision. A retry of a lost response uses the
	// original base and reproduces the same bytes without special handling.
	if base == files.revision && bytes.Equal(sql, files.sql) && files.prior.Parent != base {
		same := next
		same.Parent = files.prior.Parent
		if current, err := json.MarshalIndent(same, "", "  "); err == nil && bytes.Equal(current, files.canvas) {
			next = same
		}
	}
	canvas, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return Saved{}, err
	}
	saved := Saved{SQL: string(sql), Path: filepath.Join(project.Root, files.sqlPath), Revision: revision(sql, canvas)}
	if install == nil && files.revision == saved.Revision {
		return saved, nil
	}
	if base != files.revision {
		return Saved{}, ErrChanged
	}
	persist := func() (Saved, error) {
		// An external text editor may have written during compilation.
		current, err := readProject(root, document.Pipeline)
		if err != nil {
			return Saved{}, err
		}
		if current.revision != base || !bytes.Equal(current.canvas, files.canvas) {
			return Saved{}, ErrChanged
		}
		if saved.Revision == base {
			return saved, nil
		}
		if err := replaceFile(root, files.layoutPath, canvas, files.canvas); err != nil {
			return Saved{}, err
		}
		if err := replaceFile(root, files.sqlPath, sql, files.sql); err != nil {
			return Saved{}, errors.Join(err, restoreFile(root, files.layoutPath, canvas, files.canvas))
		}
		return saved, nil
	}
	if install == nil {
		return persist()
	}
	var written Saved
	err = install(&draft, func() (Saved, error) {
		var err error
		written, err = persist()
		return written, err
	})
	if err != nil && written.Revision != "" && written.Revision != base {
		return Saved{}, errors.Join(err,
			restoreFile(root, files.sqlPath, sql, files.sql),
			restoreFile(root, files.layoutPath, canvas, files.canvas))
	}
	return written, err
}

func checkFile(root *os.Root, path string, expected []byte) error {
	current, err := root.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if expected == nil {
			return nil
		}
		return ErrChanged
	}
	if err != nil {
		return err
	}
	if expected == nil || !bytes.Equal(current, expected) {
		return ErrChanged
	}
	return nil
}

// Do not undo an external edit made while the scheduler checked the swap.
func restoreFile(root *os.Root, path string, written, original []byte) error {
	err := checkFile(root, path, written)
	if err == nil {
		if original == nil {
			err = root.Remove(path)
		} else {
			err = replaceFile(root, path, original, written)
		}
	}
	if err != nil {
		return fmt.Errorf("could not restore %s: %w", path, err)
	}
	return nil
}

// Publish a complete file. An interrupted save can leave a newer layout,
// which Load ignores unless its SQL hash matches.
func replaceFile(root *os.Root, path string, body, previous []byte) error {
	if previous != nil && bytes.Equal(body, previous) {
		return checkFile(root, path, previous)
	}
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
	// Editors outside stream do not take the directory lock. Check again
	// after syncing the temporary file, immediately before publication.
	if err := checkFile(root, path, previous); err != nil {
		return err
	}
	if previous == nil {
		// Link never replaces a file created concurrently.
		err := root.Link(temp, path)
		if errors.Is(err, os.ErrExist) {
			return ErrChanged
		}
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
	lock, err := lockProject(root, false)
	if err != nil {
		return nil, "", err
	}
	defer lock.Close()
	files, err := readProject(root, pipeline)
	if err != nil {
		return nil, "", err
	}
	if files.revision == "" {
		return nil, "", os.ErrNotExist
	}
	document, err := files.document(pipeline)
	return document, files.revision, err
}

func (files *projectFileset) document(pipeline string) (*Document, error) {
	parsed, err := FromSQL(pipeline, string(files.sql))
	if err != nil {
		return nil, err
	}
	if len(files.canvas) == 0 {
		return parsed, nil
	}
	if err := jsonv2.Unmarshal(files.canvas, &files.prior, jsonv2.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("cannot read the editor layout for %s: %w", pipeline, err)
	}
	document := files.prior.Document
	if document == nil || document.Pipeline != pipeline {
		return parsed, nil
	}
	if err := document.checkGraph(); err != nil {
		return nil, err
	}
	// A matching hash alone cannot prove that the layout represents
	// the SQL. Compare every step, including references and join sides.
	generated, err := document.Generate(Compact, nil)
	if err != nil {
		return nil, err
	}
	canvas, err := FromSQL(pipeline, generated.Text())
	if err != nil {
		return nil, err
	}
	if !parsed.original.sameSteps(canvas.original) {
		if files.prior.SQLHash != hashOf(string(files.sql)) {
			parsed.restoreIDs(document)
		}
		return parsed, nil
	}
	for index, sink := range document.Sinks() {
		parsed.original.statements[index].sink = sink
	}
	document.original = parsed.original
	return document, nil
}

// AttachSource restores the trusted SQL after the browser sends back only
// the graph. Save and Deploy repeat the check under the publication lock.
func (project Project) AttachSource(document *Document) error {
	current, _, err := project.Load(document.Pipeline)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	document.original = current.original
	return nil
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

// Keep identity and layout across text edits without copying any SQL fields.
// Match outputs by name before trying a rename in the same file position.
// Follow each input port independently, stopping at another named output.
func (document *Document) restoreIDs(saved *Document) {
	previous := saved.Sinks()
	current := document.Sinks()
	byName := map[string]string{}
	names := map[string]bool{}
	for _, sink := range previous {
		byName[saved.Lookup(sink).Field("name")] = sink
	}
	for _, sink := range current {
		names[document.Lookup(sink).Field("name")] = true
	}

	oldInputs, inputs := saved.inputsOf(), document.inputsOf()
	matched := map[string]*Node{}
	used := map[string]bool{}
	var match func(string, string)
	match = func(nodeID, prior string) {
		before, now := saved.Lookup(prior), document.Lookup(nodeID)
		if before == nil || now == nil || before.Kind != now.Kind || used[prior] || matched[nodeID] != nil {
			return
		}
		if other := document.Lookup(prior); other != nil && other != now {
			return
		}
		matched[nodeID] = before
		used[prior] = true
		for index, input := range inputs[nodeID] {
			if Kinds[document.Lookup(input).Kind].Group != GroupSink {
				match(input, oldInputs[prior][index])
			}
		}
	}
	for index, sink := range current {
		prior := byName[document.Lookup(sink).Field("name")]
		if prior == "" && index < len(previous) && !names[saved.Lookup(previous[index]).Field("name")] {
			prior = previous[index]
		}
		match(sink, prior)
	}
	remap := func(nodeID string) string {
		if before := matched[nodeID]; before != nil {
			return before.NodeID
		}
		return nodeID
	}
	for _, node := range document.Nodes {
		if before := matched[node.NodeID]; before != nil {
			node.NodeID, node.Position, node.Comment = before.NodeID, before.Position, before.Comment
		}
	}
	for index, edge := range document.Edges {
		document.Edges[index].FromNode = remap(edge.FromNode)
		document.Edges[index].ToNode = remap(edge.ToNode)
	}
	for _, part := range document.original.statements {
		part.sink = remap(part.sink)
	}
}
