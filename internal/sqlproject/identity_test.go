package sqlproject

import (
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/table"
)

// TestIdentitySecrets checks that a pipeline binds only the secrets its
// identity allows, and that the refusal names the identity and never the
// value.
func TestIdentitySecrets(t *testing.T) {
	const allowed, refused = "allowed-value-1", "refused-value-2"
	store, err := secrets.New("", []string{"STREAM_SECRET_API_KEY=" + allowed, "STREAM_SECRET_ADMIN_KEY=" + refused})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "shop.sql")
	write(t, file, "CREATE MATERIALIZED VIEW keys AS SELECT {{secret:api_key}} AS api, {{key}} AS other FROM read_manual('x\n1');\n")
	identity := &config.Identity{Name: "reader", Secrets: []string{"api_*"}}
	load := func(value string, identity *config.Identity) error {
		_, err := Load(Options{Root: dir, Storage: filepath.Join(dir, "_lake"), Secrets: store},
			[]Spec{{Name: "shop", Files: []string{file}, Parameters: map[string]string{"key": value}, Identity: identity}})
		return err
	}
	if err := load("{{secret:api_key}}", identity); err != nil {
		t.Fatalf("a secret in scope: %v", err)
	}
	err = load("{{secret:admin_key}}", identity)
	if !errors.Is(err, secrets.ErrOutOfScope) && (err == nil || !strings.Contains(err.Error(), "identity reader")) {
		t.Fatalf("a secret out of scope: %v", err)
	}
	if strings.Contains(err.Error(), refused) || !strings.Contains(err.Error(), "identities.reader.secrets") {
		t.Fatalf("the refusal: %v", err)
	}
	// An identity whose scope holds no secret refuses even a set one; the
	// open default identity allows every secret.
	if err := load("plain", &config.Identity{Name: "none"}); err == nil || !strings.Contains(err.Error(), "api_key") {
		t.Fatalf("no secrets: %v", err)
	}
	if err := load("{{secret:admin_key}}", &config.Identity{Name: config.DefaultIdentity, Open: true}); err != nil {
		t.Fatalf("the open identity: %v", err)
	}
}

// TestIdentityStorage runs a pipeline whose identity may not read its
// source folder: the update fails with a message that names the
// identity and the location, and the same pipeline runs once the folder
// is in the identity's storage.
func TestIdentityStorage(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	landing := filepath.Join(dir, "landing")
	write(t, filepath.Join(landing, "1.json"), "{\"x\": 5}\n")
	file := filepath.Join(dir, "shop.sql")
	write(t, file, "CREATE MATERIALIZED VIEW rows AS SELECT x FROM read_files('"+filepath.ToSlash(landing)+"/', format => 'json');\n")
	run := func(identity *config.Identity) (*Project, error) {
		lake := t.TempDir()
		project, err := Load(Options{Root: dir, Storage: lake, Checkpoints: filepath.Join(lake, "_checkpoints")},
			[]Spec{{Name: "shop", Files: []string{file}, Identity: identity}})
		if err != nil {
			return nil, err
		}
		engines := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")), engine.Logger(slog.New(slog.DiscardHandler)))
		if err := engines.Add(project.Pipelines[0], engine.Triggered()); err != nil {
			return nil, err
		}
		return project, engines.Run(t.Context())
	}
	_, err := run(&config.Identity{Name: "reader", Storage: []string{filepath.Join(dir, "elsewhere")}})
	if err == nil || !strings.Contains(err.Error(), "identity reader") || !strings.Contains(err.Error(), "identities.reader.storage") {
		t.Fatalf("a location out of scope: %v", err)
	}
	project, err := run(&config.Identity{Name: "reader", Storage: []string{landing}})
	if err != nil {
		t.Fatalf("a location in scope: %v", err)
	}
	snapshot, err := table.Read(t.Context(), project.TableLocation("rows"))
	if err != nil || len(snapshot.Rows) != 1 {
		t.Fatalf("rows: %v, %v", snapshot, err)
	}
}
