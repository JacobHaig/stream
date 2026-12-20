package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// secretsSQL compares a number with a secret, so the run fails with an
// error that quotes it.
const secretsSQL = "CREATE STREAMING TABLE picked AS SELECT * FROM STREAM read_files('landing/', format => 'json') " +
	"WHERE id > {{secret:cli_key}};\n"

// TestRunMasksSecrets checks that what `stream run` prints, an error that
// quotes the value included, shows <secret:name> and not the value.
func TestRunMasksSecrets(t *testing.T) {
	t.Setenv("STREAM_SECRET_CLI_KEY", "cli-secret-2718")
	dir := settingsProject(t, "pipelines: [{ name: picked, sql: picked }]\n", map[string]string{"picked": secretsSQL})
	land(t, dir, "1.json", `{"id":1}`)
	var stdout, stderr syncBuffer
	code := Main(t.Context(), []string{"run", dir, "--once", "-v"}, &stdout, &stderr)
	output := stdout.String() + stderr.String()
	if code == 0 || !strings.Contains(output, "<secret:cli_key>") || strings.Contains(output, "cli-secret-2718") {
		t.Errorf("run exited %d:\n%s", code, output)
	}
}

// TestValidateWithoutSecrets checks that validate works where a secret is
// not set, and warns that a run needs it.
func TestValidateWithoutSecrets(t *testing.T) {
	dir := settingsProject(t, "secrets: { file: secrets.env }\npipelines: [{ name: picked, sql: picked }]\n",
		map[string]string{"picked": "CREATE STREAMING TABLE picked AS SELECT *, {{secret:file_key}} AS a, {{secret:unset_key}} AS b " +
			"FROM STREAM read_files('landing/', format => 'json');\n"})
	write(t, dir+"/secrets.env", "# for tests\nfile_key = from-the-file-1618\n")
	land(t, dir, "1.json", `{"id":1}`)
	var stdout, stderr bytes.Buffer
	if code := Main(t.Context(), []string{"validate", dir, "--json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("validate exited %d\n%s%s", code, &stdout, &stderr)
	}
	var report struct{ Warnings []string }
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(report.Warnings, "\n")
	if !strings.Contains(text, "the secret unset_key is not set here (STREAM_SECRET_UNSET_KEY") || strings.Contains(text, "file_key") ||
		strings.Contains(stdout.String(), "from-the-file-1618") {
		t.Errorf("validate: %s", &stdout)
	}
}
