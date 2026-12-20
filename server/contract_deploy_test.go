package server_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/observe"
)

// TestEditorDeployRefusesABreakForReaders: a deploy whose contract no
// longer promises a key is refused unless the contract declares a new major
// version, as stream validate refuses it (ADR-0038).
func TestEditorDeployRefusesABreakForReaders(t *testing.T) {
	cfg, base := deployProject(t)
	srv, url, _ := serveDeploy(t, cfg)
	document := editorDocument("landing/orders")
	sink := document["nodes"].([]map[string]any)[2]["fields"].(map[string]string)
	const columns = "id BIGINT NOT NULL, country STRING, amount BIGINT, rate DOUBLE"
	sink["options"] = "CONTRACT (" + columns + ", KEYS (id), VERSION '1.0')"
	first := deployDraft(t, url, base, document, http.StatusOK)
	if update := deployUpdate(t, srv, first); update.State != observe.UpdateCompleted {
		t.Fatalf("the first deploy: %+v", update)
	}

	sink["options"] = "CONTRACT (" + columns + ", VERSION '1.1')"
	refused := deployDraft(t, url, first.Revision, document, http.StatusConflict)
	for _, want := range []string{"table big_orders: the contract change breaks its readers", "rows are no longer promised unique by id", "declare VERSION '2.0'"} {
		if !strings.Contains(refused.Error, want) {
			t.Errorf("the refusal does not say %q: %+v", want, refused)
		}
	}

	sink["options"] = "CONTRACT (" + columns + ", VERSION '2.0')"
	announced := deployDraft(t, url, first.Revision, document, http.StatusOK)
	if update := deployUpdate(t, srv, announced); update.State != observe.UpdateCompleted {
		t.Fatalf("the announced deploy: %+v", update)
	}
}
