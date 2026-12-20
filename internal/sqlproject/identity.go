package sqlproject

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/storage"
)

// ErrLocationRefused is returned (wrapped) when a pipeline opens a
// storage location that the identity it runs as may not use.
var ErrLocationRefused = errors.New("the identity may not use this storage location")

// BindingsOf returns what the references of a spec's SQL are bound to:
// its parameters, {{pipeline.name}}, and the secrets of store that its
// identity may read. The editor binds a draft with it, as Load binds the
// files.
func BindingsOf(spec Spec, store *secrets.Store) Bindings {
	values := maps.Clone(spec.Parameters)
	if values == nil {
		values = map[string]string{}
	}
	values[PipelineNameParameter] = spec.Name
	return Bindings{Values: values, Types: spec.ParameterTypes, Secrets: scopedSecrets(store, spec)}
}

// scopedSecrets is the secret store a spec's SQL binds with: the
// project's store, limited to what the spec's identity may read.
func scopedSecrets(store *secrets.Store, spec Spec) *secrets.Store {
	identity := spec.Identity
	if store == nil || identity == nil || identity.Open {
		return store
	}
	return store.Scoped(secrets.Scope{Pipeline: spec.Name, Identity: identity.Name, Allows: identity.AllowsSecret})
}

// guard returns the opener of a pipeline that runs as identity: it opens
// the project's own storage (its tables, wherever they are, and the
// checkpoints) and the locations the identity allows, and refuses every
// other location. base opens what it lets through; nil is the process
// default.
func (pr *Project) guard(base storage.Opener, pipeline string, identity *config.Identity) storage.Opener {
	return func(ctx context.Context, location string) (storage.Bucket, error) {
		if !identity.AllowsLocation(location) && !pr.own(location) {
			return nil, fmt.Errorf("pipeline %s runs as identity %s: %w: %s; add it to identities.%s.storage in stream.yaml, or run the pipeline as another identity",
				pipeline, identity.Name, ErrLocationRefused, location, identity.Name)
		}
		if base != nil {
			return base(ctx, location)
		}
		return storage.Open(ctx, location)
	}
}

// own reports whether location is the project's own: under its storage or
// its checkpoints, or the location of one of its tables.
func (pr *Project) own(location string) bool {
	for _, base := range []string{pr.Storage, pr.Checkpoints} {
		if base != "" && config.LocationUnder(location, base) {
			return true
		}
	}
	for _, table := range pr.Locations {
		if config.LocationUnder(location, table) {
			return true
		}
	}
	return false
}
